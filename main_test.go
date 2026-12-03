package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
	"time"
)

// holdListener opens a listener on a free port and makes listen (and so run)
// return it, so no other process can take the port before run uses it.
func holdListener(t *testing.T) (ln net.Listener, port int) {
	t.Helper()
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	orig := listen
	listen = func() (net.Listener, error) { return ln, nil }
	t.Cleanup(func() {
		listen = orig
		ln.Close()
	})
	return ln, ln.Addr().(*net.TCPAddr).Port
}

// writeRunConfig writes a config file for run() that listens on proxyPort
// and forwards to upstream, and returns its path.
func writeRunConfig(t *testing.T, proxyPort int, upstream *url.URL) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := fmt.Sprintf("proxy_port: %d\nserver:\n  host: %s\n  port: %s\n", proxyPort, upstream.Hostname(), upstream.Port())
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// runOnce calls run with args and returns its exit status and output.
func runOnce(t *testing.T, ctx context.Context, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	startProxy(t, startUpstream(t, http.NotFoundHandler())) // resets the global state
	var o, e syncBuffer
	code = run(ctx, args, &o, &e)
	return code, o.String(), e.String()
}

func TestRunExitStatus(t *testing.T) {
	upstream := startUpstream(t, http.NotFoundHandler())
	busy, err := net.Listen("tcp", ":0") // same wildcard address listen uses
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	busyConfig := writeRunConfig(t, busy.Addr().(*net.TCPAddr).Port, upstream)

	for _, tt := range []struct {
		name       string
		args       []string
		wantCode   int
		wantStdout string
		wantStderr string
	}{
		{"help", []string{"--help"}, 0, "", "Usage:"},
		{"bad flag", []string{"--bogus"}, 2, "", "flag provided but not defined"},
		{"version", []string{"--version"}, 0, "metrics_proxy ", ""},
		{"missing config", []string{"--config", filepath.Join(t.TempDir(), "none.yaml")}, 1, "=== LLM Metrics Proxy ===", "Error loading config: "},
		{"port in use", []string{"--config", busyConfig}, 1, "Loaded config from ", "Error starting proxy: "},
	} {
		t.Run(tt.name, func(t *testing.T) {
			code, stdout, stderr := runOnce(t, t.Context(), tt.args...)
			if code != tt.wantCode || !strings.Contains(stdout, tt.wantStdout) || !strings.Contains(stderr, tt.wantStderr) {
				t.Errorf("run(%q) = %d\nstdout: %q\nstderr: %q\nwant %d, stdout with %q, stderr with %q",
					tt.args, code, stdout, stderr, tt.wantCode, tt.wantStdout, tt.wantStderr)
			}
			if tt.wantStderr == "" && stderr != "" {
				t.Errorf("unexpected stderr: %q", stderr)
			}
		})
	}
}

// A failure after the port is bound still closes the listener: run returns
// instead of calling os.Exit, so its deferred cleanup runs.
func TestRunClosesListenerOnCSVError(t *testing.T) {
	ln, port := holdListener(t)
	config := writeRunConfig(t, port, startUpstream(t, http.NotFoundHandler()))
	code, _, stderr := runOnce(t, t.Context(), "--config", config, "--csv", t.TempDir()) // a directory
	if code != 1 || !strings.Contains(stderr, "Error opening CSV file: ") {
		t.Fatalf("run() = %d, stderr %q; want 1 and a CSV error", code, stderr)
	}
	if _, err := ln.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Accept() after run returned: %v, want the listener closed", err)
	}
}

func TestRunServesUntilCanceled(t *testing.T) {
	target, hits := startCountingUpstream(t)
	_, port := holdListener(t)
	config := writeRunConfig(t, port, target)
	csvPath := filepath.Join(t.TempDir(), "stats.csv")
	startProxy(t, target) // resets the global state

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var stdout, stderr syncBuffer
	codec := make(chan int, 1)
	go func() { codec <- run(ctx, []string{"--config", config, "--csv", csvPath}, &stdout, &stderr) }()
	waitFor(t, "run to start serving", func() bool {
		select {
		case code := <-codec:
			t.Fatalf("run() = %d before serving; stderr: %q", code, stderr.String())
		default:
		}
		return strings.Contains(stdout.String(), "Press Ctrl+C to stop")
	})
	probes := hits.Load() // detectBackend's

	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/v1/models", port))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || hits.Load() != probes+1 {
		t.Errorf("status %d, %d upstream hits after %d probes; want the request forwarded", resp.StatusCode, hits.Load(), probes)
	}

	cancel()
	select {
	case code := <-codec:
		if code != 0 {
			t.Errorf("run() = %d, want 0", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run() did not return after its context ended")
	}
	if got := stdout.String(); !strings.Contains(got, "Proxy stopped") {
		t.Errorf("stdout missing shutdown:\n%s", got)
	}
	if got := stderr.String(); got != "" {
		t.Errorf("unexpected stderr: %q", got)
	}
	if data, err := os.ReadFile(csvPath); err != nil || !strings.HasPrefix(string(data), "timestamp,") {
		t.Errorf("CSV file = %q, %v; want a header", data, err)
	}
}

func TestFormatVersion(t *testing.T) {
	info := &debug.BuildInfo{
		GoVersion: "go1.26.1",
		Main:      debug.Module{Version: "v1.2.3"},
		Settings: []debug.BuildSetting{
			{Key: "vcs.revision", Value: "0123456789abcdef0123"},
			{Key: "vcs.modified", Value: "true"},
		},
	}
	for _, tt := range []struct {
		info *debug.BuildInfo
		ok   bool
		want string
	}{
		{info, true, "metrics_proxy v1.2.3 (commit 0123456789ab, modified, go1.26.1)"},
		{&debug.BuildInfo{GoVersion: "go1.26.1"}, true, "metrics_proxy (devel) (go1.26.1)"},
		{&debug.BuildInfo{GoVersion: "go1.26.1", Settings: []debug.BuildSetting{{Key: "vcs.modified", Value: "false"}}}, true, "metrics_proxy (devel) (go1.26.1)"},
		{nil, false, "metrics_proxy (no build information)"},
	} {
		if got := formatVersion(tt.info, tt.ok); got != tt.want {
			t.Errorf("formatVersion() = %q, want %q", got, tt.want)
		}
	}
	if got := versionString(); !strings.HasPrefix(got, "metrics_proxy ") {
		t.Errorf("versionString() = %q", got)
	}
}
