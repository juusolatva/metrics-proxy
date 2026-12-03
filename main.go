package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http/httputil"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
)

// Global config and metrics
var (
	cfg     Config
	proxy   *httputil.ReverseProxy
	metrics Metrics
	out     io.Writer    = os.Stdout // destination for per-request status lines
	csvLog  *csvRecorder             // per-query CSV output (--csv flag); nil when disabled
)

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}

// run runs the proxy with the command-line arguments args (without the
// program name) and returns the exit status. The banner and per-request
// lines go to stdout, usage and fatal errors to stderr. ctx ending forces a
// shutdown, like a second Ctrl+C. Everything run opens is closed on every
// return path, so main can call os.Exit with its result.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	opts, err := parseFlags(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		return 2 // parseFlags has printed the error and usage
	}
	if opts.version {
		fmt.Fprintln(stdout, versionString())
		return 0
	}

	out = stdout
	fmt.Fprintln(out, "=== LLM Metrics Proxy ===")

	// Load configuration
	if err := loadConfig(opts.configPath); err != nil {
		fmt.Fprintf(stderr, "Error loading config: %v\n", err)
		return 1
	}
	fmt.Fprintf(out, "Loaded config from %s\n", opts.configPath)
	debugf("build: %s", versionString())
	debugf("config: proxy_port=%d upstream=%s api_endpoints=%q forward_unmatched=%t forward_management=%t allowed_hosts=%q history_points=%d",
		cfg.ProxyPort, net.JoinHostPort(cfg.Server.Host, strconv.Itoa(cfg.Server.Port)), cfg.APIEndpoints, cfg.forwardsUnmatched(), cfg.ForwardManagement, cfg.AllowedHosts, cfg.Metrics.HistoryPoints)

	target := upstreamURL()
	proxy = newReverseProxy(target)

	// Setup signal handling for graceful shutdown: stop is done on the first
	// signal, force on the second. stop is derived from force, since forcing
	// implies stopping (not the other way round).
	force, forceNow := context.WithCancel(ctx)
	defer forceNow()
	stop, stopNow := context.WithCancel(force)
	defer stopNow()
	defer setupSignalHandling(stopNow, forceNow)()

	// Bind the port before announcing it or probing the upstream, so a port
	// in use fails at once. Connections arriving during the probe wait in the
	// listen backlog until serve() accepts them.
	ln, err := listen()
	if err != nil {
		fmt.Fprintf(stderr, "Error starting proxy: %v\n", err)
		return 1
	}
	// Closed again by serve; this covers the returns before it.
	defer func() { _ = ln.Close() }() // a second Close only reports net.ErrClosed
	// Open the CSV file only once the port is bound, so a port in use
	// doesn't leave a new file with only a header behind.
	if opts.csvPath != "" {
		closeCSV, err := setupCSVLog(opts.csvPath)
		if err != nil {
			fmt.Fprintf(stderr, "Error opening CSV file: %v\n", err)
			return 1
		}
		defer closeCSV()
	}
	fmt.Fprintf(out, "Proxy listening on port %d\n", cfg.ProxyPort)
	if backend := detectBackend(stop, target); backend != "" {
		fmt.Fprintf(out, "Forwarding to %s at %s\n", backend, target.Host)
	} else {
		fmt.Fprintf(out, "Forwarding to upstream at %s (server type not detected)\n", target.Host)
	}

	if err := runProxy(stop, force, ln); err != nil {
		fmt.Fprintf(stderr, "Error running proxy: %v\n", err)
		return 1
	}
	return 0
}

// versionString describes this build: the module version that the go
// command stamps from version control (a tag, or a pseudo-version ending in
// "+dirty" for uncommitted changes; "(devel)" if it couldn't), the commit and
// the Go version.
func versionString() string {
	info, ok := debug.ReadBuildInfo()
	return formatVersion(info, ok)
}

func formatVersion(info *debug.BuildInfo, ok bool) string {
	if !ok {
		return "metrics_proxy (no build information)"
	}
	version := info.Main.Version
	if version == "" {
		version = "(devel)"
	}
	var details []string
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			details = append(details, "commit "+s.Value[:min(len(s.Value), 12)])
		case "vcs.modified":
			if s.Value == "true" {
				details = append(details, "modified")
			}
		}
	}
	details = append(details, info.GoVersion)
	return fmt.Sprintf("metrics_proxy %s (%s)", version, strings.Join(details, ", "))
}
