package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// shutdownTimeout bounds how long a graceful shutdown waits for in-flight
// requests; below systemd's default 90 s stop timeout.
const shutdownTimeout = 60 * time.Second

// announceUpstream probes target (see detectBackend) and prints where
// requests go. ctx ending cancels the probe.
func announceUpstream(ctx context.Context, target *url.URL) {
	if backend := detectBackend(ctx, target); backend != "" {
		fmt.Fprintf(out, "Forwarding to %s at %s\n", backend, target.Host)
	} else {
		fmt.Fprintf(out, "Forwarding to upstream at %s (server type not detected)\n", target.Host)
	}
}

// detectBackend identifies the upstream server type for the startup banner.
// It checks response bodies rather than status codes, since LM Studio answers
// unknown endpoints with 200 and an error body. It returns "" if the upstream
// is unreachable or not recognized, or once ctx is done (Ctrl+C during the
// probes doesn't wait for their timeouts).
func detectBackend(ctx context.Context, target *url.URL) string {
	client := &http.Client{
		Transport: upstreamTransport,
		Timeout:   2 * time.Second,
		// Probe the configured server only; a redirect shows as its 3xx status.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	get := func(path string) (map[string]json.RawMessage, error) {
		return probeJSON(ctx, client, target.JoinPath(path), path)
	}

	probes := []struct{ name, path, key string }{
		{"Ollama", "/api/version", "version"},
		{"LM Studio", "/api/v1/models", "models"},
		{"OpenAI-compatible server", "/v1/models", "data"},
	}
	for _, p := range probes {
		body, err := get(p.path)
		if err != nil {
			debugf("backend probe %s: %s", p.path, escapeControls(err.Error()))
			return "" // unreachable; don't wait for the other probes
		}
		if _, ok := body[p.key]; ok {
			debugf("backend probe %s: found %q, upstream is %s", p.path, p.key, p.name)
			return p.name
		}
		if body != nil {
			debugf("backend probe %s: no %q key, not %s", p.path, p.key, p.name)
		}
	}
	return ""
}

// probeJSON fetches u for detectBackend and returns its body if it is a JSON
// object. A connection error is returned; any other answer gives a nil body
// and a debug line saying why.
func probeJSON(ctx context.Context, client *http.Client, u *url.URL, path string) (map[string]json.RawMessage, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err // can't happen: a fixed method and a URL from JoinPath
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var body map[string]json.RawMessage
	if resp.StatusCode != http.StatusOK {
		debugf("backend probe %s: status %d", path, resp.StatusCode)
		return nil, nil
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&body); err != nil {
		debugf("backend probe %s: body is not a JSON object: %s", path, escapeControls(err.Error()))
		return nil, nil
	}
	if body == nil {
		debugf("backend probe %s: body is not a JSON object: null", path)
	}
	return body, nil
}

// setupSignalHandling calls onFirst on the first SIGINT or SIGTERM (start a
// graceful shutdown) and onSecond on the second (abort it). After that the
// signals are handed back to Go's default handling, so a third one ends the
// process at once, even during the abort's last wait. The returned function
// hands them back at once and ends the goroutine waiting for them.
func setupSignalHandling(onFirst, onSecond func()) (stop func()) {
	sigChan := make(chan os.Signal, 2)
	done := make(chan struct{})
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		defer signal.Stop(sigChan)
		for _, f := range []func(){onFirst, onSecond} {
			select {
			case <-sigChan:
				f()
			case <-done:
				return
			}
		}
	}()
	return sync.OnceFunc(func() {
		signal.Stop(sigChan)
		close(done)
	})
}

// listen opens the proxy's listening socket on cfg.ProxyPort, on all
// interfaces. It is a variable so tests can hand run a listener they hold
// already, rather than a port another process could take before run binds it.
var listen = func() (net.Listener, error) {
	return net.Listen("tcp", fmt.Sprintf(":%d", cfg.ProxyPort))
}

// runProxy serves the proxy on ln until stop is done (see serve).
func runProxy(stop, force context.Context, ln net.Listener) error {
	fmt.Fprintln(out, "Press Ctrl+C to stop")
	return serve(stop, force, newServer(), ln, shutdownTimeout)
}

// newServer returns the proxy's HTTP server.
func newServer() *http.Server {
	return &http.Server{
		Handler: http.HandlerFunc(handleRequest),
		// No ReadTimeout/WriteTimeout: generations can take minutes, and an
		// expiring ReadTimeout cancels the request context mid-response.
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		// Clients get the same header limit as the upstream instead of Go's
		// default of 1 MiB; larger requests are answered with 431.
		MaxHeaderBytes: maxHeaderBytes,
		ErrorLog:       errorLog,
	}
}

// serve runs server on ln until stop is done, then shuts it down gracefully:
// it stops accepting connections and waits up to timeout for in-flight
// requests (streamed generations included) to finish. If the timeout passes
// or force is done first, the remaining connections are closed and their
// queries are recorded as incomplete.
func serve(stop, force context.Context, server *http.Server, ln net.Listener, timeout time.Duration) error {
	var inFlight atomic.Int64
	next := server.Handler
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inFlight.Add(1)
		done := sync.OnceFunc(func() { inFlight.Add(-1) })
		defer done()
		next.ServeHTTP(&hijackNotifier{ResponseWriter: w, onHijack: done}, r)
	})

	errc := make(chan error, 1)
	go func() { errc <- server.Serve(ln) }()

	select {
	case err := <-errc:
		return err
	case <-stop.Done():
	}

	if n := inFlight.Load(); n > 0 {
		fmt.Fprintf(out, "\nShutting down: waiting up to %s for %d in-flight request(s) (Ctrl+C again to force)\n", timeout, n)
	} else {
		fmt.Fprintln(out, "\nShutting down")
	}
	ctx, cancel := context.WithTimeout(force, timeout)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		reason := "timed out"
		if force.Err() != nil {
			reason = "forced"
		}
		fmt.Fprintf(out, "Shutdown %s: closing %d request(s)\n", reason, inFlight.Load())
		server.Close()
		// Give the aborted requests a moment to record their metrics.
		for deadline := time.Now().Add(2 * time.Second); inFlight.Load() > 0 && time.Now().Before(deadline); {
			time.Sleep(10 * time.Millisecond)
		}
	}
	<-errc //nolint:errcheck // always http.ErrServerClosed after Shutdown/Close
	fmt.Fprintln(out, "Proxy stopped")
	return nil
}

// hijackNotifier calls onHijack once the connection has been taken over for
// a protocol upgrade (forward_management: true). http.Server.Shutdown neither
// waits for nor closes hijacked connections, so serve stops counting such a
// request as in flight then. ReverseProxy hijacks and flushes through
// http.ResponseController, which finds the other methods via Unwrap.
type hijackNotifier struct {
	http.ResponseWriter
	onHijack func()
}

func (w *hijackNotifier) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *hijackNotifier) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, brw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil {
		w.onHijack()
	}
	return conn, brw, err
}
