package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Ctrl+C during the startup probes ends them at once instead of after their
// 2 s timeouts, and no further probe is sent.
func TestDetectBackendCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var hits atomic.Int32
	var canceledAt atomic.Int64 // UnixNano when the first probe arrived and ctx was canceled
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			canceledAt.Store(time.Now().UnixNano())
			cancel() // Ctrl+C while the first probe waits
		}
		<-r.Context().Done() // a server that never answers
	}))
	if got := detectBackend(ctx, target); got != "" {
		t.Errorf("detectBackend() = %q, want \"\"", got)
	}
	if took := time.Since(time.Unix(0, canceledAt.Load())); took > time.Second {
		t.Errorf("detectBackend returned %v after cancel, want it to stop at once", took)
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("%d probes sent, want 1", n)
	}
}

// servedProxy is the proxy run through serve, as main runs it.
type servedProxy struct {
	url, addr   string
	logs        *syncBuffer
	stop, force context.CancelFunc
	done        chan struct{} // closed when serve returns
	err         error         // serve's result, set before done is closed
}

// wait returns serve's result, failing the test if it doesn't return in time.
func (p *servedProxy) wait(t *testing.T, timeout time.Duration) error {
	t.Helper()
	select {
	case <-p.done:
		return p.err
	case <-time.After(timeout):
		t.Fatal("serve did not return")
		return nil
	}
}

func startServe(t *testing.T, target *url.URL, timeout time.Duration) *servedProxy {
	t.Helper()
	_, logs := startProxy(t, target)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stopCtx, stop := context.WithCancel(context.Background())
	forceCtx, force := context.WithCancel(context.Background())
	p := &servedProxy{
		url: "http://" + ln.Addr().String(), addr: ln.Addr().String(),
		logs: logs, stop: stop, force: force, done: make(chan struct{}),
	}
	go func() {
		defer close(p.done)
		p.err = serve(stopCtx, forceCtx, &http.Server{Handler: http.HandlerFunc(handleRequest)}, ln, timeout)
	}()
	t.Cleanup(func() {
		stop()
		force()
		p.wait(t, 5*time.Second)
	})
	return p
}

func TestGracefulShutdownWaitsForInFlightStream(t *testing.T) {
	target, release := startStreamingUpstream(t, streamFirst, streamRest)
	p := startServe(t, target, time.Minute)
	_, br := postStream(t, p.url)

	p.stop()
	waitFor(t, "listener to close", func() bool {
		// Some network stacks (WSL2) drop connections to a closed port
		// instead of refusing them; a timeout means closed too.
		conn, err := net.DialTimeout("tcp", p.addr, 100*time.Millisecond)
		if err == nil {
			conn.Close()
		}
		return err != nil
	})
	if line := p.logs.String(); !strings.Contains(line, "waiting up to 1m0s for 1 in-flight request(s)") {
		t.Errorf("shutdown message missing from logs:\n%s", line)
	}
	select {
	case <-p.done:
		t.Fatalf("serve returned (%v) while a stream was in flight", p.err)
	case <-time.After(50 * time.Millisecond):
	}

	release()
	if got := readAll(t, br); got != streamRest {
		t.Errorf("remaining stream = %q, want %q", got, streamRest)
	}
	if err := p.wait(t, 2*time.Second); err != nil {
		t.Errorf("serve() = %v, want nil", err)
	}

	logs := p.logs.String()
	if !strings.Contains(logs, "Total tokens: 7") || strings.Contains(logs, "incomplete") || !strings.HasSuffix(logs, "Proxy stopped\n") {
		t.Errorf("want one complete query and a stop message, logs:\n%s", logs)
	}
}

func TestShutdownAbortsInFlightStream(t *testing.T) {
	for _, tt := range []struct {
		name    string
		timeout time.Duration
		force   bool
		want    string
	}{
		{"timeout", 100 * time.Millisecond, false, "Shutdown timed out: closing 1 request(s)"},
		{"second signal", time.Minute, true, "Shutdown forced: closing 1 request(s)"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			target, _ := startStreamingUpstream(t, streamFirst, streamRest)
			p := startServe(t, target, tt.timeout)
			_, br := postStream(t, p.url)

			p.stop()
			if tt.force {
				waitFor(t, "shutdown to start", func() bool { return strings.Contains(p.logs.String(), "waiting up to") })
				p.force()
			}
			if err := p.wait(t, 2*time.Second); err != nil {
				t.Errorf("serve() = %v, want nil", err)
			}
			if _, err := io.ReadAll(br); err == nil {
				t.Error("client read the stream to a clean EOF; want it cut off")
			}

			logs := p.logs.String()
			if !strings.Contains(logs, tt.want) || !strings.Contains(logs, "| incomplete") || !strings.HasSuffix(logs, "Proxy stopped\n") {
				t.Errorf("want %q, an incomplete query and a stop message, logs:\n%s", tt.want, logs)
			}
		})
	}
}

// http.Server.Shutdown neither waits for nor closes upgraded (hijacked)
// connections, so an open WebSocket doesn't count as an in-flight request.
func TestShutdownIgnoresUpgradedConnections(t *testing.T) {
	target, _ := startCountingUpstream(t)
	p := startServe(t, target, time.Minute)
	cfg.ForwardManagement = true
	conn := openWebSocket(t, p.url+"/llm")
	defer conn.Close()

	start := time.Now()
	p.stop()
	if err := p.wait(t, 2*time.Second); err != nil {
		t.Errorf("serve() = %v, want nil", err)
	}
	if logs := p.logs.String(); !strings.HasSuffix(logs, "\nShutting down\nProxy stopped\n") {
		t.Errorf("logs = %q, want shutdown without in-flight requests", logs)
	}
	if d := time.Since(start); d > time.Second {
		t.Errorf("shutdown took %v with an open WebSocket", d)
	}
}

func TestShutdownWithoutInFlightRequests(t *testing.T) {
	p := startServe(t, startUpstream(t, http.NotFoundHandler()), time.Minute)
	p.stop()
	if err := p.wait(t, 2*time.Second); err != nil {
		t.Errorf("serve() = %v, want nil", err)
	}
	if logs := p.logs.String(); logs != "\nShutting down\nProxy stopped\n" {
		t.Errorf("logs = %q, want only the shutdown and stop messages", logs)
	}
}

func TestServeReturnsListenerError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
	ctx := context.Background()
	if err := serve(ctx, ctx, &http.Server{Handler: http.NotFoundHandler()}, ln, time.Second); !errors.Is(err, net.ErrClosed) {
		t.Errorf("serve() on a closed listener = %v, want net.ErrClosed", err)
	}
}

func TestListenPortInUse(t *testing.T) {
	startProxy(t, startUpstream(t, http.NotFoundHandler()))
	busy, err := net.Listen("tcp", ":0") // same wildcard address listen uses
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	cfg.ProxyPort = busy.Addr().(*net.TCPAddr).Port

	if ln, err := listen(); err == nil {
		ln.Close()
		t.Errorf("listen() on port %d in use: want an error", cfg.ProxyPort)
	}
}

func TestRunProxyServesUntilStopped(t *testing.T) {
	target, hits := startCountingUpstream(t)
	startProxy(t, target)
	ln, err := net.Listen("tcp", ":0") // kept open, so no other process takes the port
	if err != nil {
		t.Fatal(err)
	}
	cfg.ProxyPort = ln.Addr().(*net.TCPAddr).Port

	stopCtx, stop := context.WithCancel(context.Background())
	defer stop()
	errc := make(chan error, 1)
	go func() { errc <- runProxy(stopCtx, context.Background(), ln) }()

	url := fmt.Sprintf("http://127.0.0.1:%d/v1/models", cfg.ProxyPort)
	waitFor(t, "proxy to answer", func() bool {
		resp, err := http.Get(url)
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	stop()
	select {
	case err := <-errc:
		if err != nil {
			t.Errorf("runProxy() = %v, want nil after stop", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runProxy() did not return after stop")
	}
	if hits.Load() == 0 {
		t.Error("no request reached the upstream")
	}
}

// Clients get the same 64 KiB header limit as the upstream.
func TestServerRequestHeaderLimit(t *testing.T) {
	target, hits := startCountingUpstream(t)
	startProxy(t, target)
	srv := httptest.NewUnstartedServer(nil)
	srv.Config = newServer()
	srv.Start()
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/models", nil)
	req.Header.Set("X-Big", strings.Repeat("x", 2*maxHeaderBytes))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge || hits.Load() != 0 {
		t.Errorf("status %d, %d upstream hits; want 431 and nothing forwarded", resp.StatusCode, hits.Load())
	}
}

// The server built by newServer logs its own errors through errorLog. A
// failed TLS handshake is one http.Server logs itself; the proxy serves plain
// HTTP, so the test server is switched to TLS only to provoke it.
func TestServerErrorLogToOut(t *testing.T) {
	_, logs := startProxy(t, startUpstream(t, http.NotFoundHandler()))
	srv := httptest.NewUnstartedServer(nil)
	srv.Config = newServer()
	srv.StartTLS()
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	io.WriteString(conn, "\x16\x03\x01\x00\x02\x01\x00") // a truncated ClientHello
	conn.Close()
	waitForLog(t, logs, "[ERROR] http: TLS handshake error from ")
}

func TestDetectBackend(t *testing.T) {
	// Responses modeled on the real servers: LM Studio answers unknown
	// endpoints with 200 and an error body, Ollama with 404.
	lmUnknown := `{"error":"Unexpected endpoint or method."}`
	servers := map[string]map[string]string{
		"Ollama": {
			"/api/version": `{"version":"0.40.2"}`,
			"/v1/models":   `{"object":"list","data":[]}`,
		},
		"LM Studio": {
			"/api/version":   lmUnknown,
			"/api/v1/models": `{"models":[]}`,
			"/v1/models":     `{"data":[],"object":"list"}`,
		},
		"OpenAI-compatible server": {
			"/v1/models": `{"object":"list","data":[]}`,
		},
		"": {
			"/api/version": "Not JSON",
		},
	}
	for want, routes := range servers {
		target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, ok := routes[r.URL.Path]
			if !ok {
				http.NotFound(w, r)
				return
			}
			io.WriteString(w, body)
		}))
		if got := detectBackend(t.Context(), target); got != want {
			t.Errorf("detectBackend() = %q, want %q", got, want)
		}
	}

	// Redirects aren't followed: only the configured server is probed.
	elsewhere := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"version":"0.40.2"}`)
	}))
	redirecting := startUpstream(t, http.RedirectHandler(elsewhere.String()+"/api/version", http.StatusFound))
	cfg.Logging.Debug = true
	logs := &syncBuffer{}
	out = logs
	if got := detectBackend(t.Context(), redirecting); got != "" {
		t.Errorf("redirecting upstream: detectBackend() = %q, want \"\"", got)
	}
	cfg.Logging.Debug = false
	if !strings.Contains(logs.String(), "backend probe /api/version: status 302") {
		t.Errorf("want the redirect logged as its status:\n%s", logs)
	}

	// A JSON null body is reported like other non-objects.
	nullBody := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "null") }))
	cfg.Logging.Debug, out = true, logs
	detectBackend(t.Context(), nullBody)
	cfg.Logging.Debug = false
	if want := "backend probe /api/version: body is not a JSON object: null"; !strings.Contains(logs.String(), want) {
		t.Errorf("logs missing %q:\n%s", want, logs)
	}

	closed := httptest.NewServer(http.NotFoundHandler())
	u, _ := url.Parse(closed.URL)
	closed.Close()
	if got := detectBackend(t.Context(), u); got != "" {
		t.Errorf("unreachable upstream: detectBackend() = %q, want \"\"", got)
	}
}

// The banner names the detected server, or says that none was detected.
func TestAnnounceUpstream(t *testing.T) {
	ollama := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"version":"0.40.2"}`)
	}))
	unknown := startUpstream(t, http.NotFoundHandler())
	for target, want := range map[*url.URL]string{
		ollama:  "Forwarding to Ollama at " + ollama.Host + "\n",
		unknown: "Forwarding to upstream at " + unknown.Host + " (server type not detected)\n",
	} {
		logs := &syncBuffer{}
		out = logs
		announceUpstream(t.Context(), target)
		if got := logs.String(); got != want {
			t.Errorf("announceUpstream() printed %q, want %q", got, want)
		}
	}
}
