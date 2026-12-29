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
		p.err = serve(stopCtx, forceCtx, newServer(), ln, timeout)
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

// With proxy_host only that address is bound.
func TestListenOnProxyHost(t *testing.T) {
	startProxy(t, startUpstream(t, http.NotFoundHandler()))
	cfg.ProxyHost, cfg.ProxyPort = "127.0.0.1", 0 // 0: any free port
	ln, err := listen()
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if ip := ln.Addr().(*net.TCPAddr).IP; !ip.Equal(net.IPv4(127, 0, 0, 1)) {
		t.Errorf("listening on %v, want 127.0.0.1", ip)
	}
}

// startStallProxy starts a proxy to upstream that allows clients to stall
// for idle.
func startStallProxy(t *testing.T, upstream http.HandlerFunc, idle time.Duration) (*httptest.Server, *syncBuffer) {
	t.Helper()
	_, logs := startProxy(t, startUpstream(t, upstream))
	srv := httptest.NewServer(limitClientStalls(http.HandlerFunc(handleRequest), idle))
	t.Cleanup(srv.Close)
	return srv, logs
}

// sendRaw sends text on a new connection to srv. Reads from the connection
// fail after 5 s, so a test of a stalled transfer can't hang.
func sendRaw(t *testing.T, srv *httptest.Server, text string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second)) // a failure shows in the read
	if _, err := io.WriteString(conn, text); err != nil {
		t.Fatal(err)
	}
	return conn
}

// waitDone fails the test if done isn't closed soon.
func waitDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// A client that stops sending its request body is disconnected, which also
// ends the upstream request.
func TestStalledUploadDisconnected(t *testing.T) {
	upstreamDone := make(chan struct{})
	srv, logs := startStallProxy(t, func(w http.ResponseWriter, r *http.Request) {
		defer close(upstreamDone)
		_, _ = io.Copy(io.Discard, r.Body) // fails when the proxy gives up
	}, 100*time.Millisecond)
	conn := sendRaw(t, srv, "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\n\r\n{")
	if _, err := io.ReadAll(conn); err != nil {
		t.Errorf("reading until the proxy disconnects: %v", err)
	}
	waitDone(t, upstreamDone, "the upstream request to end")
	checkContains(t, logs.String(), "[Proxy] POST /v1/chat/completions: client sent no request data for 100ms, closing the connection\n")
}

// http.Server reads the rest of a body that the proxy refused to read, so
// refused requests need the limit too. The answer may be lost, since the limit
// for writing it runs at the same time.
func TestStalledUploadOfRefusedRequest(t *testing.T) {
	srv, logs := startStallProxy(t, http.NotFound, 100*time.Millisecond)
	conn := sendRaw(t, srv, "POST /v1/chat/completions HTTP/1.1\r\nHost: evil.example\r\nContent-Length: 100\r\n\r\n{")
	if _, err := io.ReadAll(conn); err != nil {
		t.Errorf("reading until the proxy disconnects: %v", err)
	}
	checkContains(t, logs.String(), "Host \"evil.example\" not allowed")
}

// A client that waits for "100 Continue" before sending its body gets a refusal
// at once: http.Server must not wait for the body.
func TestRefusalOfWaitingUploadIsPrompt(t *testing.T) {
	srv, _ := startStallProxy(t, http.NotFound, time.Minute)
	conn := sendRaw(t, srv, "POST /v1/chat/completions HTTP/1.1\r\nHost: evil.example\r\nExpect: 100-continue\r\nContent-Length: 100\r\n\r\n")
	answer := make([]byte, len("HTTP/1.1 403 "))
	if _, err := io.ReadFull(conn, answer); err != nil || string(answer) != "HTTP/1.1 403 " {
		t.Errorf("answer %q, error %v; want 403 at once", answer, err)
	}
}

// The transport reads a request body once more after its end, maybe after the
// response has started and http.Server has closed the body. That read must
// report the end again: any other error makes the transport cut off the response.
func TestBodyReadAfterResponseStarted(t *testing.T) {
	errc := make(chan error, 1)
	srv := httptest.NewServer(limitClientStalls(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)        // an error shows in the next read too
		_ = http.NewResponseController(w).Flush() // starts the response
		_, err := r.Body.Read(make([]byte, 1))
		errc <- err
	}), time.Minute))
	t.Cleanup(srv.Close)
	resp, err := http.Post(srv.URL, "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if err := <-errc; err != io.EOF {
		t.Errorf("read after the end of the body: %v, want io.EOF", err)
	}
}

// An upload may take longer than the limit as long as data keeps coming.
func TestSlowUploadNotLimited(t *testing.T) {
	srv, logs := startStallProxy(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(w, r.Body) // an error shows as a short echo
	}, 500*time.Millisecond)
	body, w := io.Pipe()
	go func() {
		defer w.Close()
		for range 12 {
			_, _ = io.WriteString(w, "x") // an error shows as a short echo
			time.Sleep(60 * time.Millisecond)
		}
	}()
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "text/plain", body)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got := readAll(t, resp.Body); got != strings.Repeat("x", 12) {
		t.Errorf("echoed body = %q, want 12 bytes", got)
	}
	checkLacks(t, logs.String(), "closing the connection")
}

// The limit counts only time spent waiting for the client: a generation may
// pause for longer before, during and at the end of the response.
func TestSlowGenerationNotLimited(t *testing.T) {
	const idle = 50 * time.Millisecond
	srv, logs := startStallProxy(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		for _, part := range []string{streamFirst, streamRest} {
			time.Sleep(3 * idle)
			_, _ = io.WriteString(w, part) // an error shows as a short stream
			_ = http.NewResponseController(w).Flush()
		}
		time.Sleep(3 * idle)
	}, idle)
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got := readAll(t, resp.Body); got != streamFirst+streamRest {
		t.Errorf("stream = %q, want it whole", got)
	}
	waitForQueries(t, 1)
	checkLacks(t, logs.String(), "closing the connection", "incomplete")
}

// A client that stops reading a response is disconnected once the buffers on
// the way are full, which also ends the upstream request.
func TestStalledReaderDisconnected(t *testing.T) {
	upstreamDone := make(chan struct{})
	srv, logs := startStallProxy(t, func(w http.ResponseWriter, r *http.Request) {
		defer close(upstreamDone)
		chunk := make([]byte, 64<<10)
		for r.Context().Err() == nil {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}, 100*time.Millisecond)
	sendRaw(t, srv, "GET /v1/models HTTP/1.1\r\nHost: localhost\r\n\r\n") // never read
	waitDone(t, upstreamDone, "the upstream request to end")
	waitForLog(t, logs, "[Proxy] GET /v1/models: client didn't read the response for 100ms, closing the connection\n")
}

// Hijacking (WebSocket) clears deadlines set before it, so upgraded
// connections may be quiet for longer than the limit. The request body and the
// 1xx response make sure that both deadlines are set.
func TestHijackedConnectionNotLimited(t *testing.T) {
	const idle = 50 * time.Millisecond
	srv := httptest.NewServer(limitClientStalls(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusEarlyHints)
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("Hijack() = %v", err)
			return
		}
		defer conn.Close()
		_, _ = io.CopyN(conn, rw, 4) // an error shows as a missing echo
	}), idle))
	t.Cleanup(srv.Close)
	conn := sendRaw(t, srv, "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\n")
	time.Sleep(4 * idle)
	if _, err := io.WriteString(conn, "ping"); err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(conn); err != nil || !strings.HasSuffix(string(got), "\r\n\r\nping") {
		t.Errorf("connection returned %q, %v; want the echo after the 103 response", got, err)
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
	logs := captureOut(t)
	if got := detectBackend(t.Context(), redirecting); got != "" {
		t.Errorf("redirecting upstream: detectBackend() = %q, want \"\"", got)
	}
	cfg.Logging.Debug = false
	if !strings.Contains(logs.String(), "backend probe /api/version: status 302") {
		t.Errorf("want the redirect logged as its status:\n%s", logs)
	}

	// A JSON null body is reported like other non-objects.
	nullBody := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "null") }))
	cfg.Logging.Debug = true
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
		logs := captureOut(t)
		announceUpstream(t.Context(), target)
		if got := logs.String(); got != want {
			t.Errorf("announceUpstream() printed %q, want %q", got, want)
		}
	}
}
