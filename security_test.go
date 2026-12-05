package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

func TestIsManagementEndpoint(t *testing.T) {
	for p, want := range map[string]bool{
		"/api/pull": true, "/api/pull/": true, "/API/Pull": true, "//api/pull": true, "/api/../api/delete": true,
		"/v1/../api/push": true, `/api\pull`: true, `\api\pull`: true, `/api/v1/models\load`: true, "/api/copy": true, "/api/create": true, "/api/blobs/sha256:0": true,
		"/api/me": true, "/api/signout": true, "/api/user/keys/x": true,
		"/api/v1/models/load": true, "/api/v1/models/unload": true, "/api/v1/models/download/status/1": true,
		"/api/chat": false, "/api/generate": false, "/api/embed": false, "/api/tags": false, "/api/show": false,
		"/api/ps": false, "/api/version": false, "/api/pullx": false, "/api/web_search": false, "/api/web_fetch": false,
		"/api/v1/models": false, "/api/v1/chat": false, "/v1/models": false, "/v1/chat/completions": false,
		"/": false, "*": false, "": false,
	} {
		if got := isManagementEndpoint(p); got != want {
			t.Errorf("isManagementEndpoint(%q) = %t, want %t", p, got, want)
		}
	}
}

func TestHasDotDotSegment(t *testing.T) {
	for p, want := range map[string]bool{
		"/api/pull/..": true, "/api/../api/pull": true, "..": true, "/api/blobs/..": true, "/v1/x/../../api/pull": true,
		`/api/pull\..`: true, `/api/x\..\pull`: true, `\..\api`: true,
		"/api/pull": false, "/api/pull/": false, "/v1/chat/completions": false, "/": false, "": false,
		"/api/./pull": false, "/v1/models/a..b": false, "/v1/.../x": false, "/v1/..x": false, "/v1/x..": false,
	} {
		if got := hasDotDotSegment(p); got != want {
			t.Errorf("hasDotDotSegment(%q) = %t, want %t", p, got, want)
		}
	}
}

// Paths with ".." segments are checked after path.Clean but forwarded as
// sent, so they are refused before the management check, in every
// configuration ("/api/blobs/.." would otherwise be checked as "/api").
func TestDotDotPathNotForwarded(t *testing.T) {
	forEachRoutingConfig(t, checkDotDotRefused)
}

// routingProxy is a proxy in front of a startCountingUpstream upstream.
type routingProxy struct {
	srv  *httptest.Server
	logs *syncBuffer
	hits *atomic.Int32
}

// forEachRoutingConfig runs check against a proxy metering /api/* and /v1/*
// in each configuration that changes the routing: the defaults,
// forward_management on and forward_unmatched off.
func forEachRoutingConfig(t *testing.T, check func(*testing.T, routingProxy)) {
	for _, tc := range []struct {
		name                                string
		forwardManagement, forwardUnmatched bool
	}{
		{"default", false, true},
		{"forward_management", true, true},
		{"forward_unmatched false", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target, hits := startCountingUpstream(t)
			srv, logs := startProxy(t, target)
			cfg.APIEndpoints = []string{"/api/*", "/v1/*"}
			cfg.ForwardManagement = tc.forwardManagement
			cfg.ForwardUnmatched = &tc.forwardUnmatched
			check(t, routingProxy{srv: srv, logs: logs, hits: hits})
		})
	}
}

func checkDotDotRefused(t *testing.T, rp routingProxy) {
	srv, logs, hits := rp.srv, rp.logs, rp.hits
	for _, p := range []string{
		"/api/pull/..", "/api/pull/%2e%2e", "/api/pull/.%2E", "/api/pull%2F..", "/api/blobs/..",
		"/api/delete/x/../..", "/api/../api/pull", "/v1/../api/push", "/api/x%5C..%5Cpull", "/v1/../secret",
	} {
		if resp := sendRequest(t, "POST", srv.URL+p); resp.StatusCode != http.StatusBadRequest {
			t.Errorf("POST %s: status = %d, want 400", p, resp.StatusCode)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("%d request(s) with \"..\" segments reached the upstream", n)
	}
	if want := `[Proxy] Rejected POST /api/pull/..: ".." segment in path`; !strings.Contains(logs.String(), want) {
		t.Errorf("logs missing %q:\n%s", want, logs)
	}

	// Dots inside a segment are ordinary characters.
	if resp := sendRequest(t, "GET", srv.URL+"/v1/models/a..b"); resp.StatusCode != http.StatusOK {
		t.Errorf("GET /v1/models/a..b: status = %d, want the upstream's 200", resp.StatusCode)
	}
}

func TestHasPathTarget(t *testing.T) {
	for raw, want := range map[string]bool{
		"/v1/chat/completions":              true,
		"/":                                 true,
		"//api/pull":                        true, // a path; the management check cleans it
		"http://localhost/v1/models":        true, // absolute form with a path
		"a:x:/api/delete":                   false,
		"http:%2F%2Fhost/api/delete":        false,
		"mailto:someone@example.com":        false,
		"*":                                 false,
		"http://localhost":                  false,
		"http://localhost?q=1":              false,
		"localhost:11436":                   false, // authority form, as for CONNECT
		"x:/api/delete":                     true,  // Path "/api/delete", which is what gets checked
		"http://u:p@localhost/v1/models?q=": true,
	} {
		u, err := url.ParseRequestURI(raw)
		if err != nil {
			u = &url.URL{Host: raw} // net/http's server reads a CONNECT target this way
		}
		if got := hasPathTarget(u); got != want {
			t.Errorf("hasPathTarget(%q) = %t, want %t", raw, got, want)
		}
	}
}

// Request targets that aren't a path leave URL.Path empty or relative, so
// the path checks pass while the upstream may route the target to a
// management endpoint ("a:x:/api/delete" was forwarded as "x:/api/delete",
// which a Go upstream routes to /api/delete). They are refused in every
// configuration.
func TestNonPathTargetNotForwarded(t *testing.T) {
	forEachRoutingConfig(t, checkNonPathTargetRefused)
}

func checkNonPathTargetRefused(t *testing.T, rp routingProxy) {
	logs, hits := rp.logs, rp.hits
	addr := rp.srv.Listener.Addr().String()

	for _, rt := range []string{
		"a:x:/api/delete", "a:x:/v1/chat/completions", "http:%2F%2Flocalhost/api/delete",
		"mailto:someone@example.com", "*", "http://localhost",
	} {
		if status := rawRequest(t, addr, "DELETE", rt); status != http.StatusBadRequest {
			t.Errorf("DELETE %s: status = %d, want 400", rt, status)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("%d request(s) with a non-path target reached the upstream", n)
	}
	checkContains(t, logs.String(), "[Proxy] Rejected DELETE a:x:/api/delete: request target is not a path\n")
	checkRejectionRedacted(t, rp)

	// An absolute-form target with a path is checked and forwarded as usual.
	if status := rawRequest(t, addr, "GET", "http://localhost/v1/models"); status != http.StatusOK {
		t.Errorf("GET http://localhost/v1/models: status = %d, want the upstream's 200", status)
	}
}

// checkRejectionRedacted checks that the rejection line, printed without
// debug, leaves out user info and query strings, which may carry passwords
// or keys.
func checkRejectionRedacted(t *testing.T, rp routingProxy) {
	t.Helper()
	logs, addr := rp.logs, rp.srv.Listener.Addr().String()
	for _, u := range []*url.URL{
		{Scheme: "http", User: url.UserPassword("user", "secret-password"), Host: "localhost", RawQuery: "api_key=secret-key"},
		{Scheme: "a", Opaque: "x:/api/delete", RawQuery: "api_key=secret-key"},
	} {
		if status := rawRequest(t, addr, "GET", u.String()); status != http.StatusBadRequest {
			t.Errorf("GET %s: status = %d, want 400", redactedTarget(u), status)
		}
	}
	got := logs.String()
	checkContains(t, got, "Rejected GET http://localhost: request", "Rejected GET a:x:/api/delete: request")
	checkLacks(t, got, "secret", "user")
}

func TestManagementEndpointNotForwarded(t *testing.T) {
	target, hits := startCountingUpstream(t)
	srv, logs := startProxy(t, target)
	cfg.APIEndpoints = []string{"/api/*", "/v1/*"} // documented Ollama setup; "/api/*" matches the management paths too

	for _, rq := range [][2]string{
		{"DELETE", "/api/delete"}, {"POST", "/api/pull"}, {"POST", "/api/push"}, {"POST", "/api/copy"},
		{"POST", "/api/create"}, {"HEAD", "/api/blobs/sha256:0"}, {"POST", "/api/me"}, {"POST", "/api/signout"},
		{"POST", "/api/%70ull"}, {"POST", "/api%5Cpull"}, {"POST", "//api/pull"}, {"POST", "/API/PULL"},
		{"POST", "/api/pull/"}, {"POST", "/api/v1/models/load"}, {"POST", "/api/v1/models/download"},
	} {
		if resp := sendRequest(t, rq[0], srv.URL+rq[1]); resp.StatusCode != http.StatusForbidden {
			t.Errorf("%s %s: status = %d, want 403", rq[0], rq[1], resp.StatusCode)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("%d management request(s) reached the upstream", n)
	}
	if want := "[Proxy] Management request not forwarded: DELETE /api/delete (forward_management: false)"; !strings.Contains(logs.String(), want) {
		t.Errorf("logs missing %q:\n%s", want, logs)
	}

	// Queries and listings are still forwarded.
	for _, rq := range [][2]string{
		{"POST", "/api/chat"}, {"GET", "/api/tags"}, {"POST", "/api/show"}, {"GET", "/api/version"},
		{"GET", "/api/v1/models"}, {"GET", "/v1/models"},
	} {
		if resp := sendRequest(t, rq[0], srv.URL+rq[1]); resp.StatusCode != http.StatusOK {
			t.Errorf("%s %s: status = %d, want the upstream's 200", rq[0], rq[1], resp.StatusCode)
		}
	}
	if n := hits.Load(); n != 6 {
		t.Errorf("upstream got %d requests, want 6", n)
	}
}

func TestUpgradeNotForwarded(t *testing.T) {
	target, hits := startCountingUpstream(t)
	srv, logs := startProxy(t, target) // forward_unmatched unset (true), as by default

	// LM Studio SDK namespaces and a metered path.
	for _, p := range []string{"/llm", "/repository", "/system", "/v1/chat/completions"} {
		if resp := sendRequest(t, http.MethodGet, srv.URL+p, webSocketHandshake...); resp.StatusCode != http.StatusForbidden {
			t.Errorf("WebSocket handshake to %s: status = %d, want 403", p, resp.StatusCode)
		}
	}
	for _, upgrade := range []string{"WebSocket", "h2c, websocket"} {
		header := append(append([]string{}, webSocketHandshake...), "Upgrade", upgrade, "Connection", "keep-alive, Upgrade")
		if resp := sendRequest(t, http.MethodGet, srv.URL+"/llm", header...); resp.StatusCode != http.StatusForbidden {
			t.Errorf("Upgrade %q: status = %d, want 403", upgrade, resp.StatusCode)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("%d upgrade request(s) reached the upstream", n)
	}
	checkContains(t, logs.String(), "[Proxy] Protocol upgrade not forwarded: GET /llm (forward_management: false)")
}

// An h2c offer (Java's HttpClient sends one with ordinary requests) is
// dropped and the request forwarded as plain HTTP/1.1.
func TestH2COfferDropped(t *testing.T) {
	target, _ := startCountingUpstream(t)
	srv, _ := startProxy(t, target)
	resp := sendRequest(t, http.MethodGet, srv.URL+"/v1/models",
		"Connection", "Upgrade, HTTP2-Settings", "Upgrade", "h2c", "HTTP2-Settings", "AAMAAABkAARAAAAAAAIAAAAA")
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Upgrade-Seen") != "" {
		t.Errorf("h2c offer: status = %d, upstream saw Upgrade %q; want 200 and no Upgrade", resp.StatusCode, resp.Header.Get("X-Upgrade-Seen"))
	}
}

func TestManagementForwardedWhenEnabled(t *testing.T) {
	target, hits := startCountingUpstream(t)
	srv, logs := startProxy(t, target)
	cfg.APIEndpoints = []string{"/api/*", "/v1/*"}
	cfg.ForwardManagement = true

	for _, p := range []string{"/api/pull", "/api/delete", "/api/v1/models/load"} {
		if resp := sendRequest(t, http.MethodPost, srv.URL+p); resp.StatusCode != http.StatusOK {
			t.Errorf("POST %s: status = %d, want the upstream's 200", p, resp.StatusCode)
		}
	}
	resp := sendRequest(t, http.MethodGet, srv.URL+"/v1/models", "Connection", "Upgrade", "Upgrade", "h2c")
	if got := resp.Header.Get("X-Upgrade-Seen"); got != "h2c" {
		t.Errorf("h2c offer: upstream saw Upgrade %q, want it forwarded unchanged", got)
	}
	if n := hits.Load(); n != 4 {
		t.Errorf("upstream got %d requests, want 4", n)
	}
	if strings.Contains(logs.String(), "not forwarded") {
		t.Errorf("requests refused with forward_management: true:\n%s", logs)
	}
	checkWebSocketTunnel(t, srv.URL+"/llm")
}

// A 101 response body is the upgraded connection. Wrapping it in a
// meteredBody makes it non-writable and breaks the tunnel, so it must stay
// unwrapped on metered paths too.
func TestUpgradeOnMeteredPathNotWrapped(t *testing.T) {
	target, _ := startCountingUpstream(t)
	srv, logs := startProxy(t, target)
	cfg.ForwardManagement = true
	cfg.Logging.Debug = true

	checkWebSocketTunnel(t, srv.URL+"/v1/realtime")
	// The [Proxy] line is printed without debug too, as for unmetered paths.
	for _, want := range []string{"protocol upgrade, connection not inspected", "[Proxy] GET /v1/realtime 101 (", "s, protocol upgrade, not metered)\n"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs missing %q:\n%s", want, logs)
		}
	}
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	if metrics.QueryCount != 0 {
		t.Errorf("QueryCount = %d, want 0 for an upgraded connection", metrics.QueryCount)
	}
}

// checkWebSocketTunnel opens a WebSocket through the proxy and checks that
// bytes sent over it come back from the upstream.
func checkWebSocketTunnel(t *testing.T, url string) {
	t.Helper()
	conn := openWebSocket(t, url)
	defer conn.Close()
	conn.Write([]byte("ping"))
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "ping" {
		t.Errorf("echo over the tunnel = %q, %v; want \"ping\"", buf, err)
	}
}

// TestAllowedHost checks which Host header values are accepted: names a DNS
// rebinding attack can't use, plus allowed_hosts.
func TestAllowedHost(t *testing.T) {
	t.Cleanup(func() { cfg = Config{} })
	cfg = Config{}
	hostname, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	checkAllowedHosts(t, true, "", "127.0.0.1:11436", "192.0.2.10", "192.0.2.10:11436", "[::1]:11436", "[::1]", "::1",
		"[2001:db8::1]:80", "localhost", "LocalHost:11436", "localhost.:11436", "app.localhost", "printer.local:11436",
		"llm.internal", "homelab.home.arpa", hostname, strings.ToUpper(hostname)+":11436")
	checkAllowedHosts(t, false, "evil.example", "evil.example:11436", "evil.example.:11436", "[evil.example]",
		"localhost.evil.example", "127.0.0.1.nip.io", "evil-localhost", "llm-proxy-test.lan")

	cfg.AllowedHosts = []string{"llm.example.com", "*.LAN"}
	checkAllowedHosts(t, true, "LLM.example.com:11436", "llm.example.com.", "llm-proxy-test.lan", "a.b.lan:11436")
	checkAllowedHosts(t, false, "evil.example", "lan", "x.llm.example.com", "llm.example.com.evil.example")

	cfg.AllowedHosts = []string{"*"}
	checkAllowedHosts(t, true, "evil.example:11436")
}

func checkAllowedHosts(t *testing.T, want bool, hosts ...string) {
	t.Helper()
	for _, h := range hosts {
		if got := allowedHost(hostName(h)); got != want {
			t.Errorf("allowedHost(hostName(%q)) = %t, want %t (allowed_hosts %q)", h, got, want, cfg.AllowedHosts)
		}
	}
}

// getWithHost sends a GET request with the given Host header and returns the
// response status.
func getWithHost(t *testing.T, url, host string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = host
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	readAll(t, resp.Body)
	return resp.StatusCode
}

// TestProxyRejectsRebindingHost sends requests as a DNS rebinding page would
// (Host naming the attacker's domain): they must get 403 without reaching the
// upstream, while local names and allowed_hosts are forwarded.
func TestProxyRejectsRebindingHost(t *testing.T) {
	var hits atomic.Int32
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"models":[]}`)
	}))
	srv, logs := startProxy(t, target)
	cfg.AllowedHosts = []string{"llm.example.com"}

	for _, path := range []string{"/api/tags", "/v1/models"} { // unmetered and metered
		if status := getWithHost(t, srv.URL+path, "evil.example:11436"); status != http.StatusForbidden {
			t.Errorf("%s with Host evil.example: status = %d, want 403", path, status)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("upstream got %d request(s) with a rejected Host, want 0", n)
	}
	want := `[Proxy] Rejected GET /api/tags: Host "evil.example:11436" not allowed (add "evil.example" to allowed_hosts`
	if !strings.Contains(logs.String(), want) {
		t.Errorf("logs missing %q:\n%s", want, logs)
	}

	hostname, _ := os.Hostname()
	accepted := []string{"localhost:11436", "192.0.2.10:11436", "[::1]:11436", hostname, "llm.example.com:11436"}
	for _, host := range accepted {
		if status := getWithHost(t, srv.URL+"/api/tags", host); status != http.StatusOK {
			t.Errorf("Host %q: status = %d, want 200", host, status)
		}
	}
	if n := hits.Load(); n != int32(len(accepted)) {
		t.Errorf("upstream got %d request(s), want %d", n, len(accepted))
	}
}
