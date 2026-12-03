package main

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path"
	"strings"
)

// cleanPath reads backslashes as slashes (as WHATWG URL parsers do) and
// cleans the (decoded) request path p, so repeated slashes and "." segments,
// which upstream routers may accept, don't change how it is classified.
func cleanPath(p string) string {
	return path.Clean("/" + strings.ReplaceAll(p, `\`, "/"))
}

// managementEndpoints are upstream API paths that change which models the
// server has or runs, or concern its ollama.com account, rather than query
// it. Unless forward_management is set they are not forwarded, even when they
// match api_endpoints (such as Ollama's "/api/*"). Queries that use the
// account (cloud models, Ollama's web search and fetch) are forwarded like
// any other query.
var managementEndpoints = []string{
	// Ollama native API: model management, then the signed-in account
	"/api/pull", "/api/push", "/api/create", "/api/copy", "/api/delete", "/api/blobs",
	"/api/me", "/api/signout", "/api/user/keys",
	// LM Studio native REST API
	"/api/v1/models/load", "/api/v1/models/unload", "/api/v1/models/download",
}

// isManagementEndpoint reports whether the (decoded) request path is one of
// managementEndpoints or below one. The path is cleaned (cleanPath, which
// also reads backslashes as slashes) and lowercased first, so repeated or
// trailing slashes and case variants that an upstream router may accept
// match too. Paths with ".." segments are refused before this check
// (hasDotDotSegment), since cleaning them can remove the endpoint's prefix.
func isManagementEndpoint(p string) bool {
	p = strings.ToLower(cleanPath(p))
	for _, e := range managementEndpoints {
		if p == e || strings.HasPrefix(p, e+"/") {
			return true
		}
	}
	return false
}

// hasDotDotSegment reports whether the (decoded) request path has a ".."
// segment, with backslashes also counted as separators. The proxy checks
// paths after path.Clean but forwards them as sent, so for such a path the
// two can differ: "/api/blobs/.." is checked as "/api", but a router that
// leaves dot segments alone can match it as "/api/blobs/{digest}", and one
// that resolves "\" as a separator can reach a path the check never saw.
// Clients resolve dot segments before sending, so these paths are refused
// whatever the configuration.
func hasDotDotSegment(p string) bool {
	isSep := func(r rune) bool { return r == '/' || r == '\\' }
	for seg := range strings.FieldsFuncSeq(p, isSep) {
		if seg == ".." {
			return true
		}
	}
	return false
}

// offersUpgrade reports whether h's Upgrade header offers a protocol other
// than h2c, i.e. asks to turn the connection into a tunnel (WebSocket).
func offersUpgrade(h http.Header) bool {
	for _, v := range h.Values("Upgrade") {
		for p := range strings.SplitSeq(v, ",") {
			if p = strings.TrimSpace(p); p != "" && !strings.EqualFold(p, "h2c") {
				return true
			}
		}
	}
	return false
}

// localSuffixes are domains reserved for local use (RFC 6761, RFC 6762,
// ICANN's .internal, RFC 8375), which public DNS can't answer for. ".lan" is
// left out: it is not reserved and could still be delegated.
var localSuffixes = []string{".localhost", ".local", ".internal", ".home.arpa"}

// hostName returns the host in a Host header value (host or host:port)
// without port, IPv6 brackets and trailing dot, in lowercase.
func hostName(hostport string) string {
	host, _, err := net.SplitHostPort(hostport)
	if err != nil {
		host = strings.TrimSuffix(strings.TrimPrefix(hostport, "["), "]") // no port
	}
	return strings.ToLower(strings.TrimSuffix(host, "."))
}

// allowedHost reports whether host (from hostName) names the proxy in a way
// a DNS rebinding attack can't. The proxy replaces the Host header when
// forwarding, so the upstream's own check never sees it. Like Ollama's own
// check, it accepts an empty host, IP addresses, localhost, names in
// localSuffixes and this machine's hostname, plus cfg.AllowedHosts.
func allowedHost(host string) bool {
	if _, err := netip.ParseAddr(host); err == nil || host == "" {
		return true // an IP address involves no DNS lookup to rebind
	}
	if host == "localhost" || hasSuffix(host, localSuffixes) {
		return true
	}
	if name, err := os.Hostname(); err == nil && host == strings.ToLower(name) {
		return true
	}
	return cfg.allowsHost(host)
}

// hasSuffix reports whether s ends with one of suffixes.
func hasSuffix(s string, suffixes []string) bool {
	for _, suffix := range suffixes {
		if strings.HasSuffix(s, suffix) {
			return true
		}
	}
	return false
}

// refuseManagement answers r with 403 Forbidden, without contacting the
// upstream, if it is a management request or asks for a protocol upgrade, and
// reports whether it did. It runs while forward_management is false.
//
// An upgraded connection is a tunnel to the upstream: requests sent over it
// don't pass through handleRequest. LM Studio's SDK API runs over WebSocket
// (/llm, /repository, ...) and loads and downloads models that way. An
// Upgrade header offering only h2c is removed instead: clients such as Java's
// HttpClient add it to ordinary requests and stay on HTTP/1.1 when the
// server doesn't switch, so the request is forwarded as plain HTTP/1.1.
func refuseManagement(w http.ResponseWriter, r *http.Request) bool {
	var what string
	switch {
	case isManagementEndpoint(r.URL.Path):
		what = "Management request"
	case offersUpgrade(r.Header):
		what = "Protocol upgrade"
	default:
		r.Header.Del("Upgrade") // at most an h2c offer; the upstream can't switch without it
		return false
	}
	fmt.Fprintf(out, "[Proxy] %s not forwarded: %s %s (forward_management: false)\n", what, r.Method, escapeControls(r.URL.Path))
	http.Error(w, what+" not forwarded by the proxy (forward_management: false)", http.StatusForbidden)
	return true
}

// hasPathTarget reports whether a request's target is a path: the usual
// origin form ("/v1/chat"), or an absolute URL with a path. Other targets
// leave URL.Path empty or not starting with "/", so the path checks would
// pass while the upstream sees something else: an opaque target such as
// "a:x:/api/delete" is forwarded as "x:/api/delete", which a Go upstream
// (Ollama) routes to /api/delete. Clients send only paths to a reverse proxy.
func hasPathTarget(u *url.URL) bool {
	return u.Opaque == "" && strings.HasPrefix(u.Path, "/")
}

// redactedTarget returns a request target for logging without user info,
// query string or fragment, which may carry passwords or keys.
func redactedTarget(u *url.URL) string {
	c := *u
	c.User, c.RawQuery, c.ForceQuery, c.Fragment, c.RawFragment = nil, "", false, "", ""
	return c.String()
}
