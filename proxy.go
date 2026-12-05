package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// A streamed body's stream time is used as generation time only if the body
// arrived in bursts: at least minStreamWaits reads that waited streamGap or
// more for the upstream. A buffered body (short, or held back on the way) is
// read from the transport's buffer without waiting. Only the wait inside the
// read counts, not the time between reads, which also holds the proxy's own
// work and a slow client's writes. Generation at over 1000 tokens/s has
// shorter waits and falls back to the request duration too.
//
// Stream time runs from the first generated output (capture.firstOutput) to
// the last byte, and only waits after that output count, so events before
// it (a role-only chunk, response.created, keep-alive comments during model
// loading) don't add loading and prompt processing. For a stream whose
// output fields aren't recognized, it runs from the first byte.
const (
	streamGap      = time.Millisecond
	minStreamWaits = 2
)

// isAPIEndpoint checks if the request path matches an API endpoint pattern.
// A trailing "*" in a pattern is ignored; patterns match as path prefixes of
// the cleaned path (cleanPath), keeping a trailing slash, so "//v1/chat" and
// "/./v1/chat" are metered like "/v1/chat".
func isAPIEndpoint(raw string) bool {
	p := cleanPath(raw)
	if p != "/" && hasTrailingSeparator(raw) {
		p += "/"
	}
	for _, pattern := range cfg.APIEndpoints {
		if strings.HasPrefix(p, strings.TrimSuffix(pattern, "*")) {
			return true
		}
	}
	return false
}

// hasTrailingSeparator reports whether p ends in a path separator; a
// backslash counts, as in cleanPath.
func hasTrailingSeparator(p string) bool {
	return strings.HasSuffix(p, "/") || strings.HasSuffix(p, `\`)
}

// requestInfo describes an incoming request; it travels to the response
// side of the proxy via the request context.
type requestInfo struct {
	id     uint64 // sequence number, tells concurrent requests apart in debug lines
	start  time.Time
	method string
	path   string
	// metered is false for paths outside api_endpoints (forward_unmatched).
	metered bool
}

// requestSeq numbers forwarded requests for debug output.
var requestSeq atomic.Uint64

type requestInfoKey struct{}

// handleRequest processes incoming requests
func handleRequest(w http.ResponseWriter, r *http.Request) {
	if rejectRequest(w, r) {
		return
	}
	if !cfg.ForwardManagement && refuseManagement(w, r) {
		return
	}
	metered := isAPIEndpoint(r.URL.Path)
	if !metered && !cfg.forwardsUnmatched() {
		fmt.Fprintf(out, "[Proxy] Non-API request: %s %s\n", r.Method, escapeControls(r.URL.Path))
		http.NotFound(w, r)
		return
	}

	info := &requestInfo{id: requestSeq.Add(1), start: time.Now(), method: r.Method, path: r.URL.Path, metered: metered}
	// debugf's arguments are evaluated even when it prints nothing; don't
	// escape a client's (possibly long) path unless it is printed. The query
	// string is left out: it may carry keys or other private values.
	if cfg.Logging.Debug {
		debugf("req %d: %s %s from %s (metered: %t)",
			info.id, r.Method, escapeControls(r.URL.Path), r.RemoteAddr, metered)
	}
	ctx := context.WithValue(r.Context(), requestInfoKey{}, info)
	proxy.ServeHTTP(w, r.WithContext(ctx))
}

// rejectRequest refuses r, in every configuration, if its target isn't a
// path, its Host isn't allowed or its path has a ".." segment, and reports
// whether it did.
func rejectRequest(w http.ResponseWriter, r *http.Request) bool {
	if !hasPathTarget(r.URL) {
		fmt.Fprintf(out, "[Proxy] Rejected %s %s: request target is not a path\n", r.Method, escapeControls(redactedTarget(r.URL)))
		http.Error(w, "Bad Request: request target is not a path", http.StatusBadRequest)
		return true
	}
	if host := hostName(r.Host); !allowedHost(host) {
		fmt.Fprintf(out, "[Proxy] Rejected %s %s: Host %q not allowed (add %q to allowed_hosts if clients use this name)\n",
			r.Method, escapeControls(r.URL.Path), r.Host, host)
		http.Error(w, "Forbidden: Host not allowed", http.StatusForbidden)
		return true
	}
	if hasDotDotSegment(r.URL.Path) {
		fmt.Fprintf(out, "[Proxy] Rejected %s %s: \"..\" segment in path\n", r.Method, escapeControls(r.URL.Path))
		http.Error(w, `Bad Request: ".." segment in path`, http.StatusBadRequest)
		return true
	}
	return false
}

// Limits on headers. Real LLM servers and clients send a few hundred bytes;
// Go's default allows 10 MiB of response headers (1 MiB of request headers),
// and parsing a Content-Type with thousands of MIME parameters allocates a
// map for each, before the body capture limits apply.
const (
	maxHeaderBytes      = 64 << 10
	maxContentTypeBytes = 1 << 10
)

// upstreamTransport carries all requests to the upstream: proxied requests
// and the startup probes. It is http.DefaultTransport except that it
// ignores HTTP_PROXY and friends (the upstream is a local or LAN server,
// which an ambient proxy setting would otherwise route elsewhere; Go only
// exempts localhost), keeps more idle connections to the single upstream
// (the default keeps 2), and limits response headers.
var upstreamTransport = newUpstreamTransport()

func newUpstreamTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.MaxIdleConnsPerHost = 16
	t.MaxResponseHeaderBytes = maxHeaderBytes
	return t
}

// newReverseProxy returns a reverse proxy to target that records metrics
// from response bodies while streaming them to the client.
func newReverseProxy(target *url.URL) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Transport: upstreamTransport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			// SetURL keeps user info from an absolute-form request target
			// ("http://user:pass@host/…"). It isn't sent, but drop it so it
			// can't reach logs.
			pr.Out.URL.User = nil
			pr.SetXForwarded()
			// Let the transport negotiate compression and decompress
			// transparently, so the body can be inspected for metrics.
			pr.Out.Header.Del("Accept-Encoding")
		},
		// Flush every write so streamed tokens reach the client immediately.
		FlushInterval:  -1,
		ModifyResponse: meterResponse,
		ErrorHandler:   proxyError,
		ErrorLog:       errorLog,
	}
}

// meterResponse wraps the upstream response body so metrics are recorded
// once the body has been streamed to the client.
func meterResponse(resp *http.Response) error {
	// Checked first, for unmetered responses too: ReverseProxy parses the
	// Content-Type with mime.ParseMediaType after this hook returns.
	contentType := resp.Header.Get("Content-Type")
	if len(contentType) > maxContentTypeBytes {
		return fmt.Errorf("upstream Content-Type header too long (%d bytes, limit %d)", len(contentType), maxContentTypeBytes)
	}
	info, ok := resp.Request.Context().Value(requestInfoKey{}).(*requestInfo)
	if !ok {
		return nil
	}
	if cfg.Logging.Debug { // only escape the path when it is printed (see handleRequest)
		u := resp.Request.URL // without the query string, as in handleRequest
		debugf("req %d: upstream %s://%s%s -> %d after %.2fs, Content-Type %q",
			info.id, u.Scheme, u.Host, escapeControls(u.Path), resp.StatusCode, time.Since(info.start).Seconds(), contentType)
	}
	if !info.metered {
		// Logged when the headers arrive; the body is passed through as is.
		fmt.Fprintf(out, "[Proxy] %s %s %d (%.2fs, not metered)\n",
			info.method, escapeControls(info.path), resp.StatusCode, time.Since(info.start).Seconds())
		return nil
	}
	// A 101 response body is used for the upgraded connection and must not be
	// wrapped. Logged like an unmetered request, which it is.
	if resp.StatusCode == http.StatusSwitchingProtocols {
		debugf("req %d: protocol upgrade, connection not inspected", info.id)
		fmt.Fprintf(out, "[Proxy] %s %s %d (%.2fs, protocol upgrade, not metered)\n",
			info.method, escapeControls(info.path), resp.StatusCode, time.Since(info.start).Seconds())
		return nil
	}

	c := newCapture(contentType)
	if c == nil {
		debugf("req %d: Content-Type not inspected; only the duration is recorded", info.id)
	}
	resp.Body = &meteredBody{
		ReadCloser: resp.Body,
		info:       info,
		status:     resp.StatusCode,
		capture:    c,
	}
	return nil
}

// proxyError reports upstream failures to the client as 502 Bad Gateway.
func proxyError(w http.ResponseWriter, r *http.Request, err error) {
	fmt.Fprintf(out, "[ERROR] %s %s: %s\n", r.Method, escapeControls(r.URL.Path), escapeControls(err.Error()))
	http.Error(w, "Failed to connect to the upstream LLM server", http.StatusBadGateway)
}

// meteredBody passes an upstream response body through to the reverse proxy,
// feeding a copy to a capture, and records metrics when the body ends.
type meteredBody struct {
	io.ReadCloser
	info      *requestInfo
	status    int
	capture   capture   // nil when the body is not inspected
	firstByte time.Time // when the first body bytes were read
	lastByte  time.Time // when the last body bytes were read
	waits     int       // reads with data that waited streamGap or more for it
	readErr   error     // the first read error other than io.EOF
	output    time.Time // capture.firstOutput, noted in the read that found it
	outWaits  int       // waits in reads after the one with the first output
	bytes     int64
	eof       bool
	once      sync.Once
}

func (b *meteredBody) Read(p []byte) (int, error) {
	start := time.Now()
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.bytes += int64(n)
		b.noteRead(start, time.Now())
		if b.capture != nil {
			_, _ = b.capture.Write(p[:n]) // captures never fail; parse problems show in diag()
			if b.output.IsZero() {
				b.output = b.capture.firstOutput()
			}
		}
	}
	if err == io.EOF {
		b.eof = true
		b.finish()
	} else if err != nil && b.readErr == nil {
		b.readErr = err
	}
	return n, err
}

// noteRead updates the stream timing for a read with data that started at
// start and returned at now. A pause is a read that waited for the upstream.
// The time between reads also holds the proxy's own work (parsing the last
// chunk, writing it to the client), which a slow client or the race
// detector stretches beyond streamGap for a buffered body.
func (b *meteredBody) noteRead(start, now time.Time) {
	if b.firstByte.IsZero() {
		b.firstByte, b.lastByte = now, now
		return
	}
	b.lastByte = now
	if now.Sub(start) < streamGap {
		return
	}
	b.waits++
	if !b.output.IsZero() {
		b.outWaits++
	}
}

// Close records metrics even if the body was not read to the end, e.g.
// because the client disconnected mid-stream.
func (b *meteredBody) Close() error {
	err := b.ReadCloser.Close()
	b.finish()
	return err
}

// streamTime returns the generation time of a streamed body (see streamGap):
// from the first output, or the first byte if no output was recognized, to
// the last byte. It is 0 for a body that arrived at once, so completeDerived
// falls back to the request duration.
func (b *meteredBody) streamTime() time.Duration {
	if !b.output.IsZero() {
		if b.outWaits < minStreamWaits {
			return 0
		}
		return b.lastByte.Sub(b.output)
	}
	if b.waits < minStreamWaits {
		return 0
	}
	return b.lastByte.Sub(b.firstByte)
}

func (b *meteredBody) finish() {
	b.once.Do(func() {
		end := time.Now()

		var data MetricsData
		var streamTime time.Duration
		if b.capture != nil {
			data = b.capture.finish()
		}
		switch b.capture.(type) {
		case *sseCapture, *ndjsonCapture:
			streamTime = b.streamTime()
		}
		data.Duration = end.Sub(b.info.start)
		// TPS is estimated with the upstream's TTFT, before it is replaced:
		// the measured one includes model loading and, for a body held back
		// on the way, the whole generation.
		basis := data.completeDerived(streamTime)
		if b.capture != nil {
			if at := b.capture.firstOutput(); !at.IsZero() {
				data.TimeToFirstToken, data.TTFTMeasured = at.Sub(b.info.start), true
			}
		}

		if cfg.Logging.Debug {
			b.debugSummary(data, streamTime, basis)
		}
		recordQuery(b.info, b.status, data, b.eof)
	})
}

// debugSummary explains how the metrics of a finished body were obtained.
func (b *meteredBody) debugSummary(data MetricsData, streamTime time.Duration, basis string) {
	debugf("req %d: body ended %s after %d bytes", b.info.id, b.endDescription(streamTime), b.bytes)
	if b.capture != nil {
		b.debugCapture(data, basis)
	}
}

// endDescription says how the body ended and, if it was streamed, over what
// time.
func (b *meteredBody) endDescription(streamTime time.Duration) string {
	ended := "at EOF"
	switch {
	case b.eof:
	case b.readErr == nil, errors.Is(b.readErr, context.Canceled):
		// The proxy stopped reading: the client went away, or shutdown
		// canceled the upstream request.
		ended = "before EOF (client disconnected or shutdown)"
	default:
		ended = "before EOF (upstream read error: " + escapeControls(b.readErr.Error()) + ")"
	}
	if streamTime > 0 {
		from := "first byte"
		if !b.output.IsZero() {
			from = "first output"
		}
		ended += fmt.Sprintf(", stream time %.2fs from the %s", streamTime.Seconds(), from)
	}
	return ended
}

// debugCapture explains what the capture found in the body.
func (b *meteredBody) debugCapture(data MetricsData, basis string) {
	id := b.info.id
	d := b.capture.diag()
	debugf("req %d: parsed as %s: %d JSON document(s), %d invalid, %d skipped as larger than %d MiB",
		id, d.name, d.documents, d.invalid, d.oversized, maxCaptureBytes>>20)
	if data.TTFTMeasured {
		debugf("req %d: first output in document %d, %.2fs after the request (measured TTFT, includes model loading)",
			id, d.outputDoc, data.TimeToFirstToken.Seconds())
	}
	if basis != "" {
		debugf("req %d: no tokens/s reported; estimated as %s", id, basis)
	}
	if !data.hasInference() {
		debugf("req %d: no model, token or rate fields found; not counted as a query", id)
	} else if b.streamLacksUsage(d, data) {
		debugf("req %d: stream has no token usage%s", id, usageHint(b.info.path))
	}
}

// streamLacksUsage reports whether a complete SSE stream reported no token
// usage. Not before EOF: usage comes in the last events, which may not have
// arrived.
func (b *meteredBody) streamLacksUsage(d captureDiag, data MetricsData) bool {
	return d.name == "SSE" && data.TotalTokens == 0 && b.eof
}

// usageHint explains a missing token usage in a complete SSE stream from
// path. OpenAI-style completions endpoints only send usage on request; other
// APIs (LM Studio native, Responses) always do, so for them nothing is added.
func usageHint(p string) string {
	if strings.HasSuffix(cleanPath(p), "/completions") {
		return `; OpenAI-compatible clients must send "stream_options": {"include_usage": true}`
	}
	return ""
}

// queryRecord is one recorded query, as the status line and the CSV row
// show it. complete is false for a body that ended before EOF.
type queryRecord struct {
	at       time.Time
	info     *requestInfo
	status   int
	data     MetricsData
	complete bool
}

// recordQuery updates the global metrics and prints a status line. Responses
// without inference data (model listings, errors, ...) are only logged.
func recordQuery(info *requestInfo, status int, data MetricsData, complete bool) {
	if !data.hasInference() {
		fmt.Fprintf(out, "[Proxy] %s %s %d (%.2fs)\n",
			info.method, escapeControls(info.path), status, data.Duration.Seconds())
		return
	}

	q := queryRecord{at: time.Now(), info: info, status: status, data: data, complete: complete}
	snap := updateGlobalMetrics(data)
	displayMetrics(q, snap)
	if csvLog != nil {
		if err := csvLog.record(q); err != nil {
			fmt.Fprintf(out, "[ERROR] writing CSV: %v\n", err)
		}
	}
}
