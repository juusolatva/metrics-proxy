package main

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestIsAPIEndpoint(t *testing.T) {
	cfg = Config{APIEndpoints: []string{"/api/v1/*", "/v1/", "/exact"}}

	tests := []struct {
		path string
		want bool
	}{
		{"/api/v1/chat", true},
		{"/api/v1/", true},
		{"/api/v2/chat", false},
		{"/api", false},
		{"/v1/chat/completions", true},
		{"/exact", true},
		{"/exactly", true},
		{"/other", false},
		// Cleaned like management paths, so these aren't forwarded unmetered.
		{"//v1/chat/completions", true},
		{"/./v1/chat/completions", true},
		{`\v1\chat\completions`, true},
		{"/api//v1/chat", true},
		{"/api/v1//", true}, // trailing slash kept
		{"//api", false},
	}
	for _, tt := range tests {
		if got := isAPIEndpoint(tt.path); got != tt.want {
			t.Errorf("isAPIEndpoint(%q) = %v, want %v", tt.path, got, tt.want)
		}
	}
}

func TestProxyForwardsRequestAndResponse(t *testing.T) {
	reqBody := `{"model":"qwen2.5-7b-instruct","messages":[{"role":"user","content":"Hello"}]}`

	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" || r.URL.RawQuery != "a=1" {
			t.Errorf("upstream got %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer token" {
			t.Errorf("upstream Authorization = %q", got)
		}
		if got := readAll(t, r.Body); got != reqBody {
			t.Errorf("upstream body = %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Upstream", "yes")
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, chatCompletionJSON)
	}))
	srv, logs := startProxy(t, target)

	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions?a=1", strings.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusCreated)
	}
	if got := resp.Header.Get("X-Upstream"); got != "yes" {
		t.Errorf("X-Upstream header = %q", got)
	}
	if got := readAll(t, resp.Body); got != chatCompletionJSON {
		t.Errorf("client body = %q, want upstream body unchanged", got)
	}

	waitForLog(t, logs, "Model: qwen2.5-7b-instruct | Tokens: 10 in / 20 out")
	if got := totalTokens(); got != 30 {
		t.Errorf("TotalTokens = %d, want 30", got)
	}
	if tps := lastTPS(t); tps <= 0 {
		t.Errorf("TokensPerSecond = %v, want derived rate > 0", tps)
	}
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	if len(metrics.History) != 1 {
		t.Errorf("len(History) = %d, want 1", len(metrics.History))
	}
}

func TestProxyLMStudioNativeJSON(t *testing.T) {
	body := `{"model_instance_id":"openai/gpt-oss-20b","output":[{"type":"message","content":"Hi"}],` +
		`"stats":{"input_tokens":646,"total_output_tokens":586,"reasoning_output_tokens":0,` +
		`"tokens_per_second":29.753900615398926,"time_to_first_token_seconds":1.088},"response_id":"resp_1"}`

	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		io.WriteString(w, body)
	}))
	srv, logs := startProxy(t, target)

	resp, err := http.Post(srv.URL+"/api/v1/chat", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	readAll(t, resp.Body)
	resp.Body.Close()

	waitForLog(t, logs, "TPS: 29.75 | TTFT: 1.09s")
	if !strings.Contains(logs.String(), "Model: openai/gpt-oss-20b") {
		t.Errorf("model missing from status line:\n%s", logs.String())
	}
	if got := totalTokens(); got != 646+586 {
		t.Errorf("TotalTokens = %d, want %d", got, 646+586)
	}
	if tps := lastTPS(t); tps != 29.753900615398926 {
		t.Errorf("TokensPerSecond = %v", tps)
	}
}

func TestProxyStreamsSSEWithoutBuffering(t *testing.T) {
	first := "data: {\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\n"
	rest := "data: {\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\n" +
		"data: {\"model\":\"m\",\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}\n\n" +
		"data: [DONE]\n\n"

	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }

	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, first)
		w.(http.Flusher).Flush()
		<-release
		io.WriteString(w, rest)
	}))
	srv, logs := startProxy(t, target)
	t.Cleanup(unblock) // runs before the servers close, so their handlers can finish

	// The headers and first event must arrive while the upstream is still
	// generating. A buffering proxy would block in http.Post itself, so the
	// request is made inside the timed goroutine.
	gotFirst := make(chan streamResult, 1)
	gotRest := make(chan streamResult, 1)
	go postAndReadInParts(srv.URL+"/v1/chat/completions", gotFirst, gotRest)

	select {
	case r := <-gotFirst:
		if r.err != nil {
			t.Fatal(r.err)
		}
		if r.body != first {
			t.Fatalf("first event = %q, want %q", r.body, first)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first SSE event not delivered before upstream finished; response is being buffered")
	}

	unblock()
	select {
	case r := <-gotRest:
		if r.err != nil {
			t.Fatal(r.err)
		}
		if r.body != rest {
			t.Errorf("remaining stream = %q, want %q", r.body, rest)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("rest of the stream not delivered after the upstream finished")
	}

	waitForLog(t, logs, "Model: m |")
	if got := totalTokens(); got != 7 {
		t.Errorf("TotalTokens = %d, want 7", got)
	}
	if tps := lastTPS(t); tps <= 0 {
		t.Errorf("TokensPerSecond = %v, want derived rate > 0", tps)
	}
}

type streamResult struct {
	body string
	err  error
}

// postAndReadInParts posts a streamed chat request to url and sends its first
// SSE event to first, then the rest of the stream to rest.
func postAndReadInParts(url string, first, rest chan<- streamResult) {
	resp, err := http.Post(url, "application/json", strings.NewReader(`{"stream":true}`))
	if err != nil {
		first <- streamResult{err: err}
		return
	}
	defer resp.Body.Close()

	br := bufio.NewReader(resp.Body)
	var sb strings.Builder
	for !strings.HasSuffix(sb.String(), "\n\n") {
		line, err := br.ReadString('\n')
		sb.WriteString(line)
		if err != nil {
			break
		}
	}
	first <- streamResult{body: sb.String()}

	b, err := io.ReadAll(br)
	rest <- streamResult{body: string(b), err: err}
}

func TestProxyLMStudioNativeSSE(t *testing.T) {
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, lmStudioV1Stream)
	}))
	srv, logs := startProxy(t, target)

	resp, err := http.Post(srv.URL+"/api/v1/chat", "application/json", strings.NewReader(`{"stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, resp.Body); got != lmStudioV1Stream {
		t.Errorf("client stream altered: %q", got)
	}
	resp.Body.Close()

	waitForLog(t, logs, "Model: openai/gpt-oss-20b |")
	if tokens, tps := totalTokens(), lastTPS(t); tokens != 329+268 || tps != 43.73 {
		t.Errorf("got tokens %d, tps %v", tokens, tps)
	}
}

func TestProxyForwardsBeyondWrapperLimit(t *testing.T) {
	for _, contentType := range []string{"application/json", "text/event-stream", "application/x-ndjson"} {
		t.Run(contentType, func(t *testing.T) { checkProxyWrapperLimit(t, contentType) })
	}
}

func checkProxyWrapperLimit(t *testing.T, contentType string) {
	t.Helper()
	payload := `{"model":"outer",` + wrappedMetrics(`{"model":"too-deep"}`, 64)[1:]
	body := metricsBody(contentType, payload)
	if contentType != "application/json" {
		body = append(body, metricsBody(contentType, `{"response":{"model":"next"}}`)...)
	}
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", contentType)
		w.Write(body)
	}))
	srv, logs := startProxy(t, target)
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if readAll(t, resp.Body) != string(body) {
		t.Fatal("inspection changed the forwarded response")
	}
	want := "outer"
	if contentType != "application/json" {
		want = "next" // later documents get a fresh inspection budget
	}
	waitForLog(t, logs, "Model: "+want+" |")
}

func TestProxyOllamaNativeNDJSON(t *testing.T) {
	stream := readFixture(t, "ol_chat_stream.ndjson")
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Write(stream)
	}))
	srv, logs := startProxy(t, target)
	cfg.APIEndpoints = append(cfg.APIEndpoints, "/api/*")

	resp, err := http.Post(srv.URL+"/api/chat", "application/json", strings.NewReader(`{"stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, resp.Body); got != string(stream) {
		t.Errorf("client stream altered: %q", got)
	}
	resp.Body.Close()

	waitForLog(t, logs, "Model: qwen3:4b-instruct-2507-q8_0 |")
	if tokens, tps := totalTokens(), lastTPS(t); tokens != 30 || !approxEqual(tps, 10/0.341097) {
		t.Errorf("got tokens %d, tps %v", tokens, tps)
	}
}

func TestUpstreamUnavailable(t *testing.T) {
	up := httptest.NewServer(http.NotFoundHandler())
	target, _ := url.Parse(up.URL)
	up.Close()
	srv, logs := startProxy(t, target)

	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusBadGateway)
	}
	if !strings.Contains(logs.String(), "[ERROR]") {
		t.Errorf("no error logged:\n%s", logs)
	}
}

// A client that disconnects mid-stream cancels the upstream request. The
// query is recorded as incomplete with what arrived until then.
func TestClientDisconnectMidStream(t *testing.T) {
	target, _ := startStreamingUpstream(t, streamFirst, streamRest)
	srv, logs := startProxy(t, target)
	cfg.Logging.Debug = true

	resp, _ := postStream(t, srv.URL)
	resp.Body.Close()
	waitFor(t, "incomplete query", func() bool { return strings.Contains(logs.String(), "| incomplete") })
	for _, want := range []string{"body ended before EOF (client disconnected or shutdown)", "| Model: m |"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs missing %q:\n%s", want, logs)
		}
	}
}

func TestNonAPIPathForwardedUnmetered(t *testing.T) {
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/tags" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"models":[{"name":"qwen3:4b","model":"qwen3:4b"}]}`)
	}))
	srv, logs := startProxy(t, target)

	for path, wantStatus := range map[string]int{"/api/tags": http.StatusOK, "/models": http.StatusNotFound} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != wantStatus {
			t.Errorf("%s: status = %d, want the upstream's %d", path, resp.StatusCode, wantStatus)
		}
		if path == "/api/tags" && !strings.Contains(string(body), "qwen3:4b") {
			t.Errorf("%s: body = %q, want the upstream's", path, body)
		}
		if want := fmt.Sprintf("[Proxy] GET %s %d (", path, wantStatus); !strings.Contains(logs.String(), want) {
			t.Errorf("logs missing %q:\n%s", want, logs.String())
		}
	}
	if !strings.Contains(logs.String(), "not metered)") {
		t.Errorf("logs don't mark the requests as not metered:\n%s", logs.String())
	}
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	if metrics.QueryCount != 0 {
		t.Errorf("QueryCount = %d, want unmetered requests not counted", metrics.QueryCount)
	}
}

func TestNonAPIPathNotForwarded(t *testing.T) {
	var hits atomic.Int32
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	}))
	srv, _ := startProxy(t, target)
	forward := false
	cfg.ForwardUnmatched = &forward

	resp, err := http.Get(srv.URL + "/admin")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}
	if hits.Load() != 0 {
		t.Error("non-API request was forwarded upstream")
	}
}

// Upstream requests use their own transport: no HTTP_PROXY (Go only exempts
// localhost, not LAN upstreams), more idle connections, and a header limit.
func TestUpstreamTransport(t *testing.T) {
	startProxy(t, &url.URL{Scheme: "http", Host: "localhost:1"})
	if proxy.Transport != upstreamTransport {
		t.Error("reverse proxy doesn't use upstreamTransport")
	}
	tr := upstreamTransport
	if tr.Proxy != nil || tr.MaxIdleConnsPerHost != 16 || tr.MaxResponseHeaderBytes != maxHeaderBytes {
		t.Errorf("upstreamTransport: Proxy set %t, MaxIdleConnsPerHost %d, MaxResponseHeaderBytes %d",
			tr.Proxy != nil, tr.MaxIdleConnsPerHost, tr.MaxResponseHeaderBytes)
	}
	if tr == http.DefaultTransport {
		t.Error("upstreamTransport is http.DefaultTransport")
	}
}

// bigHeaderUpstream answers like Ollama, with a response header larger than
// maxHeaderBytes.
func bigHeaderUpstream(t *testing.T) *url.URL {
	return startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Big", strings.Repeat("x", maxHeaderBytes+1))
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"version":"0.40.2"}`)
	}))
}

// Response headers beyond maxHeaderBytes are refused, for proxied
// requests and for the startup probe (so detectBackend uses the same
// transport: http.DefaultTransport allows 10 MiB).
func TestUpstreamResponseHeaderLimit(t *testing.T) {
	target := bigHeaderUpstream(t)
	srv, logs := startProxy(t, target)
	if resp := sendRequest(t, "GET", srv.URL+"/v1/models"); resp.StatusCode != http.StatusBadGateway {
		t.Errorf("status = %d, want 502", resp.StatusCode)
	}
	waitForLog(t, logs, "[ERROR] GET /v1/models: ")
	if !strings.Contains(logs.String(), "exceeded") {
		t.Errorf("want the header limit in the error:\n%s", logs)
	}
	if got := detectBackend(t.Context(), target); got != "" {
		t.Errorf("detectBackend() = %q, want \"\" for headers beyond the limit", got)
	}
}

// A Content-Type longer than maxContentTypeBytes is refused before any MIME
// parsing, also for unmetered paths (ReverseProxy parses it for those too).
func TestLongContentTypeRefused(t *testing.T) {
	var contentType atomic.Value
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", contentType.Load().(string))
		io.WriteString(w, chatCompletionJSON)
	}))
	srv, logs := startProxy(t, target)
	atLimit := "application/json; x=" + strings.Repeat("a", maxContentTypeBytes-len("application/json; x="))

	for _, p := range []string{"/v1/chat/completions", "/other"} {
		contentType.Store(atLimit)
		if resp := sendRequest(t, "GET", srv.URL+p); resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s with a %d-byte Content-Type: status = %d, want 200", p, len(atLimit), resp.StatusCode)
		}
		contentType.Store(atLimit + "a")
		if resp := sendRequest(t, "GET", srv.URL+p); resp.StatusCode != http.StatusBadGateway {
			t.Errorf("GET %s with a longer Content-Type: status = %d, want 502", p, resp.StatusCode)
		}
		want := fmt.Sprintf("[ERROR] GET %s: upstream Content-Type header too long (%d bytes, limit %d)\n", p, maxContentTypeBytes+1, maxContentTypeBytes)
		waitForLog(t, logs, want)
	}
	waitForQueries(t, 1) // the metered request within the limit
}

// A stream that arrives at once, in one read or in several back-to-back reads
// from the transport's buffer, has no measurable stream time: the time
// between its reads would only measure the proxy and give an absurd rate.
// Only a body that arrived in bursts is timed from first to last byte.
func TestStreamTimeNeedsPausesBetweenReads(t *testing.T) {
	pad := ": " + strings.Repeat("x", 64<<10) + "\n\n" // SSE comment, larger than the read buffers
	for _, tt := range []struct {
		name   string
		chunks []string // flushed with a pause between them
		basis  string
	}{
		{"one read", []string{streamFirst + streamRest}, "completion tokens / request duration"},
		{"several reads at once", []string{pad + streamFirst + pad + streamRest}, "completion tokens / request duration"},
		{"paused stream", []string{streamFirst, streamFirst, streamRest}, "completion tokens / stream time"},
		// Output in fields hasOutput doesn't know: timed from the first byte.
		{"paused stream, output not recognized", []string{unknownOutput, unknownOutput, streamRest}, "completion tokens / stream time"},
	} {
		t.Run(tt.name, func(t *testing.T) { checkStreamTimeBasis(t, tt.chunks, tt.basis) })
	}
}

// chunkReader returns one chunk per Read, after waiting delay (a server
// that pauses between chunks when delay > 0).
type chunkReader struct {
	chunks []string
	delay  time.Duration
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if len(r.chunks) == 0 {
		return 0, io.EOF
	}
	time.Sleep(r.delay)
	n := copy(p, r.chunks[0])
	r.chunks = r.chunks[1:]
	return n, nil
}

// Only reads that wait for the upstream count as pauses. A slow client (the
// time between reads) used to count too, and so did the race detector's
// slowdown of the proxy's own parsing, which made a buffered body look
// streamed.
func TestStreamWaitsCountUpstreamOnly(t *testing.T) {
	for _, tt := range []struct {
		name             string
		upstream, client time.Duration
		want             int
	}{
		{"slow client", 0, 5 * streamGap, 0},
		{"pausing upstream", 5 * streamGap, 0, 2},
	} {
		b := &meteredBody{ReadCloser: io.NopCloser(&chunkReader{chunks: []string{"a", "b", "c"}, delay: tt.upstream})}
		buf := make([]byte, 8)
		for range 3 { // not to EOF, which would record the query
			if _, err := b.Read(buf); err != nil {
				t.Fatal(err)
			}
			time.Sleep(tt.client)
		}
		if b.waits != tt.want {
			t.Errorf("%s: waits = %d, want %d", tt.name, b.waits, tt.want)
		}
	}
}

// unknownOutput is a streamed document whose output field hasOutput doesn't
// know, like LM Studio's tool_call.* events.
const unknownOutput = "data: {\"model\":\"m\",\"type\":\"tool_call.arguments\",\"arguments\":\"{}\"}\n\n"

func checkStreamTimeBasis(t *testing.T, chunks []string, basis string) {
	const delay = 50 * time.Millisecond
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay) // prompt processing: part of the request duration
		w.Header().Set("Content-Type", "text/event-stream")
		for i, c := range chunks {
			if i > 0 {
				time.Sleep(20 * streamGap)
			}
			io.WriteString(w, c)
			w.(http.Flusher).Flush()
		}
	}))
	srv, logs := startProxy(t, target)
	cfg.Logging.Debug = true
	postAndDrain(t, srv.URL+"/v1/chat/completions")
	waitForLog(t, logs, "| Total tokens: ")

	if got := logs.String(); !strings.Contains(got, "estimated as "+basis) {
		t.Errorf("want TPS estimated as %q:\n%s", basis, got)
	}
	// 2 completion tokens over the 40 ms of pauses or more: about 50 tok/s at
	// most. The proxy notes the first output only after parsing its chunk,
	// which the race detector can delay, so allow up to 100 (20 ms).
	if tps := lastTPS(t); tps <= 0 || tps > 100 {
		t.Errorf("TokensPerSecond = %v, want a plausible estimate (at most 100)", tps)
	}
}

// Events before the first output (a role-only chunk here, sent before model
// loading) don't count towards stream time: it runs from the first output,
// and only pauses after it count.
func TestStreamTimeFromFirstOutput(t *testing.T) {
	const preamble = "data: {\"model\":\"m\",\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n"
	const load = 500 * time.Millisecond
	const done = "data: {\"model\":\"m\",\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":10}}\n\ndata: [DONE]\n\n"
	for _, tt := range []struct {
		name   string
		chunks []string // the first is followed by the load pause, the others by short pauses
		basis  string
		minTPS float64 // the rate over the load pause alone: 10 tokens / 0.5 s
	}{
		{"paused after the output", []string{preamble, streamFirst, streamFirst, done}, "stream time", 10 / load.Seconds()},
		// The two pauses are both before the output. They used to count, so
		// the stream was timed from its first byte, load included.
		{"output arrives at once", []string{preamble, preamble, streamFirst + streamFirst + done}, "request duration", 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			checkStreamTimeFromOutput(t, tt.chunks, load, tt.basis, tt.minTPS)
		})
	}
}

func checkStreamTimeFromOutput(t *testing.T, chunks []string, load time.Duration, basis string, minTPS float64) {
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i, c := range chunks {
			switch i {
			case 0:
			case 1:
				time.Sleep(load)
			default:
				time.Sleep(20 * streamGap)
			}
			io.WriteString(w, c)
			w.(http.Flusher).Flush()
		}
	}))
	srv, logs := startProxy(t, target)
	cfg.Logging.Debug = true
	postAndDrain(t, srv.URL+"/v1/chat/completions")
	waitForLog(t, logs, "| Total tokens: ")

	got := logs.String()
	if !strings.Contains(got, "estimated as completion tokens / "+basis) {
		t.Errorf("want TPS estimated from the %s:\n%s", basis, got)
	}
	if basis == "stream time" && !strings.Contains(got, "from the first output") {
		t.Errorf("want the stream time measured from the first output:\n%s", got)
	}
	// At most about 250 (10 tokens over 2 pauses of 20 ms); up to 500 allows
	// for the first output being noted late (see checkStreamTimeBasis).
	if tps := lastTPS(t); tps <= minTPS || tps > 10/(20*time.Millisecond).Seconds() {
		t.Errorf("TokensPerSecond = %v, want above %v (the load excluded) and at most 500", tps, minTPS)
	}
}

// TestMeasuredTTFTIncludesModelLoad sends LM Studio's native stream with a
// pause before its first message.delta, as when the model is loaded first.
// The measured TTFT replaces the reported 0.03s (prompt processing only), and
// the reported TPS is kept.
func TestMeasuredTTFTIncludesModelLoad(t *testing.T) {
	const load = 150 * time.Millisecond
	stream := string(readFixture(t, "lm_v1_chat_stream.sse"))
	i := strings.Index(stream, "event: message.delta")
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, stream[:i]) // chat.start ... message.start
		w.(http.Flusher).Flush()
		time.Sleep(load)
		io.WriteString(w, stream[i:])
	}))
	srv, logs := startProxy(t, target)
	cfg.Logging.Debug = true
	path := filepath.Join(t.TempDir(), "stats.csv")
	rec, err := openCSVLog(path)
	if err != nil {
		t.Fatal(err)
	}
	csvLog = rec
	t.Cleanup(func() { rec.Close() })

	postAndDrain(t, srv.URL+"/api/v1/chat")
	waitForLog(t, logs, "| Total tokens: ")
	// The status line is printed before the CSV row is written.
	rows := waitForCSVRows(t, path, 2)
	checkMeasuredTTFT(t, logs.String(), rows, load)
}

func checkMeasuredTTFT(t *testing.T, logs string, rows [][]string, load time.Duration) {
	t.Helper()
	m := regexp.MustCompile(`TPS: 84\.25 \| TTFT: (\d+\.\d+)s`).FindStringSubmatch(logs)
	if m == nil {
		t.Fatalf("no reported TPS and TTFT in status line:\n%s", logs)
	}
	if ttft, _ := strconv.ParseFloat(m[1], 64); ttft < load.Seconds() || ttft > 2 {
		t.Errorf("TTFT %ss, want the measured time (at least %v)", m[1], load)
	}
	if !strings.Contains(logs, "first output in document 7") {
		t.Errorf("debug output lacks the first output document:\n%s", logs)
	}
	if len(rows) != 2 || len(rows[1]) != len(csvHeader) {
		t.Fatalf("CSV rows %q, want header and one row", rows)
	}
	row := rows[1]
	if ttft, _ := strconv.ParseFloat(row[10], 64); ttft < load.Seconds() || row[13] != "true" {
		t.Errorf("CSV ttft_seconds %q, ttft_measured %q; want at least %v and true", row[10], row[13], load)
	}
}

// A JSON response arrives whole, so its TTFT stays as the upstream reports it.
func TestReportedTTFTKeptForJSON(t *testing.T) {
	body := readFixture(t, "lm_v1_chat.json")
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	}))
	srv, logs := startProxy(t, target)
	postAndDrain(t, srv.URL+"/api/v1/chat")
	waitForLog(t, logs, "| TTFT: 0.11s |")
}
