package main

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// syncBuffer is a goroutine-safe buffer for capturing status output.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func resetMetrics() {
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	metrics.TotalTokens = 0
	metrics.QueryCount = 0
	metrics.TotalDuration = 0
	metrics.History = nil
}

// lastTPS returns the tokens/s recorded for the most recent query.
func lastTPS(t *testing.T) float64 {
	t.Helper()
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	if len(metrics.History) == 0 {
		t.Fatal("no query recorded")
	}
	return metrics.History[len(metrics.History)-1]
}

// totalTokens returns the tokens summed over all recorded queries.
func totalTokens() int64 {
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	return metrics.TotalTokens
}

// startUpstream starts a fake LM Studio server and returns its URL.
func startUpstream(t *testing.T, h http.Handler) *url.URL {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

// captureOut points out at a new buffer until the test ends and returns it.
func captureOut(t *testing.T) *syncBuffer {
	t.Helper()
	saved := out
	t.Cleanup(func() { out = saved })
	logs := &syncBuffer{}
	out = logs
	return logs
}

// startProxy resets global state and starts a proxy forwarding to target.
// It returns the proxy server and the buffer receiving its status output.
func startProxy(t *testing.T, target *url.URL) (*httptest.Server, *syncBuffer) {
	t.Helper()
	logs := captureOut(t)
	cfg = Config{
		APIEndpoints: []string{"/v1/*", "/api/v1/*"},
		Metrics:      MetricsConfig{HistoryPoints: 10},
	}
	resetMetrics()
	csvLog = nil
	proxy = newReverseProxy(target)

	srv := httptest.NewServer(http.HandlerFunc(handleRequest))
	t.Cleanup(srv.Close)
	return srv, logs
}

// waitFor polls cond until it returns true or a deadline passes. Metrics are
// recorded on the proxy's goroutine, possibly just after the client has
// received the full body.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitForLog waits until the proxy output contains want. Use it rather than
// waitForQueries before checking status lines: the query count advances
// before the status line is printed and the CSV row written.
func waitForLog(t *testing.T, logs *syncBuffer, want string) {
	t.Helper()
	waitFor(t, fmt.Sprintf("output %q", want), func() bool { return strings.Contains(logs.String(), want) })
}

func waitForQueries(t *testing.T, n int) {
	t.Helper()
	waitFor(t, fmt.Sprintf("%d recorded queries", n), func() bool {
		metrics.mu.Lock()
		defer metrics.mu.Unlock()
		return metrics.QueryCount >= n
	})
}

func readAll(t *testing.T, r io.Reader) string {
	t.Helper()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

const chatCompletionJSON = `{"id":"chatcmpl-1","object":"chat.completion","model":"qwen2.5-7b-instruct",` +
	`"choices":[{"index":0,"message":{"role":"assistant","content":"Hi"},"finish_reason":"stop"}],` +
	`"usage":{"prompt_tokens":10,"completion_tokens":20,"total_tokens":30}}`

const lmStudioV1Stream = "event: chat.start\r\ndata: {\"type\":\"chat.start\",\"model_instance_id\":\"openai/gpt-oss-20b\"}\r\n\r\n" +
	"event: message.delta\r\ndata: {\"type\":\"message.delta\",\"content\":\"Hi\"}\r\n\r\n" +
	"event: chat.end\r\ndata: {\"type\":\"chat.end\",\"result\":{\"model_instance_id\":\"openai/gpt-oss-20b\"," +
	"\"output\":[],\"stats\":{\"input_tokens\":329,\"total_output_tokens\":268,\"reasoning_output_tokens\":5," +
	"\"tokens_per_second\":43.73,\"time_to_first_token_seconds\":0.781},\"response_id\":\"resp_02\"}}\r\n\r\n"

// readFixture returns a response captured from a real server in testdata/.
func readFixture(t testing.TB, name string) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// parseInChunks writes body to a new capture for contentType in chunks of
// chunkSize bytes and returns what it found.
func parseInChunks(t *testing.T, contentType string, body []byte, chunkSize int) (MetricsData, captureDiag) {
	t.Helper()
	c := newCapture(contentType)
	if c == nil {
		t.Fatalf("no capture for %q", contentType)
	}
	for b := body; len(b) > 0; b = b[min(chunkSize, len(b)):] {
		c.Write(b[:min(chunkSize, len(b))])
	}
	return c.finish(), c.diag()
}

// Synthetic wrappers exercise hostile inputs not present in the real captures.
func wrappedMetrics(payload string, depth int) string {
	for i := range depth {
		key := "result"
		if i%2 != 0 {
			key = "response"
		}
		payload = `{"` + key + `":` + payload + `}`
	}
	return payload
}

func metricsBody(contentType, payload string) []byte {
	if contentType == "text/event-stream" {
		return []byte("data: " + payload + "\n\n")
	}
	return []byte(payload + "\n")
}

func approxEqual(a, b float64) bool {
	return math.Abs(a-b) < 1e-6
}

// startStreamingUpstream serves an SSE response whose first event is sent
// immediately and whose rest is sent once release is closed.
func startStreamingUpstream(t *testing.T, first, rest string) (target *url.URL, release func()) {
	t.Helper()
	ch := make(chan struct{})
	var once sync.Once
	release = func() { once.Do(func() { close(ch) }) }
	target = startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, first)
		w.(http.Flusher).Flush()
		select {
		case <-ch:
			io.WriteString(w, rest)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(release) // runs before the upstream closes
	return target, release
}

// postStream sends a streaming request and reads the first SSE event.
func postStream(t *testing.T, base string) (*http.Response, *bufio.Reader) {
	t.Helper()
	resp, err := http.Post(base+"/v1/chat/completions", "application/json", strings.NewReader(`{"stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	br := bufio.NewReader(resp.Body)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("reading first event: %v", err)
		}
		if line == "\n" {
			return resp, br
		}
	}
}

const (
	streamFirst = "data: {\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\n"
	streamRest  = "data: {\"model\":\"m\",\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}\n\n" +
		"data: [DONE]\n\n"
)

// rawRequest sends a request with target written as is, which http.Client
// can't do for targets that aren't URLs with a path, and returns the status.
func rawRequest(t *testing.T, addr, method, target string) int {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprintf(conn, "%s %s HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", method, target)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

// startCountingUpstream starts a fake upstream that counts the requests
// reaching it. It accepts WebSocket handshakes, as LM Studio's SDK API does,
// and echoes the first 4 bytes sent over the upgraded connection. Other
// requests get a JSON body and an X-Upgrade-Seen header with the Upgrade
// header they arrived with.
func startCountingUpstream(t *testing.T) (*url.URL, *atomic.Int32) {
	t.Helper()
	hits := &atomic.Int32{}
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			echoUpgraded(t, w)
			return
		}
		w.Header().Set("X-Upgrade-Seen", r.Header.Get("Upgrade"))
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"status":"success"}`)
	}))
	return target, hits
}

// echoUpgraded switches the connection to a WebSocket and echoes 4 bytes.
func echoUpgraded(t *testing.T, w http.ResponseWriter) {
	conn, brw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		t.Error(err)
		return
	}
	defer conn.Close()
	brw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
	brw.Flush()
	buf := make([]byte, 4)
	if _, err := io.ReadFull(brw, buf); err == nil {
		brw.Write(buf)
		brw.Flush()
	}
}

// sendRequest sends a request with the given header name/value pairs and
// returns the response, with its body read and closed. The body of a 101
// (an upgraded connection, which doesn't end) is closed unread.
func sendRequest(t *testing.T, method, url string, header ...string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		io.Copy(io.Discard, resp.Body)
	}
	resp.Body.Close()
	return resp
}

// webSocketHandshake holds the headers of a WebSocket opening handshake.
var webSocketHandshake = []string{
	"Connection", "Upgrade", "Upgrade", "websocket",
	"Sec-WebSocket-Version", "13", "Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==", // betterleaks:allow (RFC 6455 sample nonce, not a secret)
}

// openWebSocket sends a WebSocket handshake to url and returns the upgraded
// connection.
func openWebSocket(t *testing.T, url string) io.ReadWriteCloser {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(webSocketHandshake); i += 2 {
		req.Header.Set(webSocketHandshake[i], webSocketHandshake[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	conn, ok := resp.Body.(io.ReadWriteCloser)
	if resp.StatusCode != http.StatusSwitchingProtocols || !ok {
		resp.Body.Close()
		t.Fatalf("status = %d, writable body %t; want 101 and an upgraded connection", resp.StatusCode, ok)
	}
	return conn
}

func tryReadCSV(path string) ([][]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return csv.NewReader(f).ReadAll()
}

// waitForCSVRows polls path until it holds at least n rows and returns them.
// A row may be read while it is being written (more likely on Windows), so
// parse errors mean "not yet" rather than failing the test.
func waitForCSVRows(t *testing.T, path string, n int) [][]string {
	t.Helper()
	var rows [][]string
	waitFor(t, fmt.Sprintf("%d CSV rows", n), func() bool {
		var err error
		rows, err = tryReadCSV(path)
		return err == nil && len(rows) >= n
	})
	return rows
}

// postAndDrain sends an empty JSON request through the proxy and reads the
// whole response.
func postAndDrain(t *testing.T, url string) {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	readAll(t, resp.Body)
}

// diagCounts are the document counts of a captureDiag, compared as one value.
type diagCounts struct{ documents, invalid, oversized int }

func (d captureDiag) counts() diagCounts {
	return diagCounts{documents: d.documents, invalid: d.invalid, oversized: d.oversized}
}

// useCSVLog opens a new CSV file in t's temporary directory as csvLog and
// returns its path. Call it after startProxy, which resets csvLog.
func useCSVLog(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "stats.csv")
	rec, err := openCSVLog(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rec.Close() }) // the test has checked what it needs
	csvLog = rec
	return path
}

// allocatedDuring returns the bytes allocated while f ran. TotalAlloc only
// grows, so a garbage collection in between doesn't change the result.
func allocatedDuring(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// checkContains reports each of wants that text lacks.
func checkContains(t *testing.T, text string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(text, w) {
			t.Errorf("missing %q in:\n%s", w, text)
		}
	}
}

// checkLacks reports each of unwanted that text contains.
func checkLacks(t *testing.T, text string, unwanted ...string) {
	t.Helper()
	for _, u := range unwanted {
		if strings.Contains(text, u) {
			t.Errorf("unexpected %q in:\n%s", u, text)
		}
	}
}
