package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// An upstream that breaks off its body is reported as such in the debug
// summary, not as a client disconnect.
func TestDebugUpstreamReadError(t *testing.T) {
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 1000\r\n\r\n"+streamFirst)
	}))
	srv, logs := startProxy(t, target)
	cfg.Logging.Debug = true
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
	if err == nil {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	waitForLog(t, logs, "| incomplete")
	for _, want := range []string{
		"body ended before EOF (upstream read error: ",
		"[ERROR] httputil: ReverseProxy read error during body copy: ", // through errorLog
	} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs missing %q:\n%s", want, logs)
		}
	}
}

// Errors that net/http logs itself go to out as escaped [ERROR] lines, not
// to stderr.
func TestErrorLogEscapesToOut(t *testing.T) {
	_, logs := startProxy(t, startUpstream(t, http.NotFoundHandler()))
	errorLog.Printf("http: bad request from %s", "a\x1b[31mb\n[Proxy] fake")
	if got, want := logs.String(), "[ERROR] http: bad request from a\\x1b[31mb\\n[Proxy] fake\n"; got != want {
		t.Errorf("logged %q, want %q", got, want)
	}
}

// debugTestUpstream serves the responses used by the debug logging tests.
func debugTestUpstream(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/v1/chat/completions": // non-streamed, usage but no rate: TPS estimated
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, chatCompletionJSON)
	case "/v1/completions": // streamed without include_usage
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"model\":\"m\",\"choices\":[]}\n\ndata: oops\n\ndata: [DONE]\n\n")
	case "/api/v1/chat": // LM Studio native stream cut short before chat.end
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "event: chat.start\ndata: {\"type\":\"chat.start\",\"model_instance_id\":\"m\"}\n\n")
	case "/v1/models": // JSON without inference data
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"object":"list","data":[]}`)
	default:
		w.Header().Set("Content-Type", "text/plain")
		io.WriteString(w, "hello")
	}
}

func TestDebugLoggingOffByDefault(t *testing.T) {
	srv, logs := startProxy(t, startUpstream(t, http.HandlerFunc(debugTestUpstream)))
	postAndDrain(t, srv.URL+"/v1/chat/completions")
	waitForLog(t, logs, "| Total tokens: ") // printed after any debug lines
	if strings.Contains(logs.String(), "[DEBUG]") {
		t.Errorf("debug lines printed with logging.debug off:\n%s", logs)
	}
}

func TestDebugLogging(t *testing.T) {
	target := startUpstream(t, http.HandlerFunc(debugTestUpstream))
	tests := []struct {
		path          string
		want, notWant []string
	}{
		{"/v1/chat/completions", []string{
			"POST /v1/chat/completions from 127.0.0.1:",
			"upstream http://" + target.Host + "/v1/chat/completions -> 200 after",
			`Content-Type "application/json"`,
			fmt.Sprintf("body ended at EOF after %d bytes", len(chatCompletionJSON)),
			"parsed as JSON: 1 JSON document(s), 0 invalid, 0 skipped",
			"estimated as completion tokens / request duration",
		}, nil},
		{"/v1/completions", []string{
			"parsed as SSE: 1 JSON document(s), 1 invalid, 0 skipped",
			`stream has no token usage; OpenAI-compatible clients must send "stream_options": {"include_usage": true}`,
		}, nil},
		// The native API always reports usage, at the end; include_usage doesn't apply.
		{"/api/v1/chat", []string{"stream has no token usage\n"}, []string{"include_usage"}},
		{"/v1/models", []string{
			"parsed as JSON: 1 JSON document(s), 0 invalid, 0 skipped",
			"no model, token or rate fields found; not counted as a query",
		}, nil},
		{"/v1/text", []string{
			`Content-Type "text/plain"`,
			"Content-Type not inspected",
			"body ended at EOF after 5 bytes",
		}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) { checkDebugOutput(t, target, tt.path, tt.want, tt.notWant) })
	}
}

// Query strings and user info may carry keys or passwords, so debug lines
// leave them out. The query is still forwarded; user info never was.
func TestDebugLoggingOmitsQueryAndUserInfo(t *testing.T) {
	seen := make(chan string, 2)
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.URL.RawQuery + " auth=" + r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"object":"list","data":[]}`)
	}))
	srv, logs := startProxy(t, target)
	cfg.Logging.Debug = true

	sendRequest(t, "GET", srv.URL+"/v1/models?api_key=secret-in-query")
	if got, want := <-seen, "api_key=secret-in-query auth="; got != want {
		t.Errorf("upstream got %q, want %q", got, want)
	}
	withUserInfo := &url.URL{Scheme: "http", User: url.UserPassword("user", "secret-password"),
		Host: "localhost", Path: "/v1/models", RawQuery: "k=secret-2"}
	status := rawRequest(t, srv.Listener.Addr().String(), "GET", withUserInfo.String())
	if status != http.StatusOK {
		t.Fatalf("absolute-form request with user info: status = %d, want 200", status)
	}
	if got, want := <-seen, "k=secret-2 auth="; got != want {
		t.Errorf("upstream got %q, want %q", got, want)
	}
	waitFor(t, "both requests logged", func() bool {
		return strings.Count(logs.String(), "[Proxy] GET /v1/models 200") == 2
	})
	got := logs.String()
	if strings.Contains(got, "secret") || strings.Contains(got, "user") {
		t.Errorf("debug lines contain a query string or user info:\n%s", got)
	}
	for _, want := range []string{
		"GET /v1/models from 127.0.0.1:",
		"upstream http://" + target.Host + "/v1/models -> 200 after",
	} {
		if strings.Count(got, want) != 2 {
			t.Errorf("want %q twice in logs:\n%s", want, got)
		}
	}
}

// A stream that ends before EOF may lack usage only because its last events
// never arrived, so no hint is printed for it.
func TestDebugNoUsageHintBeforeEOF(t *testing.T) {
	target, _ := startStreamingUpstream(t, streamFirst, streamRest)
	srv, logs := startProxy(t, target)
	cfg.Logging.Debug = true

	resp, _ := postStream(t, srv.URL)
	resp.Body.Close()
	waitForLog(t, logs, "| incomplete")
	if got := logs.String(); strings.Contains(got, "no token usage") {
		t.Errorf("usage hint printed for a stream cut off before EOF:\n%s", got)
	}
}

func TestUsageHint(t *testing.T) {
	for p, want := range map[string]bool{
		"/v1/chat/completions": true, "/v1/completions": true, "//v1/chat/completions/": true,
		"/api/v1/chat": false, "/v1/responses": false,
	} {
		if got := usageHint(p) != ""; got != want {
			t.Errorf("usageHint(%q) given: %t, want %t", p, got, want)
		}
	}
}

// checkDebugOutput sends one request with logging.debug on and checks that
// the debug lines contain want, not notWant, and share one request ID.
func checkDebugOutput(t *testing.T, target *url.URL, path string, want, notWant []string) {
	t.Helper()
	srv, logs := startProxy(t, target)
	cfg.Logging.Debug = true
	postAndDrain(t, srv.URL+path)
	// The status or [Proxy] line comes after all debug lines of the request.
	waitFor(t, "the request to be recorded", func() bool {
		got := logs.String()
		return strings.Contains(got, "| Total tokens: ") || strings.Contains(got, "[Proxy] ")
	})

	got := logs.String()
	for _, w := range want {
		if !strings.Contains(got, w) {
			t.Errorf("debug output missing %q:\n%s", w, got)
		}
	}
	for _, w := range notWant {
		if strings.Contains(got, w) {
			t.Errorf("debug output contains %q:\n%s", w, got)
		}
	}
	if ids := debugRequestIDs(got); len(ids) != 1 {
		t.Errorf("want one request ID across debug lines, got %v", ids)
	}
}

// debugRequestIDs returns the request IDs ("req N:") found in debug lines.
func debugRequestIDs(logs string) map[string]bool {
	ids := map[string]bool{}
	for line := range strings.SplitSeq(logs, "\n") {
		if rest, ok := strings.CutPrefix(line, "[DEBUG] req "); ok {
			ids[strings.SplitN(rest, ":", 2)[0]] = true
		}
	}
	return ids
}

func TestEscapeTruncated(t *testing.T) {
	long := strings.Repeat("m", 30)
	for _, tt := range []struct {
		in   string
		max  int
		want string
	}{
		{"short", 30, "short"},
		{"ääääää", 5, "ää..."},                                            // cut between runes
		{"a\x1bb", 6, `a\x1bb`},                                           // fits once escaped
		{"ab\x1bcdef", 8, `ab...`},                                        // an escape is not split
		{"\xff" + long, 10, `\xffmmm...`},                                 // invalid byte escaped, not U+FFFD
		{"\u202e" + long, 30, `\u202e` + strings.Repeat("m", 21) + "..."}, // escapes count with their length
	} {
		got := escapeTruncated(tt.in, tt.max)
		if got != tt.want {
			t.Errorf("escapeTruncated(%q, %d) = %q, want %q", tt.in, tt.max, got, tt.want)
		}
		if n := utf8.RuneCountInString(got); n > tt.max {
			t.Errorf("escapeTruncated(%q, %d) has %d runes, want at most %d", tt.in, tt.max, n, tt.max)
		}
	}
}

func TestEscapeControls(t *testing.T) {
	tests := []struct{ in, want string }{
		{"", ""},
		{"/v1/chat/completions?stream=true", "/v1/chat/completions?stream=true"},
		{"\x1b[2J\x1b]0;title\a", `\x1b[2J\x1b]0;title\a`},
		{"/a\r\n[12:00:00] #1 fake", `/a\r\n[12:00:00] #1 fake`},
		{"\x00\t\x7f", `\x00\t\x7f`},
		{"\u009b31m\u0085", `\u009b31m\u0085`},                                                         // C1: CSI, NEL
		{"a\u2028b\u2029c", `a\u2028b\u2029c`},                                                         // line and paragraph separators
		{"\u202eabc\u202c\u2066\u2069\u200f\u061c", `\u202eabc\u202c\u2066\u2069\u200f\u061c`},         // bidi controls
		{"\xff\xc0x\xe2\x80", `\xff\xc0x\xe2\x80`},                                                     // invalid UTF-8
		{`C:\dir\x1b "q"`, `C:\dir\x1b "q"`},                                                           // backslashes and quotes kept
		{"qwen3:4b-\u00e4-\u65e5\u672c-\ufffd", "qwen3:4b-\u00e4-\u65e5\u672c-\ufffd"},                 // printable non-ASCII, real U+FFFD
		{"\U0001f469\u200d\U0001f4bb soft\u00adhyphen", "\U0001f469\u200d\U0001f4bb soft\u00adhyphen"}, // other format characters
	}
	for _, tt := range tests {
		if got := escapeControls(tt.in); got != tt.want {
			t.Errorf("escapeControls(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

// TestEscapeControlsLossless escapes every byte, every rune up to U+00FF and
// the escaped separators and bidi controls on their own. The result must have
// nothing left to escape and unquote back to the input as a Go string.
func TestEscapeControlsLossless(t *testing.T) {
	var inputs []string
	for c := range 256 {
		inputs = append(inputs, string([]byte{byte(c)}), string(rune(c)))
	}
	for _, r := range []rune{0x061c, 0x200e, 0x200f, 0x2028, 0x2029, 0x202a, 0x202e, 0x2066, 0x2069} {
		inputs = append(inputs, string(r))
	}
	for _, in := range inputs {
		checkEscapedLossless(t, in)
	}
}

func checkEscapedLossless(t *testing.T, in string) {
	t.Helper()
	got := escapeControls(in)
	if unsafeInLog(got) {
		t.Errorf("escapeControls(%q) = %q, still contains characters to escape", in, got)
	}
	if !unsafeInLog(in) && got != in {
		t.Errorf("escapeControls(%q) = %q, want it unchanged", in, got)
	}
	if in == `"` || in == `\` {
		return // kept as is, so not a valid Go string body
	}
	if back, err := strconv.Unquote(`"` + got + `"`); err != nil || back != in {
		t.Errorf("escapeControls(%q) = %q, unquotes to %q (%v)", in, got, back, err)
	}
}

// unsafeInLog reports whether s contains what escapeControls escapes:
// invalid UTF-8, control characters, line or paragraph separators, or bidi
// controls.
func unsafeInLog(s string) bool {
	return !utf8.ValidString(s) || strings.IndexFunc(s, func(r rune) bool {
		return unicode.IsControl(r) || unicode.In(r, unicode.Bidi_Control, unicode.Zl, unicode.Zp)
	}) >= 0
}

// Status lines print the path of every request, so text with nothing to
// escape must not be copied.
func TestEscapeControlsCleanTextNotCopied(t *testing.T) {
	clean := "/v1/chat/completions?model=qwen3:4b&q=\u00e4\u65e5\u672c"
	if allocs := testing.AllocsPerRun(100, func() { _ = escapeControls(clean) }); allocs != 0 {
		t.Errorf("escapeControls allocated %v times for text with nothing to escape", allocs)
	}
}

// injectedPath decodes to a clear-screen escape sequence, CR LF, a fake
// status line and a bidi override; injectedLog is how it must be printed.
const (
	injectedPath = "/x%1b[2J%0d%0a[12:00:00]%20fake%e2%80%ae"
	injectedLog  = `/x\x1b[2J\r\n[12:00:00] fake\u202e`
)

func TestLogEscapesControlCharacters(t *testing.T) {
	t.Run("not metered, debug", testEscapedNotMetered)
	t.Run("not forwarded", testEscapedNotForwarded)
	t.Run("upstream unreachable", testEscapedUpstreamError)
	t.Run("no inference", testEscapedNoInference)
	t.Run("query and model name", testEscapedQuery)
}

func testEscapedNotMetered(t *testing.T) {
	srv, logs := startProxy(t, startUpstream(t, http.NotFoundHandler()))
	cfg.Logging.Debug = true
	postAndDrain(t, srv.URL+injectedPath+"?q=\u009b") // raw C1 CSI in the query, which isn't logged
	checkEscapedLogs(t, logs, 3, "[Proxy] POST "+injectedLog+" 404 (", "POST "+injectedLog+" from ", injectedLog+" -> 404 after ")
}

func testEscapedNotForwarded(t *testing.T) {
	srv, logs := startProxy(t, startUpstream(t, http.NotFoundHandler()))
	forward := false
	cfg.ForwardUnmatched = &forward
	postAndDrain(t, srv.URL+injectedPath)
	checkEscapedLogs(t, logs, 1, "[Proxy] Non-API request: POST "+injectedLog+"\n")
}

func testEscapedUpstreamError(t *testing.T) {
	up := httptest.NewServer(http.NotFoundHandler())
	target, _ := url.Parse(up.URL)
	up.Close()
	srv, logs := startProxy(t, target)
	postAndDrain(t, srv.URL+"/v1"+injectedPath)
	checkEscapedLogs(t, logs, 1, "[ERROR] POST /v1"+injectedLog+": ")
}

func testEscapedNoInference(t *testing.T) {
	srv, logs := startProxy(t, startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"object":"list","data":[]}`)
	})))
	postAndDrain(t, srv.URL+"/v1"+injectedPath)
	checkEscapedLogs(t, logs, 1, "[Proxy] POST /v1"+injectedLog+" 200 (")
}

func testEscapedQuery(t *testing.T) {
	srv, logs := startProxy(t, startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// 30 runes once escaped: the status line's limit, so shown whole.
		io.WriteString(w, `{"model":"\u001b[2J\r\n[12:00:00] #9\u202e",`+
			`"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}`)
	})))
	postAndDrain(t, srv.URL+"/v1"+injectedPath)
	checkEscapedLogs(t, logs, 1, " POST /v1"+injectedLog+` 200 | Model: \x1b[2J\r\n[12:00:00] #9\u202e | Tokens: 1 in / 2 out`)
}

// checkEscapedLogs waits for wantLines log lines, then checks that they
// contain each of want and nothing that escapeControls escapes.
func checkEscapedLogs(t *testing.T, logs *syncBuffer, wantLines int, want ...string) {
	t.Helper()
	waitFor(t, fmt.Sprintf("%d log lines", wantLines), func() bool {
		return strings.Count(logs.String(), "\n") >= wantLines
	})
	got := logs.String()
	if n := strings.Count(got, "\n"); n != wantLines {
		t.Errorf("got %d log lines, want %d: %q", n, wantLines, got)
	}
	if unsafeInLog(strings.ReplaceAll(got, "\n", "")) {
		t.Errorf("logs contain unescaped control characters: %q", got)
	}
	for _, w := range want {
		if !strings.Contains(got, w) {
			t.Errorf("logs missing %q: %q", w, got)
		}
	}
}

// A model name up to maxCaptureBytes long is shown as a 30-rune preview
// without escaping the whole name first.
func TestEscapeTruncatedBoundedWork(t *testing.T) {
	name := strings.Repeat("\x7f", maxCaptureBytes)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	got := escapeTruncated(name, 30)
	runtime.ReadMemStats(&after)
	if want := strings.Repeat(`\x7f`, 6) + "..."; got != want {
		t.Errorf("escapeTruncated = %q, want %q", got, want)
	}
	// Escaping the whole name first took 64 MiB plus a copy.
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 64<<10 {
		t.Errorf("allocated %d KiB for a 30-rune preview", alloc>>10)
	}
}
