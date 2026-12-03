package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"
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

// startProxy resets global state and starts a proxy forwarding to target.
// It returns the proxy server and the buffer receiving its status output.
func startProxy(t *testing.T, target *url.URL) (*httptest.Server, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	out = logs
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

func TestParseConfigDefaults(t *testing.T) {
	for _, data := range []string{"", "# only a comment\n", "proxy_port: 0\napi_endpoints: []\n"} {
		c, err := parseConfig([]byte(data))
		if err != nil {
			t.Fatalf("%q: %v", data, err)
		}
		if c.ProxyPort != 11436 || !c.forwardsUnmatched() || c.Server.Host != "localhost" || c.Server.Port != 1234 || c.Metrics.HistoryPoints != 10 ||
			fmt.Sprint(c.APIEndpoints) != "[/api/v1/* /v1/*]" {
			t.Errorf("%q: defaults not applied: %+v", data, c)
		}
	}

	c, err := parseConfig([]byte("api_endpoints: [\"/api/*\"]\n"))
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(c.APIEndpoints) != "[/api/*]" {
		t.Errorf("APIEndpoints = %q, want the configured list only", c.APIEndpoints)
	}

	for data, want := range map[string]bool{"forward_unmatched: false\n": false, "forward_unmatched: true\n": true} {
		c, err := parseConfig([]byte(data))
		if err != nil {
			t.Fatal(err)
		}
		if c.forwardsUnmatched() != want {
			t.Errorf("%q: forwardsUnmatched() = %t, want %t", data, !want, want)
		}
	}
}

func TestParseConfigValidates(t *testing.T) {
	for _, tt := range []struct{ data, want string }{
		{"proxy_port: -1\n", "proxy_port: -1 is not a port number"},
		{"proxy_port: 70000\n", "proxy_port: 70000 is not a port number"},
		{"server:\n  port: 65536\n", "server.port: 65536 is not a port number"},
		{"server:\n  host: \"http://localhost\"\n", "without a scheme"},
		{"server:\n  host: \"localhost:1234\"\n", "give the port in server.port"},
		{"server:\n  host: \"[::1]:1234\"\n", "give the port in server.port"},
		{"server:\n  host: \"[::1]\"\n", "without brackets"},
		{"server:\n  host: \"localhost/v1\"\n", "is not a host name or IP address"},
		{"server:\n  host: \"user@host\"\n", "is not a host name or IP address"},
		{"server:\n  host: \"local host\"\n", "is not a host name or IP address"},
		{"api_endpoints: [\"\"]\n", `api_endpoints: "" is not a path`},
		{"api_endpoints: [\"*\"]\n", `"/*" meters every path`},
		{"api_endpoints: [\"v1/*\"]\n", `api_endpoints: "v1/*" is not a path`},
		{"api_endpoints: [\"/v1/**\"]\n", `"*" works only at the end`},
		{"api_endpoints: [\"/v1/*/chat\"]\n", `"*" works only at the end`},
		{"api_endpoints: [\"/v1/./chat\"]\n", `never matches, since request paths are cleaned first; write "/v1/chat"`},
		{"api_endpoints: [\"//v1/*\"]\n", `write "/v1/*"`},
		{"api_endpoints: [\"/v1/../api/*\"]\n", `write "/api/*"`},
		{"api_endpoints: [\"/v1//*\"]\n", `write "/v1/*"`},
		{"api_endpoints: ['/v1\\chat']\n", `write "/v1/chat"`},
		{"allowed_hosts: [\"llm.example.com:11436\"]\n", "without a port"},
		{"allowed_hosts: [\"http://llm.example.com\"]\n", "without a scheme"},
		{"allowed_hosts: [\"llm.example.com.\"]\n", "without a trailing dot"},
		{"allowed_hosts: [\"*.lan.\"]\n", "without a trailing dot"},
		{"allowed_hosts: [\"\"]\n", "empty entry"},
		{"allowed_hosts: [\"*.\"]\n", `"*" works only alone or as "*.example"`},
		{"allowed_hosts: [\"*lan\"]\n", `"*" works only alone or as "*.example"`},
		{"allowed_hosts: [\"a.*.lan\"]\n", `"*" works only alone or as "*.example"`},
		{"allowed_hosts: [\"*.*.lan\"]\n", `"*" works only alone or as "*.example"`},
		{"allowed_hosts: [\"llm example\"]\n", "not a host name"},
		{"allowed_hosts: [\"llm.example.com/v1\"]\n", "not a host name"},
		{"allowed_hosts: [\"[::1]\"]\n", "not a host name"},
		{"metrics:\n  history_points: -1\n", "metrics.history_points: -1 must be at least 1"},
	} {
		if _, err := parseConfig([]byte(tt.data)); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%q: err = %v, want it to contain %q", tt.data, err, tt.want)
		}
	}
	for _, data := range []string{
		"proxy_port: 65535\nserver:\n  port: 1\n",
		"server:\n  host: \"::1\"\n", "server:\n  host: \"192.168.1.20\"\n", "server:\n  host: \"gpu-box.lan\"\n",
		"api_endpoints: [\"/\", \"/*\"]\n",
		"api_endpoints: [\"/api/v1/*\", \"/v1\", \"/api/\", \"/V1/Chat\"]\n",
		"allowed_hosts: [\"*\", \"*.lan\", \"LLM.Example.com\", \"gpu-box\", \"xn--bcher-kva.example\"]\n",
		"metrics:\n  history_points: 1\n",
	} {
		if _, err := parseConfig([]byte(data)); err != nil {
			t.Errorf("%q: %v, want it accepted", data, err)
		}
	}
}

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

func TestParseConfigForwardManagement(t *testing.T) {
	if c, err := parseConfig(nil); err != nil || c.ForwardManagement {
		t.Errorf("empty config: ForwardManagement = %t, %v; want false by default", c.ForwardManagement, err)
	}
	if c, err := parseConfig([]byte("forward_management: true\n")); err != nil || !c.ForwardManagement {
		t.Errorf("forward_management: true: ForwardManagement = %t, %v; want true", c.ForwardManagement, err)
	}
}

func TestParseConfigFile(t *testing.T) {
	data, err := os.ReadFile("config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c, err := parseConfig(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.APIEndpoints) == 0 {
		t.Error("config.yaml defines no api_endpoints")
	}
}

func TestParseConfigRejectsUnknownKeys(t *testing.T) {
	for _, tt := range []struct{ data, want string }{
		{"metrics:\n  histroy_points: 5\n", "line 2: field histroy_points not found"},
		{"proxy_port: 8080\nproxyport: 9090\n", "line 2: field proxyport not found"},
		{"metrics:\n  mode: \"periodic\"\n", "field mode not found"}, // removed setting
		{"upstream:\n  host: x\n", "field upstream not found"},
		{"lm_studio:\n  host: x\n", "field lm_studio not found"}, // renamed to server
	} {
		if _, err := parseConfig([]byte(tt.data)); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%q: err = %v, want it to contain %q", tt.data, err, tt.want)
		}
	}
}

// TestParseConfigYAMLRules pins the YAML behavior parseConfig relies on from
// go.yaml.in/yaml/v4, error wording included, so that a dependency bump
// changing it fails here instead of changing how config files load.
func TestParseConfigYAMLRules(t *testing.T) {
	// YAML 1.1 booleans; explicit document start and end markers.
	for data, want := range map[string]bool{
		"forward_unmatched: no\n": false, "forward_unmatched: off\n": false,
		"forward_unmatched: yes\n": true, "---\nforward_unmatched: on\n...\n": true,
	} {
		c, err := parseConfig([]byte(data))
		if err != nil {
			t.Fatalf("%q: %v", data, err)
		}
		if c.forwardsUnmatched() != want {
			t.Errorf("%q: forwardsUnmatched() = %t, want %t", data, !want, want)
		}
	}

	for _, tt := range []struct{ data, want string }{
		{"proxy_port: 1\nproxy_port: 2\n", `line 2: mapping key "proxy_port" already defined at line 1`},
		{"server:\n  port: 1\n  port: 2\n", `line 3: mapping key "port" already defined at line 2`},
		{"proxy_port: 11436\n---\nserver:\n  port: 11434\n", "line 2: a second YAML document starts here"},
		{"proxy_port: 11436\n...\nserver: {}\n", "line 3: a second YAML document starts here"}, // content after the end marker (a syntax error before rc.7)
		{"server:\n\thost: x\n", "L2.C1"}, // tab indentation: syntax errors give L<line>.C<column>
		{"proxy_port: x\nlogging:\n  debug: maybe\n", "line 1: cannot construct !!str `x` into int; line 3:"},
	} {
		if _, err := parseConfig([]byte(tt.data)); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%q: err = %v, want it to contain %q", tt.data, err, tt.want)
		}
	}
}

func TestParseFlags(t *testing.T) {
	tests := []struct {
		args       []string
		wantConfig string
		wantCSV    string
		wantErr    string // substring of the printed output; "" means success
	}{
		{nil, "config.yaml", "", ""},
		{[]string{"--config", "/etc/metrics_proxy.yaml"}, "/etc/metrics_proxy.yaml", "", ""},
		{[]string{"--config=conf/ollama.yaml", "--csv", "stats.csv"}, "conf/ollama.yaml", "stats.csv", ""},
		{[]string{"-config", "x.yaml"}, "x.yaml", "", ""},
		{[]string{"--config"}, "", "", "flag needs an argument"},
		{[]string{"--config="}, "", "", "must not be empty"},
		{[]string{"ollama.yaml"}, "", "", `unexpected argument "ollama.yaml"`},
		{[]string{"--conf", "x.yaml"}, "", "", "flag provided but not defined"},
	}
	for _, tt := range tests {
		var output bytes.Buffer
		o, err := parseFlags(tt.args, &output)
		if tt.wantErr == "" {
			if err != nil || o.configPath != tt.wantConfig || o.csvPath != tt.wantCSV {
				t.Errorf("%q: got %+v, %v; want config %q, csv %q", tt.args, o, err, tt.wantConfig, tt.wantCSV)
			}
			continue
		}
		if err == nil || !strings.Contains(output.String(), tt.wantErr) {
			t.Errorf("%q: err %v, output %q; want an error mentioning %q", tt.args, err, output.String(), tt.wantErr)
		}
	}

	if o, err := parseFlags([]string{"--version"}, io.Discard); err != nil || !o.version {
		t.Errorf("--version: got %+v, %v; want version set", o, err)
	}

	var output bytes.Buffer
	if _, err := parseFlags([]string{"--help"}, &output); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("--help: err = %v, want flag.ErrHelp", err)
	}
	if help := output.String(); !strings.Contains(help, "--config file") || !strings.Contains(help, `(default "config.yaml")`) || !strings.Contains(help, "--csv file") || !strings.Contains(help, "--version") {
		t.Errorf("help output missing flags or default:\n%s", help)
	}
}

func TestLoadConfigFromPath(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "ollama.yaml")
	bad := filepath.Join(dir, "bad.yaml")
	os.WriteFile(good, []byte("server:\n  host: \"192.0.2.10\"\n  port: 11434\napi_endpoints: [\"/api/*\"]\n"), 0o644)
	os.WriteFile(bad, []byte("proxy_port: [not, a, port]\n"), 0o644)
	t.Cleanup(func() { cfg = Config{} })

	if err := loadConfig(good); err != nil {
		t.Fatal(err)
	}
	if cfg.Server.Host != "192.0.2.10" || cfg.Server.Port != 11434 || cfg.ProxyPort != 11436 {
		t.Errorf("cfg = %+v, want upstream 192.0.2.10:11434 and default port", cfg)
	}

	for _, path := range []string{filepath.Join(dir, "missing.yaml"), bad, dir} {
		if err := loadConfig(path); err == nil || !strings.Contains(err.Error(), path) {
			t.Errorf("loadConfig(%q) = %v, want an error naming the file", path, err)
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

const lmStudioV1Stream = "event: chat.start\r\ndata: {\"type\":\"chat.start\",\"model_instance_id\":\"openai/gpt-oss-20b\"}\r\n\r\n" +
	"event: message.delta\r\ndata: {\"type\":\"message.delta\",\"content\":\"Hi\"}\r\n\r\n" +
	"event: chat.end\r\ndata: {\"type\":\"chat.end\",\"result\":{\"model_instance_id\":\"openai/gpt-oss-20b\"," +
	"\"output\":[],\"stats\":{\"input_tokens\":329,\"total_output_tokens\":268,\"reasoning_output_tokens\":5," +
	"\"tokens_per_second\":43.73,\"time_to_first_token_seconds\":0.781},\"response_id\":\"resp_02\"}}\r\n\r\n"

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

func TestSSECaptureSplitWrites(t *testing.T) {
	whole := &sseCapture{}
	whole.Write([]byte(lmStudioV1Stream))
	want := whole.finish()

	split := &sseCapture{}
	for i := range len(lmStudioV1Stream) {
		split.Write([]byte{lmStudioV1Stream[i]})
	}
	if got := split.finish(); got != want {
		t.Errorf("byte-by-byte = %+v, whole = %+v", got, want)
	}
	if want.TokensPerSecond != 43.73 || want.TimeToFirstToken != 781*time.Millisecond {
		t.Errorf("parsed %+v", want)
	}
}

func TestSSECaptureMultiLineDataAndUnterminatedEvent(t *testing.T) {
	c := &sseCapture{}
	// A JSON payload split over two data lines, then a final event without the
	// trailing blank line (stream cut off).
	c.Write([]byte("data: {\"model\":\"a\",\ndata: \"usage\":{\"total_tokens\":3}}\n\n: comment\n"))
	c.Write([]byte("data: {\"model\":\"b\"}"))
	got := c.finish()
	if got.ModelName != "b" || got.TotalTokens != 3 {
		t.Errorf("got %+v, want model b with 3 tokens", got)
	}
}

// readFixture returns a response captured from a real server in testdata/.
func readFixture(t testing.TB, name string) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// Fixtures in testdata/ are real responses captured from LM Studio and Ollama.
func TestCaptureFixtures(t *testing.T) {
	const (
		lmModel = "qwen/qwen2.5-coder-14b"
		olModel = "qwen3:4b-instruct-2507-q8_0"
	)
	tests := []fixtureCase{
		{"lm_v1_chat.json", "application/json; charset=utf-8", lmModel, 41, 10, 80.17174569522265, 110923 * time.Microsecond},
		{"lm_v1_chat_stream.sse", "text/event-stream", lmModel, 41, 10, 84.25309630128908, 34515 * time.Microsecond},
		// LM Studio's OpenAI-compatible stats carry only speculative-decoding
		// counters (draft model), no rate.
		{"lm_oai.json", "application/json; charset=utf-8", lmModel, 41, 29, 0, 0},
		{"lm_oai_stream.sse", "text/event-stream", lmModel, 41, 17, 0, 0},
		{"lm_oai_stream_nousage.sse", "text/event-stream", lmModel, 0, 0, 0, 0},
		{"ol_chat.json", "application/json; charset=utf-8", olModel, 20, 10, 10 / 0.355075, 0},
		{"ol_chat_stream.ndjson", "application/x-ndjson", olModel, 20, 10, 10 / 0.341097, 0},
		{"ol_generate.json", "application/json; charset=utf-8", olModel, 20, 10, 10 / 0.340531, 0},
		{"ol_generate_stream.ndjson", "application/x-ndjson", olModel, 20, 10, 10 / 0.340514, 0},
		{"ol_oai.json", "application/json", olModel, 20, 10, 0, 0},
		{"ol_oai_stream.sse", "text/event-stream", olModel, 20, 10, 29.325513196480937, 0},
		{"ol_oai_stream_nousage.sse", "text/event-stream", olModel, 0, 0, 0, 0},
	}
	for _, tt := range tests {
		checkFixture(t, tt)
	}
}

// fixtureCase is a captured response in testdata/ and the metrics it holds.
type fixtureCase struct {
	file        string
	contentType string
	model       string
	in, out     int // prompt and completion tokens; 0 when not reported
	tps         float64
	ttft        time.Duration
}

// checkFixture parses a capture whole and byte by byte, to exercise chunk
// boundaries, and compares the result with the expected metrics.
func checkFixture(t *testing.T, tt fixtureCase) {
	t.Helper()
	body := readFixture(t, tt.file)
	for _, chunkSize := range []int{len(body), 1} {
		got, d := parseInChunks(t, tt.contentType, body, chunkSize)
		// Duration 0: totals are filled in but no throughput is estimated.
		got.completeDerived(0)
		want := MetricsData{
			ModelName: tt.model, PromptTokens: tt.in, CompletionTokens: tt.out, TotalTokens: tt.in + tt.out,
			TokensPerSecond: got.TokensPerSecond, TimeToFirstToken: tt.ttft,
		}
		if got != want || !approxEqual(got.TokensPerSecond, tt.tps) {
			t.Errorf("%s (chunk %d): got %+v, want model=%q tokens=%d+%d tps=%v ttft=%v",
				tt.file, chunkSize, got, tt.model, tt.in, tt.out, tt.tps, tt.ttft)
		}
		if d.invalid != 0 || d.oversized != 0 {
			t.Errorf("%s (chunk %d): diag %+v, want every document parsed", tt.file, chunkSize, d)
		}
	}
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

func TestCaptureEdgeCases(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
		body        string
		want        MetricsData
	}{
		{"non-JSON body", "application/json", "Not Found", MetricsData{}},
		{"truncated JSON", "application/json", `{"model":"m","usage":{"total_to`, MetricsData{}},
		{"field type mismatch keeps other fields", "application/json",
			`{"model":{"unexpected":"object"},"usage":{"total_tokens":7}}`,
			MetricsData{TotalTokens: 7}},
		{"Ollama generate response text is not a wrapped payload", "application/json",
			`{"model":"m","response":"hi","prompt_eval_count":1,"eval_count":2}`,
			MetricsData{ModelName: "m", PromptTokens: 1, CompletionTokens: 2}},
		{"oversized body is not parsed", "application/json",
			`{"model":"m","pad":"` + strings.Repeat("x", maxCaptureBytes) + `"}`,
			MetricsData{}},
		{"CRLF SSE without trailing newline", "text/event-stream",
			"event: chat.end\r\ndata: {\"result\":{\"model_instance_id\":\"m\",\"stats\":{\"tokens_per_second\":3.5}}}",
			MetricsData{ModelName: "m", TokensPerSecond: 3.5}},
		{"oversized SSE line is skipped", "text/event-stream",
			"data: {\"pad\":\"" + strings.Repeat("x", maxCaptureBytes) + "\"}\n\n" +
				"data: {\"model\":\"m\",\"usage\":{\"total_tokens\":4}}\n\n",
			MetricsData{ModelName: "m", TotalTokens: 4}},
		{"NDJSON with CRLF, blank and unterminated lines", "application/x-ndjson",
			"{\"model\":\"a\"}\r\n\r\n{\"model\":\"b\",\"eval_count\":4,\"eval_duration\":2000000000}",
			MetricsData{ModelName: "b", CompletionTokens: 4, TokensPerSecond: 2}},
		{"oversized NDJSON line is skipped", "application/x-ndjson",
			"{\"pad\":\"" + strings.Repeat("x", maxCaptureBytes) + "\"}\n{\"model\":\"m\"}\n",
			MetricsData{ModelName: "m"}},
	}
	for _, tt := range tests {
		c := newCapture(tt.contentType)
		c.Write([]byte(tt.body))
		if got := c.finish(); got != tt.want {
			t.Errorf("%s: got %+v, want %+v", tt.name, got, tt.want)
		}
	}
}

// Bodies arriving in chunks cross the size limit partway through. The rest of
// an oversized JSON body or SSE event is dropped, including SSE data lines
// that follow the oversized part (they would be parsed as a fragment), and
// later events still count.
func TestCaptureOversizedInChunks(t *testing.T) {
	half := strings.Repeat("x", maxCaptureBytes/2+1)
	fragment := "data: {\"model\":\"fragment\"}\n"
	next := "data: {\"model\":\"m\",\"usage\":{\"total_tokens\":4}}\n\n"
	for _, tt := range []struct {
		name, contentType, body string
		want                    MetricsData
		documents               int
	}{
		{"JSON body", "application/json", `{"model":"m","pad":"` + half + half + half + `"}`, MetricsData{}, 0}, // writes continue after the overflow
		{"SSE data lines of one event", "text/event-stream",
			"data: " + half + "\ndata: " + half + "\n" + fragment + "\n" + next, MetricsData{ModelName: "m", TotalTokens: 4}, 1},
		{"SSE oversized line within an event", "text/event-stream",
			"event: x\ndata: " + half + half + "\n" + fragment + "\n" + next, MetricsData{ModelName: "m", TotalTokens: 4}, 1},
		// The splitter drops the oversized line without emitting it, and
		// nothing follows to emit: the fragment before it must still be dropped.
		{"SSE oversized line at the end", "text/event-stream",
			next + fragment + "data: " + half + half + "\n", MetricsData{ModelName: "m", TotalTokens: 4}, 1},
		{"SSE oversized unterminated line at the end", "text/event-stream",
			next + fragment + "data: " + half + half, MetricsData{ModelName: "m", TotalTokens: 4}, 1},
		// Both limits exceeded by one event: it counts once.
		{"SSE event with too much data and an oversized line", "text/event-stream",
			"data: " + half + "\ndata: " + half + "\ndata: " + half + half + "\n\n" + next, MetricsData{ModelName: "m", TotalTokens: 4}, 1},
	} {
		got, d := parseInChunks(t, tt.contentType, []byte(tt.body), 1<<20)
		if got != tt.want || d.oversized != 1 || d.documents != tt.documents || d.invalid != 0 {
			t.Errorf("%s: got %+v, diag %+v; want %+v, 1 oversized, %d document(s)", tt.name, got, d, tt.want, tt.documents)
		}
	}
}

// An SSE event's data lines are joined with "\n", which counts towards
// maxCaptureBytes: an event of exactly the limit is parsed, one byte more is
// skipped, and the next event still counts.
func TestSSEEventSizeLimit(t *testing.T) {
	const head, tail = `{"model":"big",`, `"pad":1}`
	next := "data: {\"model\":\"after\"}\n\n"
	for _, tt := range []struct {
		extra, documents, oversized int
	}{{0, 2, 0}, {1, 1, 1}} {
		pad := strings.Repeat(" ", maxCaptureBytes-len(head)-1-len(tail)+tt.extra)
		body := "data: " + head + pad + "\ndata: " + tail + "\n\n" + next
		got, d := parseInChunks(t, "text/event-stream", []byte(body), 1<<20)
		if got.ModelName != "after" || d.documents != tt.documents || d.oversized != tt.oversized || d.invalid != 0 {
			t.Errorf("event of limit+%d bytes: model %q, diag %+v; want %d document(s), %d oversized",
				tt.extra, got.ModelName, d, tt.documents, tt.oversized)
		}
	}
}

// A line may hold maxCaptureBytes bytes plus the "\r" of a CRLF ending.
func TestLineSizeLimitCRLF(t *testing.T) {
	const head = `{"model":"m"`
	for _, tt := range []struct {
		name, ending                string
		extra, documents, oversized int
	}{
		{"CRLF line at the limit", "\r\n", 0, 1, 0},
		{"CRLF line over the limit", "\r\n", 1, 0, 1},
		{"LF line at the limit", "\n", 0, 1, 0},
		{"LF line over the limit", "\n", 1, 0, 1},
		{"unterminated line over the limit", "", 1, 0, 1},
	} {
		line := head + strings.Repeat(" ", maxCaptureBytes-len(head)-1+tt.extra) + "}"
		_, d := parseInChunks(t, "application/x-ndjson", []byte(line+tt.ending), 1<<20)
		if d.documents != tt.documents || d.oversized != tt.oversized || d.invalid != 0 {
			t.Errorf("%s: diag %+v, want %d document(s), %d oversized", tt.name, d, tt.documents, tt.oversized)
		}
	}

	// The rest of an oversized line, arriving in later writes, is skipped
	// too, and the next line counts.
	body := strings.Repeat("x", 2*maxCaptureBytes) + "\n" + `{"model":"next"}` + "\n"
	got, d := parseInChunks(t, "application/x-ndjson", []byte(body), 1<<20)
	if got.ModelName != "next" || d.documents != 1 || d.oversized != 1 || d.invalid != 0 {
		t.Errorf("line of twice the limit: model %q, diag %+v; want the next line only, 1 oversized", got.ModelName, d)
	}
}

// After a large line or event, the captures don't keep its buffer for the
// rest of the stream.
func TestCaptureBuffersReleased(t *testing.T) {
	if b := reuse(make([]byte, 10, reuseLimit)); b == nil || len(b) != 0 {
		t.Errorf("reuse of a buffer within reuseLimit = %v, want it emptied", b)
	}
	if b := reuse(make([]byte, 10, reuseLimit+1)); b != nil {
		t.Errorf("reuse of a larger buffer kept %d bytes", cap(b))
	}
	big := strings.Repeat(" ", reuseLimit)
	c := &sseCapture{}
	io.WriteString(c, "data: {\"model\":\"m\""+big+"}\n\n")
	if cap(c.data) != 0 || cap(c.lines.line) != 0 {
		t.Errorf("after a large event: data cap %d, line cap %d; want both released", cap(c.data), cap(c.lines.line))
	}
	io.WriteString(c, "data: "+strings.Repeat("x", maxCaptureBytes+2)+"\n")
	if cap(c.data) != 0 || cap(c.lines.line) != 0 {
		t.Errorf("after an oversized line: data cap %d, line cap %d; want both released", cap(c.data), cap(c.lines.line))
	}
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

func TestCaptureWrapperDepthLimit(t *testing.T) {
	for _, contentType := range []string{"application/json", "text/event-stream", "application/x-ndjson"} {
		t.Run(contentType, func(t *testing.T) { checkWrapperDepthLimit(t, contentType) })
	}
}

func checkWrapperDepthLimit(t *testing.T, contentType string) {
	t.Helper()
	leaf := `{"model":"inner","pad":"` + strings.Repeat("x", 16<<10) + `"}`
	for _, depth := range []int{8, 9, 64} {
		payload := wrappedMetrics(leaf, depth)
		// The root's own fields remain useful when deeper inspection stops.
		payload = `{"model":"outer",` + payload[1:]
		got, diag := parseInChunks(t, contentType, metricsBody(contentType, payload), 1024)
		want := "inner"
		if depth > 8 {
			want = "outer"
		}
		if got.ModelName != want || diag.documents != 1 || diag.invalid != 0 {
			t.Errorf("depth %d: got %+v, diag %+v; want model %q and one valid document", depth, got, diag, want)
		}
	}
}

func TestCaptureWrapperBudgetSharedBySiblings(t *testing.T) {
	// Root ~12 MiB + three ~6 MiB result decodes leaves too little of the
	// 32 MiB work budget for the response sibling. Neither branch hits depth 8.
	pad := strings.Repeat("x", 6<<20)
	first := wrappedMetrics(`{"model":"first","pad":"`+pad+`"}`, 2)
	payload := `{"model":"outer","result":` + first + `,"response":{"model":"second","pad":"` + pad + `"}}`
	for _, contentType := range []string{"application/json", "text/event-stream", "application/x-ndjson"} {
		got, diag := parseInChunks(t, contentType, metricsBody(contentType, payload), 32<<10)
		if got.ModelName != "first" || diag.documents != 1 || diag.oversized != 0 {
			t.Errorf("%s: got %+v, diag %+v; want first and no capture overflow", contentType, got, diag)
		}
	}
}

func TestWrapperParseBudgetBoundary(t *testing.T) {
	raw := []byte(`{"model":"outer","result":{"model":"first"},"response":{"model":"second"}}`)
	for _, extra := range []int{-1, 0, len(`{"model":"first"}`), len(`{"model":"first"}`) + len(`{"model":"second"}`)} {
		remaining := len(raw) + extra
		var got MetricsData
		ok := got.mergeJSONBounded(raw, 0, &remaining)
		want := map[int]string{-1: "", 0: "outer", len(`{"model":"first"}`): "first"}[extra]
		if extra == len(`{"model":"first"}`)+len(`{"model":"second"}`) {
			want = "second"
		}
		if ok != (extra >= 0) || got.ModelName != want || remaining < 0 {
			t.Errorf("extra %d: model %q, valid %t, remaining %d; want %q", extra, got.ModelName, ok, remaining, want)
		}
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

func approxEqual(a, b float64) bool {
	return math.Abs(a-b) < 1e-6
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

// holdListener opens a listener on a free port and makes listen (and so run)
// return it, so no other process can take the port before run uses it.
func holdListener(t *testing.T) (ln net.Listener, port int) {
	t.Helper()
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	orig := listen
	listen = func() (net.Listener, error) { return ln, nil }
	t.Cleanup(func() {
		listen = orig
		ln.Close()
	})
	return ln, ln.Addr().(*net.TCPAddr).Port
}

// writeRunConfig writes a config file for run() that listens on proxyPort
// and forwards to upstream, and returns its path.
func writeRunConfig(t *testing.T, proxyPort int, upstream *url.URL) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := fmt.Sprintf("proxy_port: %d\nserver:\n  host: %s\n  port: %s\n", proxyPort, upstream.Hostname(), upstream.Port())
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// runOnce calls run with args and returns its exit status and output.
func runOnce(t *testing.T, ctx context.Context, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	startProxy(t, startUpstream(t, http.NotFoundHandler())) // resets the global state
	var o, e syncBuffer
	code = run(ctx, args, &o, &e)
	return code, o.String(), e.String()
}

func TestRunExitStatus(t *testing.T) {
	upstream := startUpstream(t, http.NotFoundHandler())
	busy, err := net.Listen("tcp", ":0") // same wildcard address listen uses
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	busyConfig := writeRunConfig(t, busy.Addr().(*net.TCPAddr).Port, upstream)

	for _, tt := range []struct {
		name       string
		args       []string
		wantCode   int
		wantStdout string
		wantStderr string
	}{
		{"help", []string{"--help"}, 0, "", "Usage:"},
		{"bad flag", []string{"--bogus"}, 2, "", "flag provided but not defined"},
		{"version", []string{"--version"}, 0, "metrics_proxy ", ""},
		{"missing config", []string{"--config", filepath.Join(t.TempDir(), "none.yaml")}, 1, "=== LLM Metrics Proxy ===", "Error loading config: "},
		{"port in use", []string{"--config", busyConfig}, 1, "Loaded config from ", "Error starting proxy: "},
	} {
		t.Run(tt.name, func(t *testing.T) {
			code, stdout, stderr := runOnce(t, t.Context(), tt.args...)
			if code != tt.wantCode || !strings.Contains(stdout, tt.wantStdout) || !strings.Contains(stderr, tt.wantStderr) {
				t.Errorf("run(%q) = %d\nstdout: %q\nstderr: %q\nwant %d, stdout with %q, stderr with %q",
					tt.args, code, stdout, stderr, tt.wantCode, tt.wantStdout, tt.wantStderr)
			}
			if tt.wantStderr == "" && stderr != "" {
				t.Errorf("unexpected stderr: %q", stderr)
			}
		})
	}
}

// A failure after the port is bound still closes the listener: run returns
// instead of calling os.Exit, so its deferred cleanup runs.
func TestRunClosesListenerOnCSVError(t *testing.T) {
	ln, port := holdListener(t)
	config := writeRunConfig(t, port, startUpstream(t, http.NotFoundHandler()))
	code, _, stderr := runOnce(t, t.Context(), "--config", config, "--csv", t.TempDir()) // a directory
	if code != 1 || !strings.Contains(stderr, "Error opening CSV file: ") {
		t.Fatalf("run() = %d, stderr %q; want 1 and a CSV error", code, stderr)
	}
	if _, err := ln.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Accept() after run returned: %v, want the listener closed", err)
	}
}

func TestRunServesUntilCanceled(t *testing.T) {
	target, hits := startCountingUpstream(t)
	_, port := holdListener(t)
	config := writeRunConfig(t, port, target)
	csvPath := filepath.Join(t.TempDir(), "stats.csv")
	startProxy(t, target) // resets the global state

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var stdout, stderr syncBuffer
	codec := make(chan int, 1)
	go func() { codec <- run(ctx, []string{"--config", config, "--csv", csvPath}, &stdout, &stderr) }()
	waitFor(t, "run to start serving", func() bool {
		select {
		case code := <-codec:
			t.Fatalf("run() = %d before serving; stderr: %q", code, stderr.String())
		default:
		}
		return strings.Contains(stdout.String(), "Press Ctrl+C to stop")
	})
	probes := hits.Load() // detectBackend's

	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/v1/models", port))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || hits.Load() != probes+1 {
		t.Errorf("status %d, %d upstream hits after %d probes; want the request forwarded", resp.StatusCode, hits.Load(), probes)
	}

	cancel()
	select {
	case code := <-codec:
		if code != 0 {
			t.Errorf("run() = %d, want 0", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run() did not return after its context ended")
	}
	if got := stdout.String(); !strings.Contains(got, "Proxy stopped") {
		t.Errorf("stdout missing shutdown:\n%s", got)
	}
	if got := stderr.String(); got != "" {
		t.Errorf("unexpected stderr: %q", got)
	}
	if data, err := os.ReadFile(csvPath); err != nil || !strings.HasPrefix(string(data), "timestamp,") {
		t.Errorf("CSV file = %q, %v; want a header", data, err)
	}
}

func TestFormatVersion(t *testing.T) {
	info := &debug.BuildInfo{
		GoVersion: "go1.26.1",
		Main:      debug.Module{Version: "v1.2.3"},
		Settings: []debug.BuildSetting{
			{Key: "vcs.revision", Value: "0123456789abcdef0123"},
			{Key: "vcs.modified", Value: "true"},
		},
	}
	for _, tt := range []struct {
		info *debug.BuildInfo
		ok   bool
		want string
	}{
		{info, true, "metrics_proxy v1.2.3 (commit 0123456789ab, modified, go1.26.1)"},
		{&debug.BuildInfo{GoVersion: "go1.26.1"}, true, "metrics_proxy (devel) (go1.26.1)"},
		{&debug.BuildInfo{GoVersion: "go1.26.1", Settings: []debug.BuildSetting{{Key: "vcs.modified", Value: "false"}}}, true, "metrics_proxy (devel) (go1.26.1)"},
		{nil, false, "metrics_proxy (no build information)"},
	} {
		if got := formatVersion(tt.info, tt.ok); got != tt.want {
			t.Errorf("formatVersion() = %q, want %q", got, tt.want)
		}
	}
	if got := versionString(); !strings.HasPrefix(got, "metrics_proxy ") {
		t.Errorf("versionString() = %q", got)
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

// Errors that net/http logs itself go to out as escaped [ERROR] lines, not
// to stderr.
func TestErrorLogEscapesToOut(t *testing.T) {
	_, logs := startProxy(t, startUpstream(t, http.NotFoundHandler()))
	errorLog.Printf("http: bad request from %s", "a\x1b[31mb\n[Proxy] fake")
	if got, want := logs.String(), "[ERROR] http: bad request from a\\x1b[31mb\\n[Proxy] fake\n"; got != want {
		t.Errorf("logged %q, want %q", got, want)
	}
}

func TestUpstreamURL(t *testing.T) {
	for host, want := range map[string]string{
		"localhost": "http://localhost:1234", "192.0.2.1": "http://192.0.2.1:1234", "::1": "http://[::1]:1234",
	} {
		cfg.Server = ServerConfig{Host: host, Port: 1234}
		if got := upstreamURL().String(); got != want {
			t.Errorf("upstreamURL() for host %q = %q, want %q", host, got, want)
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
	for _, tc := range []struct {
		name                       string
		forwardManagement, forward bool
	}{
		{"default", false, true},
		{"forward_management", true, true},
		{"forward_unmatched false", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkDotDotRefused(t, tc.forwardManagement, tc.forward)
		})
	}
}

func checkDotDotRefused(t *testing.T, forwardManagement, forwardUnmatched bool) {
	target, hits := startCountingUpstream(t)
	srv, logs := startProxy(t, target)
	cfg.APIEndpoints = []string{"/api/*", "/v1/*"}
	cfg.ForwardManagement = forwardManagement
	cfg.ForwardUnmatched = &forwardUnmatched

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
	for _, tc := range []struct {
		name                       string
		forwardManagement, forward bool
	}{
		{"default", false, true},
		{"forward_management", true, true},
		{"forward_unmatched false", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkNonPathTargetRefused(t, tc.forwardManagement, tc.forward)
		})
	}
}

func checkNonPathTargetRefused(t *testing.T, forwardManagement, forwardUnmatched bool) {
	target, hits := startCountingUpstream(t)
	srv, logs := startProxy(t, target)
	cfg.APIEndpoints = []string{"/api/*", "/v1/*"}
	cfg.ForwardManagement = forwardManagement
	cfg.ForwardUnmatched = &forwardUnmatched
	addr := srv.Listener.Addr().String()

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
	if want := "[Proxy] Rejected DELETE a:x:/api/delete: request target is not a path\n"; !strings.Contains(logs.String(), want) {
		t.Errorf("logs missing %q:\n%s", want, logs)
	}

	// The rejection line is printed without debug, so it leaves out user
	// info and query strings, which may carry passwords or keys.
	for _, u := range []*url.URL{
		{Scheme: "http", User: url.UserPassword("user", "secret-password"), Host: "localhost", RawQuery: "api_key=secret-key"},
		{Scheme: "a", Opaque: "x:/api/delete", RawQuery: "api_key=secret-key"},
	} {
		if status := rawRequest(t, addr, "GET", u.String()); status != http.StatusBadRequest {
			t.Errorf("GET %s: status = %d, want 400", redactedTarget(u), status)
		}
	}
	for _, want := range []string{"Rejected GET http://localhost: request", "Rejected GET a:x:/api/delete: request"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs missing %q:\n%s", want, logs)
		}
	}
	if got := logs.String(); strings.Contains(got, "secret") || strings.Contains(got, "user") {
		t.Errorf("rejection lines contain user info or a query string:\n%s", got)
	}

	// An absolute-form target with a path is checked and forwarded as usual.
	if status := rawRequest(t, addr, "GET", "http://localhost/v1/models"); status != http.StatusOK {
		t.Errorf("GET http://localhost/v1/models: status = %d, want the upstream's 200", status)
	}
}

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
	if want := "[Proxy] Protocol upgrade not forwarded: GET /llm (forward_management: false)"; !strings.Contains(logs.String(), want) {
		t.Errorf("logs missing %q:\n%s", want, logs)
	}

	// An h2c offer (Java's HttpClient sends one with ordinary requests) is
	// dropped and the request forwarded as plain HTTP/1.1.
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

func TestNonInferenceResponseNotCounted(t *testing.T) {
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"object":"list","data":[{"id":"qwen2.5-7b-instruct","object":"model"}]}`)
	}))
	srv, logs := startProxy(t, target)

	resp, err := http.Get(srv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	readAll(t, resp.Body)
	resp.Body.Close()

	waitFor(t, "request log line", func() bool {
		return strings.Contains(logs.String(), "[Proxy] GET /v1/models 200")
	})
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	if metrics.QueryCount != 0 {
		t.Errorf("QueryCount = %d, want 0", metrics.QueryCount)
	}
}

func readCSV(t *testing.T, path string) [][]string {
	t.Helper()
	rows, err := tryReadCSV(path)
	if err != nil {
		t.Fatal(err)
	}
	return rows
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

func TestCSVLogAppendsWithSingleHeader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stats.csv")
	info := &requestInfo{method: "POST", path: "/api/v1/chat"}
	now := time.Date(2026, 10, 17, 14, 2, 31, 500e6, time.UTC)
	full := MetricsData{
		ModelName: "qwen, \"8b\"", PromptTokens: 42, CompletionTokens: 311, TotalTokens: 353,
		TokensPerSecond: 48.123, TimeToFirstToken: 210 * time.Millisecond, Duration: 6680 * time.Millisecond,
	}
	sparse := MetricsData{ModelName: "m", Duration: time.Second}

	// Two runs of the proxy appending to the same file.
	for _, rows := range [][]MetricsData{{full}, {sparse}} {
		rec, err := openCSVLog(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range rows {
			if err := rec.record(now, info, 200, d, d.TotalTokens > 0); err != nil {
				t.Fatal(err)
			}
		}
		if err := rec.Close(); err != nil {
			t.Fatal(err)
		}
		if err := rec.record(now, info, 200, sparse, true); err != nil {
			t.Errorf("record after Close = %v, want it silently dropped", err)
		}
	}

	want := [][]string{
		csvHeader,
		{"2026-10-17T14:02:31.500Z", "POST", "/api/v1/chat", "200", "qwen, \"8b\"", "42", "311", "353", "48.12", "false", "0.210", "6.680", "true", "false"},
		{"2026-10-17T14:02:31.500Z", "POST", "/api/v1/chat", "200", "m", "", "", "", "", "false", "", "1.000", "false", "false"},
	}
	if got := readCSV(t, path); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("CSV rows:\n got %q\nwant %q", got, want)
	}
}

func TestCSVNeutralizesUntrustedText(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stats.csv")
	rec, err := openCSVLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Close()
	values := []struct{ raw, want string }{
		{"=1+1", "'=1+1"}, {"+1+1", "'+1+1"}, {"-1+1", "'-1+1"}, {"@SUM(A1)", "'@SUM(A1)"},
		{" \t=1+1", "' \t=1+1"}, {"\r+1", "'\r+1"}, {"\n+1", "'\n+1"}, {"\ttext", "'\ttext"},
		{"\u00a0\ufeff=1", "'\u00a0\ufeff=1"}, {"＝1+1", "'＝1+1"}, {"＋1", "'＋1"}, {"－1", "'－1"}, {"＠SUM(A1)", "'＠SUM(A1)"},
		{"\xff=1", "'\xff=1"}, {" \x00@SUM(A1)", "' \x00@SUM(A1)"},
		{"", ""}, {"plain", "plain"}, {"qwen, \"8b\"", "qwen, \"8b\""}, {"/v1/=model", "/v1/=model"}, {"'literal", "'literal"},
		{"  qwen-ä-日本-👩‍💻", "  qwen-ä-日本-👩‍💻"},
		// Excel with ";" as list separator starts a new cell after each ";".
		{"/v1/x;=1+1", "/v1/x;'=1+1"}, {"=a;-b;c", "'=a;'-b;c"}, {"m; @SUM(A1)", "m;' @SUM(A1)"},
		{`m;"=1+1`, `m;'"=1+1`}, {"m;\x01x", "m;'\x01x"}, {"m;＝1", "m;'＝1"}, {";=1", ";'=1"},
		{"a;b;", "a;b;"}, {"m;'=1", "m;'=1"}, {`"=1`, `'"=1`},
	}
	for _, tt := range values {
		info := &requestInfo{method: tt.raw, path: tt.raw}
		if err := rec.record(time.Now(), info, 200, MetricsData{ModelName: tt.raw}, true); err != nil {
			t.Fatal(err)
		}
	}
	rows := readCSV(t, path)
	for i, tt := range values {
		for _, column := range []int{1, 2, 4} {
			if got := rows[i+1][column]; got != tt.want {
				t.Errorf("input %q, column %d: got %q, want %q", tt.raw, column, got, tt.want)
			}
		}
	}
}

func TestProxyCSVNeutralizesModelAliases(t *testing.T) {
	for _, field := range []string{"model", "model_instance_id"} {
		t.Run(field, func(t *testing.T) { checkProxyCSVFormula(t, field) })
	}
}

func checkProxyCSVFormula(t *testing.T, field string) {
	t.Helper()
	model := " \t=1+1"
	body, err := json.Marshal(map[string]string{field: model})
	if err != nil {
		t.Fatal(err)
	}
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	}))
	srv, _ := startProxy(t, target)
	path := filepath.Join(t.TempDir(), "stats.csv")
	rec, err := openCSVLog(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rec.Close() })
	csvLog = rec
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if readAll(t, resp.Body) != string(body) {
		t.Fatal("CSV escaping changed the forwarded response")
	}
	// QueryCount can advance before the CSV row is flushed.
	rows := waitForCSVRows(t, path, 2)
	if len(rows) != 2 {
		t.Fatalf("want header + 1 row, got %q", rows)
	}
	if got := rows[1][4]; got != "'"+model {
		t.Errorf("model cell = %q, want %q", got, "'"+model)
	}
}

func TestProxyWritesQueriesToCSV(t *testing.T) {
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/models" {
			io.WriteString(w, `{"object":"list","data":[]}`)
			return
		}
		io.WriteString(w, chatCompletionJSON)
	}))
	srv, _ := startProxy(t, target)
	path := filepath.Join(t.TempDir(), "stats.csv")
	rec, err := openCSVLog(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rec.Close() })
	csvLog = rec

	for _, p := range []string{"/v1/models", "/v1/chat/completions"} {
		resp, err := http.Post(srv.URL+p, "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		readAll(t, resp.Body)
		resp.Body.Close()
	}
	// QueryCount can advance before the CSV row is flushed.
	rows := waitForCSVRows(t, path, 2)
	if len(rows) != 2 {
		t.Fatalf("want header + 1 query row (models request not written), got %q", rows)
	}
	// Non-streamed OpenAI response without a reported rate: TPS is estimated.
	row := rows[1]
	if row[2] != "/v1/chat/completions" || row[4] != "qwen2.5-7b-instruct" || row[7] != "30" || row[9] != "true" || row[12] != "true" {
		t.Errorf("unexpected row %q", row)
	}
}

// csvText runs on three cells of every recorded query; text without ";"
// that needs no protection must not be copied.
func TestCSVTextCleanTextNotCopied(t *testing.T) {
	if allocs := testing.AllocsPerRun(100, func() { _ = csvText("/v1/chat/completions") }); allocs != 0 {
		t.Errorf("csvText allocated %v times for text with nothing to protect", allocs)
	}
}

// fakeCSVFile is a csvFile whose next writes fail, like a file Excel has
// locked or a full disk, and then work again. A failing write stores partial
// bytes of the row first; truncations fail while truncFails > 0.
type fakeCSVFile struct {
	bytes.Buffer
	fails, partial, truncFails int
}

func (f *fakeCSVFile) Write(p []byte) (int, error) {
	if f.fails > 0 {
		f.fails--
		n := min(f.partial, len(p))
		f.Buffer.Write(p[:n])
		return n, errors.New("disk full")
	}
	return f.Buffer.Write(p)
}

func (f *fakeCSVFile) Truncate(size int64) error {
	if f.truncFails > 0 {
		f.truncFails--
		return errors.New("file locked")
	}
	f.Buffer.Truncate(int(size))
	return nil
}

func (f *fakeCSVFile) Stat() (os.FileInfo, error) { return fakeFileInfo(f.Len()), nil }
func (f *fakeCSVFile) Close() error               { return nil }

// fakeFileInfo is an os.FileInfo that only knows its size.
type fakeFileInfo int64

func (fi fakeFileInfo) Size() int64     { return int64(fi) }
func (fakeFileInfo) Name() string       { return "stats.csv" }
func (fakeFileInfo) Mode() os.FileMode  { return 0o600 }
func (fakeFileInfo) ModTime() time.Time { return time.Time{} }
func (fakeFileInfo) IsDir() bool        { return false }
func (fakeFileInfo) Sys() any           { return nil }

// recordModels records one query per model name and returns each record's
// error.
func recordModels(rec *csvRecorder, models ...string) []error {
	info := &requestInfo{method: "POST", path: "/v1/chat/completions"}
	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	var errs []error
	for _, m := range models {
		errs = append(errs, rec.record(now, info, 200, MetricsData{ModelName: m}, true))
	}
	return errs
}

// csvModels returns the model column of the rows in f.
func csvModels(t *testing.T, f *fakeCSVFile) []string {
	t.Helper()
	rows, err := csv.NewReader(bytes.NewReader(f.Bytes())).ReadAll()
	if err != nil {
		t.Fatalf("reading %q: %v", f.String(), err)
	}
	var models []string
	for _, row := range rows {
		models = append(models, row[4])
	}
	return models
}

// One failed write must not stop CSV recording: a shared csv.Writer kept the
// first error, so every later row failed too.
func TestCSVRecordsAgainAfterWriteError(t *testing.T) {
	f := &fakeCSVFile{fails: 1}
	errs := recordModels(&csvRecorder{f: f}, "lost", "kept")
	if errs[0] == nil || errs[1] != nil {
		t.Errorf("record errors = %v, want only the first write to fail", errs)
	}
	if got := csvModels(t, f); fmt.Sprint(got) != "[kept]" {
		t.Errorf("models = %q, want only the row written after the error", got)
	}
}

// A write that fails after writing part of a row (here inside the quoted
// model field) must not leave it to swallow the next rows.
func TestCSVDropsPartlyWrittenRow(t *testing.T) {
	f := &fakeCSVFile{}
	rec := &csvRecorder{f: f}
	recordModels(rec, "first")
	f.fails, f.partial = 1, 75 // past the opening quote of "lost, partly written"
	errs := recordModels(rec, "lost, partly written", "kept")
	if errs[0] == nil || errs[1] != nil {
		t.Errorf("record errors = %v, want only the partial write to fail", errs)
	}
	if got := csvModels(t, f); fmt.Sprint(got) != "[first kept]" {
		t.Errorf("models = %q, want the partial row removed", got)
	}
}

// While the partial row can't be cut off, rows are refused, not merged.
func TestCSVRefusesRowsUntilPartialRowDropped(t *testing.T) {
	f := &fakeCSVFile{fails: 1, partial: 10, truncFails: 2}
	errs := recordModels(&csvRecorder{f: f}, "lost", "refused", "kept")
	for i, want := range []string{"disk full", "removing a partly written row: file locked"} {
		if errs[i] == nil || !strings.Contains(errs[i].Error(), want) {
			t.Errorf("record %d error = %v, want %q", i, errs[i], want)
		}
	}
	if errs[2] != nil {
		t.Errorf("record 2 error = %v, want nil once truncation works", errs[2])
	}
	if got := csvModels(t, f); fmt.Sprint(got) != "[kept]" {
		t.Errorf("models = %q, want only the row written after truncation worked", got)
	}
}

// --csv opens the file as csvLog, announces it and returns its closer.
func TestSetupCSVLog(t *testing.T) {
	logs := &syncBuffer{}
	out, csvLog = logs, nil
	t.Cleanup(func() { csvLog = nil })
	path := filepath.Join(t.TempDir(), "stats.csv")
	closeCSV, err := setupCSVLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if csvLog == nil || logs.String() != "Writing statistics to "+path+"\n" {
		t.Errorf("csvLog = %v, output %q", csvLog, logs)
	}
	closeCSV()
	if !csvLog.closed {
		t.Error("closer didn't close the CSV file")
	}
	if _, err := setupCSVLog(t.TempDir()); err == nil {
		t.Error("setupCSVLog(directory): want an error")
	}
}

// New CSV files are readable by their owner only; an existing file keeps
// its mode.
func TestCSVLogFileMode(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no POSIX file modes")
	}
	dir := t.TempDir()
	newPath := filepath.Join(dir, "new.csv")
	rec, err := openCSVLog(newPath)
	if err != nil {
		t.Fatal(err)
	}
	rec.Close()
	if st, err := os.Stat(newPath); err != nil || st.Mode().Perm()&0o077 != 0 {
		t.Errorf("new CSV file: mode %v, err %v; want no group or other access", st.Mode().Perm(), err)
	}

	oldPath := filepath.Join(dir, "old.csv")
	if err := os.WriteFile(oldPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(oldPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if rec, err = openCSVLog(oldPath); err != nil {
		t.Fatal(err)
	}
	rec.Close()
	if st, err := os.Stat(oldPath); err != nil || st.Mode().Perm() != 0o644 {
		t.Errorf("existing CSV file: mode %v, err %v; want 0644 kept", st.Mode().Perm(), err)
	}
}

func TestOpenCSVLogErrors(t *testing.T) {
	if _, err := openCSVLog(t.TempDir()); err == nil {
		t.Error("openCSVLog(directory): want an error")
	}
	if runtime.GOOS != "linux" {
		t.Skip("header write error needs /dev/full")
	}
	// /dev/full opens and is empty, but every write fails, so the header can't be written.
	if _, err := openCSVLog("/dev/full"); err == nil {
		t.Error("openCSVLog(/dev/full): want the header write error")
	}
}

// A failing CSV write (full disk, removed drive) is logged; proxying and the
// in-memory metrics carry on.
func TestCSVWriteErrorLogged(t *testing.T) {
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, chatCompletionJSON)
	}))
	srv, logs := startProxy(t, target)
	rec, err := openCSVLog(filepath.Join(t.TempDir(), "stats.csv"))
	if err != nil {
		t.Fatal(err)
	}
	rec.f.Close() // later writes fail
	t.Cleanup(func() {
		rec.Close()
		if err := rec.Close(); err != nil {
			t.Errorf("second Close() = %v, want nil", err)
		}
	})
	csvLog = rec

	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if body := readAll(t, resp.Body); resp.StatusCode != http.StatusOK || body != chatCompletionJSON {
		t.Errorf("client got %d %q, want the upstream's response", resp.StatusCode, body)
	}
	waitForQueries(t, 1)
	waitFor(t, "CSV error line", func() bool { return strings.Contains(logs.String(), "[ERROR] writing CSV: ") })
}

// Only the media type selects a capture, case-insensitively; parameters are
// ignored without being parsed.
func TestNewCaptureMediaType(t *testing.T) {
	for contentType, want := range map[string]string{
		"application/json":                   "JSON",
		"Application/JSON; charset=utf-8":    "JSON",
		"application/problem+json":           "JSON",
		" text/event-stream ; charset=utf-8": "SSE",
		"TEXT/EVENT-STREAM":                  "SSE",
		"application/x-ndjson;x=1":           "NDJSON",
		"text/plain":                         "",
		"":                                   "",
		"application/jsonx":                  "",
		"application/json garbage":           "",
	} {
		got := ""
		if c := newCapture(contentType); c != nil {
			c.finish() // the JSON capture names itself when it parses
			got = c.diag().name
		}
		if got != want {
			t.Errorf("newCapture(%q) = %q, want %q", contentType, got, want)
		}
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

func TestCaptureDiag(t *testing.T) {
	tests := []struct {
		contentType, body string
		want              captureDiag
	}{
		{"application/json", chatCompletionJSON, captureDiag{name: "JSON", documents: 1}},
		{"application/json", "not json", captureDiag{name: "JSON", invalid: 1}},
		{"application/json", "", captureDiag{name: "JSON"}},
		{"text/event-stream", "data: {\"model\":\"m\"}\n\ndata: oops\n\n: comment\n\ndata: [DONE]\n\n", captureDiag{name: "SSE", documents: 1, invalid: 1}},
		{"application/x-ndjson", "{\"model\":\"m\"}\n\n[1,2]\n{\"done\":true}", captureDiag{name: "NDJSON", documents: 2, invalid: 1}},
	}
	for _, tt := range tests {
		c := newCapture(tt.contentType)
		io.WriteString(c, tt.body)
		c.finish()
		if got := c.diag(); got != tt.want {
			t.Errorf("%s %q: diag = %+v, want %+v", tt.contentType, tt.body, got, tt.want)
		}
	}

	var s lineSplitter
	s.write(bytes.Repeat([]byte("x"), maxCaptureBytes+1), func([]byte) {})
	s.write([]byte("\nshort\n"), func([]byte) {})
	if s.oversized != 1 {
		t.Errorf("lineSplitter.oversized = %d, want 1", s.oversized)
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

func TestConcurrentRequests(t *testing.T) {
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, chatCompletionJSON)
	}))
	srv, _ := startProxy(t, target)

	const n = 25
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
			if err != nil {
				t.Error(err)
				return
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		})
	}
	wg.Wait()

	waitForQueries(t, n)
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	if metrics.QueryCount != n || metrics.TotalTokens != n*30 {
		t.Errorf("QueryCount = %d, TotalTokens = %d; want %d, %d", metrics.QueryCount, metrics.TotalTokens, n, n*30)
	}
	if len(metrics.History) != cfg.Metrics.HistoryPoints {
		t.Errorf("len(History) = %d, want %d", len(metrics.History), cfg.Metrics.HistoryPoints)
	}
}

func TestUpdateGlobalMetrics(t *testing.T) {
	cfg = Config{Metrics: MetricsConfig{HistoryPoints: 2}}
	resetMetrics()

	var snap metricsSnapshot
	for i := 1; i <= 3; i++ {
		snap = updateGlobalMetrics(MetricsData{
			ModelName:       "m",
			TotalTokens:     i * 10,
			TokensPerSecond: float64(i * 10),
			Duration:        time.Duration(i) * time.Second,
		})
	}

	want := metricsSnapshot{QueryCount: 3, TotalTokens: 60, AvgTimePerQuery: 2 * time.Second, AvgTokensPerSec: 25}
	if snap != want {
		t.Errorf("snapshot = %+v, want %+v", snap, want)
	}
	if !slices.Equal(metrics.History, []float64{20, 30}) {
		t.Errorf("history should hold the newest 2 rates, newest last: %v", metrics.History)
	}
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

func TestCompleteDerived(t *testing.T) {
	tests := []struct {
		name       string
		in         MetricsData
		streamTime time.Duration
		wantTotal  int
		wantTPS    float64
		wantEst    bool
	}{
		{"reported rate kept", MetricsData{CompletionTokens: 10, TokensPerSecond: 7, Duration: time.Second}, 0, 10, 7, false},
		{"ttft excluded", MetricsData{PromptTokens: 5, CompletionTokens: 10, TimeToFirstToken: time.Second, Duration: 3 * time.Second}, 0, 15, 5, true},
		{"stream time used", MetricsData{CompletionTokens: 10, Duration: 3 * time.Second}, 2 * time.Second, 10, 5, true},
		{"whole duration fallback", MetricsData{CompletionTokens: 10, Duration: 2 * time.Second}, 0, 10, 5, true},
		{"no completion tokens", MetricsData{PromptTokens: 4, Duration: time.Second}, 0, 4, 0, false},
	}
	for _, tt := range tests {
		d := tt.in
		basis := d.completeDerived(tt.streamTime)
		if d.TotalTokens != tt.wantTotal || d.TokensPerSecond != tt.wantTPS || d.TPSEstimated != tt.wantEst {
			t.Errorf("%s: total %d, tps %v, est %v; want %d, %v, %v",
				tt.name, d.TotalTokens, d.TokensPerSecond, d.TPSEstimated, tt.wantTotal, tt.wantTPS, tt.wantEst)
		}
		if (basis != "") != tt.wantEst {
			t.Errorf("%s: basis %q, want one exactly when the rate is estimated", tt.name, basis)
		}
	}
}

func TestFormatMetricsLineMarksEstimatedTPS(t *testing.T) {
	info := &requestInfo{method: "POST", path: "/v1/chat/completions"}
	snap := metricsSnapshot{QueryCount: 1}
	for _, tt := range []struct {
		est  bool
		want string
	}{
		{false, "| TPS: 40.00 |"},
		{true, "| TPS: 40.00 (est.) |"},
	} {
		line := formatMetricsLine(time.Now(), info, 200, MetricsData{TokensPerSecond: 40, TPSEstimated: tt.est}, snap, true)
		if !strings.Contains(line, tt.want) {
			t.Errorf("estimated=%v: line %q does not contain %q", tt.est, line, tt.want)
		}
	}
}

func TestFormatMetricsLineTokens(t *testing.T) {
	info := &requestInfo{method: "POST", path: "/v1/embeddings"}
	snap := metricsSnapshot{QueryCount: 1}
	for _, tt := range []struct {
		data MetricsData
		want string
	}{
		{MetricsData{PromptTokens: 5, CompletionTokens: 2, TotalTokens: 7}, "| Tokens: 5 in / 2 out |"},
		{MetricsData{TotalTokens: 7}, "| Tokens: 7 |"}, // only a total reported
	} {
		if line := formatMetricsLine(time.Now(), info, 200, tt.data, snap, true); !strings.Contains(line, tt.want) {
			t.Errorf("%+v: line %q does not contain %q", tt.data, line, tt.want)
		}
	}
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

func TestParseConfigAllowedHosts(t *testing.T) {
	c, err := parseConfig([]byte("allowed_hosts: [\"llm.example.com\", \"*.lan\"]\n"))
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(c.AllowedHosts) != "[llm.example.com *.lan]" {
		t.Errorf("AllowedHosts = %q", c.AllowedHosts)
	}
	if c, err := parseConfig(nil); err != nil || len(c.AllowedHosts) != 0 {
		t.Errorf("default AllowedHosts = %q, %v; want none", c.AllowedHosts, err)
	}
}

// TestCaptureFirstOutput checks which document of each capture counts as the
// first generated output, whole and in 1-byte chunks. LM Studio's native
// stream starts with chat.start, prompt_processing.* and message.start
// events; the first message.delta is its 7th event.
func TestCaptureFirstOutput(t *testing.T) {
	tests := []struct {
		file, contentType string
		outputDoc         int
	}{
		{"lm_v1_chat.json", "application/json", 0}, // whole bodies are not timed
		{"lm_v1_chat_stream.sse", "text/event-stream", 7},
		{"lm_oai_stream.sse", "text/event-stream", 1},
		{"lm_oai_stream_nousage.sse", "text/event-stream", 1},
		{"ol_chat_stream.ndjson", "application/x-ndjson", 1},
		{"ol_generate_stream.ndjson", "application/x-ndjson", 1},
		{"ol_oai_stream.sse", "text/event-stream", 1},
		{"ol_oai_stream_nousage.sse", "text/event-stream", 1},
	}
	for _, tt := range tests {
		body := readFixture(t, tt.file)
		for _, chunkSize := range []int{len(body), 1} {
			c := newCapture(tt.contentType)
			for b := body; len(b) > 0; b = b[min(chunkSize, len(b)):] {
				c.Write(b[:min(chunkSize, len(b))])
			}
			c.finish()
			if got := c.diag().outputDoc; got != tt.outputDoc || c.firstOutput().IsZero() != (tt.outputDoc == 0) {
				t.Errorf("%s (chunk %d): first output in document %d (time set: %t), want %d",
					tt.file, chunkSize, got, !c.firstOutput().IsZero(), tt.outputDoc)
			}
		}
	}
}

func TestPayloadHasOutput(t *testing.T) {
	tests := []struct {
		doc  string
		want bool
	}{
		{`{"choices":[{"delta":{"role":"assistant","content":""}}]}`, false},
		{`{"choices":[{"delta":{"role":"assistant"}}]}`, false},
		{`{"choices":[{"delta":{"content":null}}]}`, false},
		{`{"choices":[{"delta":{"content":"Hi"}}]}`, true},
		{`{"choices":[{"delta":{"reasoning_content":"Hmm"}}]}`, true},
		{`{"choices":[{"delta":{"reasoning":"Hmm"}}]}`, true},
		{`{"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}`, true},
		{`{"choices":[{"delta":{"tool_calls":[]}}]}`, false},
		{`{"choices":[{"delta":{"tool_calls": [ ] }}]}`, false},
		{`{"choices":[{"delta":{"tool_calls":null}}]}`, false},
		{`{"choices":[{"delta":{"tool_calls":{"index":0}}}]}`, false},
		{`{"choices":[{"delta":{}},{"delta":{"content":"Hi"}}]}`, true},
		{`{"choices":[{"delta":{"content":7}},{"text":"Hi"}]}`, true},
		{`{"choices":[{"delta":{"content":7,"reasoning":"Hmm"}}]}`, true},
		{`{"choices":{"delta":{"content":"Hi"}},"model":"m"}`, false},
		{`{"choices":null}`, false},
		{`{"choices":[` + strings.Repeat(`{},`, maxOutputChoices-1) + `{"text":"Hi"}]}`, true},
		{`{"choices":[` + strings.Repeat(`{},`, maxOutputChoices) + `{"text":"Hi"}]}`, false},
		{`{"choices":[{"text":"Hi"}]}`, true},
		{`{"choices":[{"text":"Hi"}],"choices":[]}`, true}, // only the first choices member is inspected
		{`{"choices":[],"choices":[{"text":"Hi"}]}`, false},
		{`{"choices":[],"usage":{"total_tokens":3}}`, false},
		{`{"message":{"role":"assistant","content":""},"done":true}`, false},
		{`{"message":{"role":"assistant","content":"1"}}`, true},
		{`{"message":{"role":"assistant","thinking":"Hmm"}}`, true},
		{`{"message":{"tool_calls":[{"function":{"name":"f"}}]}}`, true},
		{`{"response":"","done":true}`, false},
		{`{"response":"1"}`, true},
		{`{"thinking":"Hmm"}`, true},
		{`{"type":"chat.start","model_instance_id":"m"}`, false},
		{`{"type":"prompt_processing.progress","progress":0.5}`, false},
		{`{"type":"message.delta","content":"1"}`, true},
		{`{"type":"response.created","response":{"model":"m"}}`, false},
		{`{"type":"response.output_text.delta","delta":"Hi"}`, true},
		{`{"content":["not","a","string"],"model":"m"}`, false},
	}
	for _, tt := range tests {
		var d MetricsData
		ok, got := d.mergeDocument([]byte(tt.doc))
		if !ok || got != tt.want {
			t.Errorf("%s: output %t (valid %t), want %t", tt.doc, got, ok, tt.want)
		}
	}
	var d MetricsData
	if ok, got := d.mergeDocument([]byte(`"just a string"`)); ok || got {
		t.Errorf("non-object document: valid %t, output %t; want neither", ok, got)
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

// Repeated "choices" members each made json.Unmarshal call the decoder
// again with a fresh allowance; only the first is inspected now.
func TestRepeatedChoicesBounded(t *testing.T) {
	const member = `"choices":[{}],`
	n := (maxCaptureBytes - 64) / len(member)
	doc := []byte(`{"model":"m",` + strings.Repeat(member, n) + `"choices":[{"text":"Hi"}]}`)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	var d MetricsData
	ok, output := d.mergeDocument(doc)
	runtime.ReadMemStats(&after)
	if !ok || output || d.ModelName != "m" {
		t.Fatalf("valid %t, output %t, model %q; want the model, and no output (only the first choices member counts)", ok, output, d.ModelName)
	}
	// Each repeat's decoder allocated at least 512 bytes: about 590 MiB here.
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > uint64(len(doc)) {
		t.Errorf("allocated %d MiB for a %d MiB document", alloc>>20, len(doc)>>20)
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

// Numbers beyond the plausibility limits count as unreported: they
// overflowed sums and durations, and made averages +Inf.
func TestMergeIgnoresImplausibleNumbers(t *testing.T) {
	for _, doc := range []string{
		`{"model":"m","usage":{"prompt_tokens":9223372036854775807,"completion_tokens":536870913,"total_tokens":1e18}}`,
		`{"model":"m","stats":{"tokens_per_second":1e308,"time_to_first_token":1e12,"input_tokens":-5}}`,
		`{"model":"m","stats":{"time_to_first_token_seconds":86401},"timings":{"predicted_per_second":1000001}}`,
		`{"model":"m","eval_count":1073741825,"eval_duration":1000000000000}`,
		`{"model":"m","stats":{"tokens_per_second":-3}}`,
	} {
		var d MetricsData
		d.mergeJSON([]byte(doc))
		if d != (MetricsData{ModelName: "m"}) {
			t.Errorf("%s: got %+v, want only the model", doc, d)
		}
	}

	// A plausible token count with an impossible rate: the count is kept.
	var d MetricsData
	d.mergeJSON([]byte(`{"model":"m","eval_count":1000,"eval_duration":1}`))
	if d.CompletionTokens != 1000 || d.TokensPerSecond != 0 {
		t.Errorf("1000 tokens in 1ns: got %+v, want the tokens and no rate", d)
	}

	d = MetricsData{}
	d.mergeJSON([]byte(`{"usage":{"prompt_tokens":536870912},"stats":{"tokens_per_second":1000000,"time_to_first_token":86400}}`))
	if d.PromptTokens != maxTokenCount || d.TokensPerSecond != maxTokensPerSecond || d.TimeToFirstToken != 24*time.Hour {
		t.Errorf("values at the limits: got %+v, want them kept", d)
	}

	// A derived rate beyond the limit isn't estimated either.
	d = MetricsData{CompletionTokens: maxTokenCount, Duration: time.Millisecond}
	if basis := d.completeDerived(0); basis != "" || d.TokensPerSecond != 0 || d.TPSEstimated {
		t.Errorf("derived TPS of %g tok/s kept (basis %q)", d.TokensPerSecond, basis)
	}
	if d.TotalTokens != maxTokenCount {
		t.Errorf("TotalTokens = %d, want the completion tokens", d.TotalTokens)
	}

	// Prompt plus completion tokens at the limit fit in a 32-bit int.
	d = MetricsData{PromptTokens: maxTokenCount, CompletionTokens: maxTokenCount}
	d.completeDerived(0)
	if d.TotalTokens != 2*maxTokenCount || int64(d.TotalTokens) > math.MaxInt32 {
		t.Errorf("TotalTokens = %d, want %d, within a 32-bit int", d.TotalTokens, 2*maxTokenCount)
	}
}

// The running total is an int64, so queries at the limit can't make it
// overflow on 32-bit builds.
func TestRunningTotalTokens(t *testing.T) {
	cfg = Config{Metrics: MetricsConfig{HistoryPoints: 10}}
	resetMetrics()
	var snap metricsSnapshot
	for range 3 {
		snap = updateGlobalMetrics(MetricsData{ModelName: "m", TotalTokens: 2 * maxTokenCount, Duration: time.Second})
	}
	if want := int64(3) * 2 * maxTokenCount; snap.TotalTokens != want || want <= math.MaxInt32 {
		t.Errorf("running total = %d, want %d (beyond a 32-bit int)", snap.TotalTokens, want)
	}
}

// A choices array of millions of empty elements, within maxCaptureBytes, is
// not decoded into a slice of that length; only the first maxOutputChoices
// elements are inspected.
func TestOutputChoicesBounded(t *testing.T) {
	const n = 4 << 20
	doc := []byte(`{"model":"m","choices":[` + strings.Repeat(`{},`, n) + `{"text":"Hi"}]}`)
	if len(doc) > maxCaptureBytes {
		t.Fatalf("document of %d bytes exceeds maxCaptureBytes", len(doc))
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	var d MetricsData
	ok, output := d.mergeDocument(doc)
	runtime.ReadMemStats(&after)
	if !ok || output || d.ModelName != "m" {
		t.Fatalf("valid %t, output %t, model %q; want the model and no output past maxOutputChoices", ok, output, d.ModelName)
	}
	// A []struct{*outputFields; string} of n elements alone would be 96 MiB.
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > uint64(len(doc)) {
		t.Errorf("allocated %d MiB for a %d MiB document", alloc>>20, len(doc)>>20)
	}
}
