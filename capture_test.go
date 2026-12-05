package main

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"time"
)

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
		if d.counts() != (diagCounts{documents: d.documents}) {
			t.Errorf("%s (chunk %d): diag %+v, want every document parsed", tt.file, chunkSize, d)
		}
	}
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
		if got != tt.want || d.counts() != (diagCounts{documents: tt.documents, oversized: 1}) {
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
		if got.ModelName != "after" || d.counts() != (diagCounts{documents: tt.documents, oversized: tt.oversized}) {
			t.Errorf("event of limit+%d bytes: model %q, diag %+v; want %d document(s), %d oversized",
				tt.extra, got.ModelName, d, tt.documents, tt.oversized)
		}
	}
}

// A line may hold maxCaptureBytes bytes plus the "\r" of a CRLF ending.
func TestLineSizeLimitCRLF(t *testing.T) {
	const head = `{"model":"m"`
	parsed, skipped := diagCounts{documents: 1}, diagCounts{oversized: 1}
	for _, tt := range []struct {
		name, ending string
		extra        int
		want         diagCounts
	}{
		{"CRLF line at the limit", "\r\n", 0, parsed},
		{"CRLF line over the limit", "\r\n", 1, skipped},
		{"LF line at the limit", "\n", 0, parsed},
		{"LF line over the limit", "\n", 1, skipped},
		{"unterminated line over the limit", "", 1, skipped},
	} {
		line := head + strings.Repeat(" ", maxCaptureBytes-len(head)-1+tt.extra) + "}"
		_, d := parseInChunks(t, "application/x-ndjson", []byte(line+tt.ending), 1<<20)
		if d.counts() != tt.want {
			t.Errorf("%s: diag %+v, want %+v", tt.name, d, tt.want)
		}
	}
}

// The rest of an oversized line, arriving in later writes, is skipped too,
// and the next line counts.
func TestOversizedLineAcrossWrites(t *testing.T) {
	body := strings.Repeat("x", 2*maxCaptureBytes) + "\n" + `{"model":"next"}` + "\n"
	got, d := parseInChunks(t, "application/x-ndjson", []byte(body), 1<<20)
	if got.ModelName != "next" || d.counts() != (diagCounts{documents: 1, oversized: 1}) {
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
