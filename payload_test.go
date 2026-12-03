package main

import (
	"math"
	"runtime"
	"strings"
	"testing"
	"time"
)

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
