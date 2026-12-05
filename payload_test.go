package main

import (
	"math"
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
		if got.ModelName != want || diag.counts() != (diagCounts{documents: 1}) {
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
		if got.ModelName != "first" || diag.counts() != (diagCounts{documents: 1}) {
			t.Errorf("%s: got %+v, diag %+v; want first and one valid document, not oversized", contentType, got, diag)
		}
	}
}

// The budget covers the root and each wrapper decoded: a byte short of the
// root fails the document, and each wrapper needs its own length on top.
func TestWrapperParseBudgetBoundary(t *testing.T) {
	const first, second = `{"model":"first"}`, `{"model":"second"}`
	raw := []byte(`{"model":"outer","result":` + first + `,"response":` + second + `}`)
	for _, tt := range []struct {
		extra int
		valid bool
		want  string
	}{
		{-1, false, ""},
		{0, true, "outer"},
		{len(first), true, "first"},
		{len(first) + len(second), true, "second"},
	} {
		remaining := len(raw) + tt.extra
		var got MetricsData
		ok := got.mergeJSONBounded(raw, 0, &remaining)
		if ok != tt.valid || got.ModelName != tt.want {
			t.Errorf("extra %d: model %q, valid %t; want %q, valid %t", tt.extra, got.ModelName, ok, tt.want, tt.valid)
		}
		if remaining < 0 {
			t.Errorf("extra %d: remaining budget %d, want it never negative", tt.extra, remaining)
		}
	}
}

func TestCompleteDerived(t *testing.T) {
	type derived struct {
		total int
		tps   float64
		est   bool
	}
	tests := []struct {
		name       string
		in         MetricsData
		streamTime time.Duration
		want       derived
	}{
		{"reported rate kept", MetricsData{CompletionTokens: 10, TokensPerSecond: 7, Duration: time.Second}, 0, derived{10, 7, false}},
		{"ttft excluded", MetricsData{PromptTokens: 5, CompletionTokens: 10, TimeToFirstToken: time.Second, Duration: 3 * time.Second}, 0, derived{15, 5, true}},
		{"stream time used", MetricsData{CompletionTokens: 10, Duration: 3 * time.Second}, 2 * time.Second, derived{10, 5, true}},
		{"whole duration fallback", MetricsData{CompletionTokens: 10, Duration: 2 * time.Second}, 0, derived{10, 5, true}},
		{"no completion tokens", MetricsData{PromptTokens: 4, Duration: time.Second}, 0, derived{4, 0, false}},
	}
	for _, tt := range tests {
		d := tt.in
		basis := d.completeDerived(tt.streamTime)
		if got := (derived{d.TotalTokens, d.TokensPerSecond, d.TPSEstimated}); got != tt.want {
			t.Errorf("%s: got %+v, want %+v", tt.name, got, tt.want)
		}
		if (basis != "") != tt.want.est {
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
	// No output: only the first choices member counts. Each repeat's decoder
	// allocated at least 512 bytes: about 590 MiB here.
	checkModelOnlyWithinSize(t, doc)
}

// checkModelOnlyWithinSize checks that doc parses as a valid document with
// model "m" and no output, allocating no more than the document's size.
func checkModelOnlyWithinSize(t *testing.T, doc []byte) {
	t.Helper()
	type result struct {
		valid, output bool
		model         string
	}
	var got result
	alloc := allocatedDuring(func() {
		var d MetricsData
		got.valid, got.output = d.mergeDocument(doc)
		got.model = d.ModelName
	})
	if want := (result{valid: true, model: "m"}); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if alloc > uint64(len(doc)) {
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

}

// A plausible token count with an impossible rate: the count is kept.
func TestMergeKeepsCountWithImplausibleRate(t *testing.T) {
	var d MetricsData
	d.mergeJSON([]byte(`{"model":"m","eval_count":1000,"eval_duration":1}`))
	if want := (MetricsData{ModelName: "m", CompletionTokens: 1000}); d != want {
		t.Errorf("1000 tokens in 1ns: got %+v, want the tokens and no rate: %+v", d, want)
	}
}

func TestMergeKeepsNumbersAtLimits(t *testing.T) {
	var d MetricsData
	d.mergeJSON([]byte(`{"usage":{"prompt_tokens":536870912},"stats":{"tokens_per_second":1000000,"time_to_first_token":86400}}`))
	want := MetricsData{PromptTokens: maxTokenCount, TokensPerSecond: maxTokensPerSecond, TimeToFirstToken: 24 * time.Hour}
	if d != want {
		t.Errorf("values at the limits: got %+v, want %+v", d, want)
	}
}

// A derived rate beyond the limit isn't estimated either, and prompt plus
// completion tokens at the limit fit in a 32-bit int.
func TestCompleteDerivedLimits(t *testing.T) {
	d := MetricsData{CompletionTokens: maxTokenCount, Duration: time.Millisecond}
	basis := d.completeDerived(0)
	if want := (MetricsData{CompletionTokens: maxTokenCount, TotalTokens: maxTokenCount, Duration: time.Millisecond}); d != want {
		t.Errorf("derived TPS beyond the limit: got %+v, want only the total filled in: %+v", d, want)
	}
	if basis != "" {
		t.Errorf("basis %q for a rate that wasn't kept", basis)
	}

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
	// No output past maxOutputChoices. A []struct{*outputFields; string} of
	// n elements alone would be 96 MiB.
	checkModelOnlyWithinSize(t, doc)
}
