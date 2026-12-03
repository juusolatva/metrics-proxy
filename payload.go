package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"time"
)

// MetricsData holds the metrics of a single proxied query
type MetricsData struct {
	ModelName        string
	PromptTokens     int
	CompletionTokens int
	TotalTokens      int
	TokensPerSecond  float64
	TPSEstimated     bool // TokensPerSecond derived by completeDerived, not reported
	// TimeToFirstToken is measured by the proxy for streamed responses
	// (TTFTMeasured; request start to the first generated output, so it
	// includes model loading) and otherwise as reported by the upstream;
	// 0 if unknown.
	TimeToFirstToken time.Duration
	TTFTMeasured     bool
	Duration         time.Duration
}

// Wrapper inspection is separately bounded: each RawMessage decode scans and
// copies its subtree again. Share the work budget across both wrapper branches
// of a document, and reset it for the next JSON body, SSE event or NDJSON line.
const (
	maxWrapperDepth      = 8
	maxPayloadParseBytes = 2 * maxCaptureBytes
)

// llmPayload is the subset of upstream response fields used for metrics. It
// covers OpenAI-compatible responses (/v1/*), LM Studio's native REST API
// v0 (/api/v0/*) and v1 (/api/v1/*), and Ollama's native API (/api/*), as
// JSON bodies, SSE events and NDJSON lines.
type llmPayload struct {
	Model           string `json:"model"`             // OpenAI-compatible, API v0
	ModelInstanceID string `json:"model_instance_id"` // API v1
	Usage           *struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		InputTokens      int `json:"input_tokens"`  // OpenAI Responses API
		OutputTokens     int `json:"output_tokens"` // OpenAI Responses API
		TotalTokens      int `json:"total_tokens"`
	} `json:"usage"`
	Stats *struct {
		TokensPerSecond         float64 `json:"tokens_per_second"`
		TimeToFirstToken        float64 `json:"time_to_first_token"`         // API v0
		TimeToFirstTokenSeconds float64 `json:"time_to_first_token_seconds"` // API v1
		InputTokens             int     `json:"input_tokens"`                // API v1
		TotalOutputTokens       int     `json:"total_output_tokens"`         // API v1
	} `json:"stats"`
	Timings *struct {
		PredictedPerSecond float64 `json:"predicted_per_second"`
	} `json:"timings"` // Ollama OpenAI-compatible
	PromptEvalCount int   `json:"prompt_eval_count"` // Ollama native
	EvalCount       int   `json:"eval_count"`        // Ollama native
	EvalDuration    int64 `json:"eval_duration"`     // Ollama native, nanoseconds
	// Generated output, used only to time the first token of a stream.
	Choices  outputChoices `json:"choices"`  // OpenAI chat and legacy completions chunks
	Message  *outputFields `json:"message"`  // Ollama native /api/chat
	Content  string        `json:"content"`  // LM Studio API v1 message.delta, reasoning.delta
	Delta    string        `json:"delta"`    // OpenAI Responses API *.delta events
	Thinking string        `json:"thinking"` // Ollama native /api/generate
	// Ollama native /api/generate puts its text in "response" (a string).
	// Wrapped payloads: the API v1 "chat.end" SSE event carries the response
	// in "result", OpenAI Responses API events in "response". Kept raw so an
	// unrelated field of the same name doesn't fail the whole parse.
	Result   json.RawMessage `json:"result"`
	Response json.RawMessage `json:"response"`
}

// outputFields are the fields of an OpenAI chunk's delta or an Ollama
// message that carry generated output.
type outputFields struct {
	Content          string        `json:"content"`
	ReasoningContent string        `json:"reasoning_content"` // LM Studio, DeepSeek, llama.cpp
	Reasoning        string        `json:"reasoning"`         // Ollama OpenAI-compatible
	Thinking         string        `json:"thinking"`          // Ollama native
	ToolCalls        nonEmptyArray `json:"tool_calls"`
}

func (f *outputFields) hasOutput() bool {
	return f != nil && (f.Content != "" || f.ReasoningContent != "" || f.Reasoning != "" ||
		f.Thinking != "" || bool(f.ToolCalls))
}

// nonEmptyArray records whether a JSON value is an array with at least one
// element, without decoding the elements: a document within maxCaptureBytes
// can hold millions of them.
type nonEmptyArray bool

func (a *nonEmptyArray) UnmarshalJSON(b []byte) error {
	// json.Unmarshal has checked the syntax, so "[" is followed by "]" or a value.
	b = bytes.TrimSpace(b)
	*a = len(b) > 1 && b[0] == '[' && bytes.TrimSpace(b[1:])[0] != ']'
	return nil
}

// outputChoices records whether one of the first maxOutputChoices elements
// of an OpenAI "choices" array carries generated output. Elements are decoded
// one at a time, so neither memory nor work grows with the number of elements
// a document within maxCaptureBytes can hold (millions). Responses have one
// choice per requested completion ("n", usually 1). Anything but an array is
// ignored.
//
// Only the first "choices" member of a document is inspected. json.Unmarshal
// calls UnmarshalJSON for every repeat of a key, and each call started a new
// decoder with its own allowance, so a document of a million tiny repeated
// "choices" members within maxCaptureBytes allocated hundreds of MiB. Plain
// JSON fields keep the last repeat instead; servers don't repeat keys.
type outputChoices struct {
	seen, output bool
}

const maxOutputChoices = 16

func (o *outputChoices) UnmarshalJSON(b []byte) error {
	if o.seen {
		return nil
	}
	o.seen = true
	dec := json.NewDecoder(bytes.NewReader(b))
	if t, err := dec.Token(); err != nil || t != json.Delim('[') {
		return nil
	}
	for i := 0; i < maxOutputChoices && dec.More(); i++ {
		var c struct {
			Delta *outputFields `json:"delta"` // chat completions chunk
			Text  string        `json:"text"`  // legacy completions chunk
		}
		// A type error skips only the mismatched field, as in json.Unmarshal.
		// json.Unmarshal has ruled out syntax errors; one would end More().
		_ = dec.Decode(&c)
		if c.Text != "" || c.Delta.hasOutput() {
			o.output = true
			return nil
		}
	}
	return nil
}

// hasOutput reports whether p, as a streamed document, carries generated
// output. Events sent before generation, such as LM Studio's chat.start and
// prompt_processing.* or an OpenAI chunk with only the role, don't. Wrapped
// payloads are not inspected: they summarize the response at its end.
func (p *llmPayload) hasOutput() bool {
	// "response" is a string in Ollama's /api/generate, an object (a
	// wrapper) in Responses API events; `""` is the empty string.
	return p.Choices.output || p.Message.hasOutput() || p.Content != "" || p.Delta != "" || p.Thinking != "" ||
		(len(p.Response) > 2 && p.Response[0] == '"')
}

// mergeJSON applies the metrics found in a JSON document to d and reports
// whether it was a JSON object. Other documents are ignored; a field of
// unexpected type is skipped without discarding the others.
func (d *MetricsData) mergeJSON(raw []byte) bool {
	ok, _ := d.mergeDocument(raw)
	return ok
}

// mergeDocument is mergeJSON that also reports whether the document carries
// generated output (see llmPayload.hasOutput), for streamed bodies.
func (d *MetricsData) mergeDocument(raw []byte) (ok, output bool) {
	remaining := maxPayloadParseBytes
	p, ok := d.mergeJSONPayload(raw, 0, &remaining)
	return ok, ok && p.hasOutput()
}

// mergeJSONBounded keeps already merged fields when deeper inspection reaches
// a limit. This only limits metrics inspection; response bytes are forwarded.
func (d *MetricsData) mergeJSONBounded(raw []byte, depth int, remaining *int) bool {
	_, ok := d.mergeJSONPayload(raw, depth, remaining)
	return ok
}

// mergeJSONPayload is mergeJSONBounded that also returns the decoded
// payload, without its wrappers' contents.
func (d *MetricsData) mergeJSONPayload(raw []byte, depth int, remaining *int) (*llmPayload, bool) {
	if depth > maxWrapperDepth || len(raw) > *remaining {
		return nil, false
	}
	*remaining -= len(raw)
	var p llmPayload
	var typeErr *json.UnmarshalTypeError
	err := json.Unmarshal(raw, &p)
	// A type error without a field is the document itself (array, string, ...).
	if err != nil && (!errors.As(err, &typeErr) || typeErr.Field == "") {
		return nil, false
	}
	d.merge(&p)
	for _, wrapped := range []json.RawMessage{p.Result, p.Response} {
		if len(wrapped) > 0 {
			d.mergeJSONBounded(wrapped, depth+1, remaining)
		}
	}
	return &p, true
}

// merge applies the metrics in p to d. Fields p reports override those already
// in d; fields it lacks are left as is. mergeJSONBounded handles wrappers.
// Limits on numbers from the upstream. Values beyond them are ignored as if
// they weren't reported: JSON allows integers up to math.MaxInt and floats up
// to 1.8e308, which overflowed token sums and the TTFT's time.Duration, made
// the average rate +Inf and printed 300-digit numbers. Real values are far
// below: context windows hold about a million tokens, and rates are at most
// thousands of tokens per second. maxTokenCount is 2^29 so that prompt plus
// completion tokens fit in a 32-bit int.
const (
	maxTokenCount      = 1 << 29
	maxTokensPerSecond = 1e6
	maxTTFTSeconds     = 24 * 60 * 60
)

// plausibleTPS reports whether v is a usable tokens-per-second value.
func plausibleTPS(v float64) bool { return v > 0 && v <= maxTokensPerSecond }

func (d *MetricsData) merge(p *llmPayload) {
	if p.Model != "" {
		d.ModelName = p.Model
	}
	if p.ModelInstanceID != "" {
		d.ModelName = p.ModelInstanceID
	}
	if u := p.Usage; u != nil {
		setFirstPositive(&d.PromptTokens, u.PromptTokens, u.InputTokens)
		setFirstPositive(&d.CompletionTokens, u.CompletionTokens, u.OutputTokens)
		setFirstPositive(&d.TotalTokens, u.TotalTokens)
	}
	if s := p.Stats; s != nil {
		if plausibleTPS(s.TokensPerSecond) {
			d.TokensPerSecond = s.TokensPerSecond
		}
		if ttft := max(s.TimeToFirstToken, s.TimeToFirstTokenSeconds); ttft > 0 && ttft <= maxTTFTSeconds {
			d.TimeToFirstToken = time.Duration(ttft * float64(time.Second))
		}
		setFirstPositive(&d.PromptTokens, s.InputTokens)
		setFirstPositive(&d.CompletionTokens, s.TotalOutputTokens)
	}
	if t := p.Timings; t != nil && plausibleTPS(t.PredictedPerSecond) {
		d.TokensPerSecond = t.PredictedPerSecond
	}
	setFirstPositive(&d.PromptTokens, p.PromptEvalCount)
	setFirstPositive(&d.CompletionTokens, p.EvalCount)
	if p.EvalCount > 0 && p.EvalCount <= maxTokenCount && p.EvalDuration > 0 {
		if tps := float64(p.EvalCount) / time.Duration(p.EvalDuration).Seconds(); plausibleTPS(tps) {
			d.TokensPerSecond = tps
		}
	}
}

// setFirstPositive sets *dst to the first value in vals between 1 and
// maxTokenCount, leaving it unchanged if there is none.
func setFirstPositive(dst *int, vals ...int) {
	for _, v := range vals {
		if v > 0 && v <= maxTokenCount {
			*dst = v
			return
		}
	}
}

// completeDerived fills in totals and throughput the upstream did not report.
// streamTime is the time between the first and last body byte of a streamed
// response, or 0 if the response was not streamed. It returns how the rate
// was estimated, or "" if it was reported or could not be estimated.
func (d *MetricsData) completeDerived(streamTime time.Duration) (basis string) {
	if d.TotalTokens == 0 {
		d.TotalTokens = d.PromptTokens + d.CompletionTokens
	}
	if d.TokensPerSecond > 0 || d.CompletionTokens == 0 {
		return ""
	}

	// Estimate generation time; for non-streamed responses without a
	// reported time to first token this includes prompt processing.
	genTime := d.Duration
	basis = "completion tokens / request duration (includes prompt processing)"
	if d.TimeToFirstToken > 0 && d.TimeToFirstToken < genTime {
		genTime -= d.TimeToFirstToken
		basis = "completion tokens / (request duration - time to first token)"
	} else if streamTime > 0 {
		genTime = streamTime
		basis = "completion tokens / stream time (see body ended)"
	}
	if genTime <= 0 {
		return ""
	}
	tps := float64(d.CompletionTokens) / genTime.Seconds()
	if !plausibleTPS(tps) {
		return ""
	}
	d.TokensPerSecond = tps
	d.TPSEstimated = true
	return basis
}

// hasInference reports whether d describes a model query rather than, for
// example, a model listing or an error response.
func (d MetricsData) hasInference() bool {
	return d.ModelName != "" || d.TotalTokens > 0 || d.TokensPerSecond > 0
}
