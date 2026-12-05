package main

import (
	"bytes"
	"io"
	"strings"
	"time"
)

// maxCaptureBytes bounds how much of a response body (or of a single SSE
// line) is buffered for metrics parsing. Larger bodies are proxied as usual
// but not inspected.
const maxCaptureBytes = 16 << 20

// capture inspects a response body as it is streamed to the client.
type capture interface {
	io.Writer
	// finish returns the metrics found in everything written so far.
	finish() MetricsData
	// diag reports what was parsed, for debug output.
	diag() captureDiag
	// firstOutput returns when the first document carrying generated output
	// was written, or the zero time if none was (or for unstreamed bodies).
	firstOutput() time.Time
}

// captureDiag counts the JSON documents (whole body, SSE events or NDJSON
// lines) a capture has seen.
type captureDiag struct {
	name      string // "JSON", "SSE" or "NDJSON"
	documents int    // parsed as JSON objects
	invalid   int    // not valid JSON objects
	oversized int    // bodies, lines or events skipped for exceeding maxCaptureBytes
	outputDoc int    // number (from 1) of the first document with generated output; 0 if none
}

// count records the outcome of parsing one document.
func (d *captureDiag) count(ok bool) {
	if ok {
		d.documents++
	} else {
		d.invalid++
	}
}

// newCapture returns a capture for bodies of the given Content-Type, or nil
// if bodies of that type carry no metrics.
func newCapture(contentType string) capture {
	// Only the media type matters; parameters such as charset are ignored,
	// so they aren't parsed.
	mediaType, _, _ := strings.Cut(contentType, ";")
	mediaType = strings.ToLower(strings.TrimSpace(mediaType))
	switch {
	case mediaType == "text/event-stream":
		return &sseCapture{}
	case mediaType == "application/x-ndjson":
		return &ndjsonCapture{}
	case mediaType == "application/json" || strings.HasSuffix(mediaType, "+json"):
		return &jsonCapture{}
	}
	return nil
}

// jsonCapture buffers a JSON body and parses it once it is complete.
type jsonCapture struct {
	buf      bytes.Buffer
	overflow bool
	d        captureDiag
}

func (c *jsonCapture) Write(p []byte) (int, error) {
	if c.overflow {
		return len(p), nil
	}
	if c.buf.Len()+len(p) > maxCaptureBytes {
		c.overflow = true
		c.buf = bytes.Buffer{}
		return len(p), nil
	}
	return c.buf.Write(p)
}

func (c *jsonCapture) finish() MetricsData {
	var d MetricsData
	c.d = captureDiag{name: "JSON"}
	switch {
	case c.overflow:
		c.d.oversized = 1
	case c.buf.Len() > 0:
		c.d.count(d.mergeJSON(c.buf.Bytes()))
	}
	return d
}

func (c *jsonCapture) diag() captureDiag { return c.d }

// firstOutput is zero: a JSON body arrives whole, after generation ends.
func (c *jsonCapture) firstOutput() time.Time { return time.Time{} }

// outputTimer notes when a streamed body's first document carrying generated
// output (text, reasoning or tool calls) was written to its capture. Captures
// are written as the proxy reads the body from the upstream, just before it
// forwards each chunk, so this times the upstream (model loading included),
// not a slow client's receipt of the token.
type outputTimer struct {
	at  time.Time
	doc int // number of that document among those parsed, from 1
}

// note records the parse result of one document; parsed counts the
// documents parsed so far, this one included.
func (o *outputTimer) note(output bool, parsed int) {
	if output && o.at.IsZero() {
		o.at, o.doc = time.Now(), parsed
	}
}

// lineSplitter splits a body written in arbitrary chunks into lines and
// passes each line, without its "\n" or "\r\n" terminator, to emit. Lines
// longer than maxCaptureBytes are discarded.
type lineSplitter struct {
	line      []byte // incomplete line carried over between writes
	skipLine  bool   // current line exceeds maxCaptureBytes and is discarded
	oversized int    // number of lines discarded
}

func (s *lineSplitter) write(p []byte, emit func(line []byte)) {
	for len(p) > 0 {
		i := bytes.IndexByte(p, '\n')
		if i < 0 {
			s.appendLine(p)
			return
		}
		s.appendLine(p[:i])
		s.endLine(emit)
		p = p[i+1:]
	}
}

// flush emits an unterminated last line, if any, at the end of the body.
func (s *lineSplitter) flush(emit func(line []byte)) {
	if len(s.line) > 0 {
		s.endLine(emit)
	}
}

// endLine emits the current line (which may be empty) and starts a new one.
// The line is held with one byte to spare for a "\r" before the "\n", so a
// CRLF line of maxCaptureBytes is not dropped; without the "\r" it must fit.
func (s *lineSplitter) endLine(emit func(line []byte)) {
	if line := bytes.TrimSuffix(s.line, []byte("\r")); !s.skipLine && len(line) > maxCaptureBytes {
		s.oversized++
	} else if !s.skipLine {
		emit(line)
	}
	s.line, s.skipLine = reuse(s.line), false
}

func (s *lineSplitter) appendLine(p []byte) {
	if s.skipLine {
		return
	}
	if len(s.line)+len(p) > maxCaptureBytes+1 { // +1: room for a "\r"
		s.line, s.skipLine = nil, true
		s.oversized++
		return
	}
	s.line = append(s.line, p...)
}

// reuseLimit is the largest buffer a capture keeps for the next line or
// event. Larger ones are dropped, so one large event doesn't keep up to
// maxCaptureBytes allocated for the rest of a long stream.
const reuseLimit = 64 << 10

// reuse returns b emptied for reuse, or nil if its backing array is larger
// than reuseLimit.
func reuse(b []byte) []byte {
	if cap(b) > reuseLimit {
		return nil
	}
	return b[:0]
}

// sseCapture parses a text/event-stream body event by event, so memory use
// is bounded by the largest event rather than the whole stream. Metrics from
// later events override earlier ones.
type sseCapture struct {
	lines   lineSplitter
	data    []byte // data field of the event being assembled
	skip    bool   // part of the event exceeded maxCaptureBytes; drop the rest of it
	dropped int    // lines.oversized at the last noteDropped
	metrics MetricsData
	d       captureDiag // oversized counts skipped events, once per event
	output  outputTimer
}

func (c *sseCapture) Write(p []byte) (int, error) {
	c.lines.write(p, c.processLine)
	return len(p), nil
}

func (c *sseCapture) processLine(line []byte) {
	c.noteDropped()
	switch {
	case len(line) == 0:
		c.dispatch()
	case c.skip:
		// Data lines after the oversized part would be parsed as a fragment.
	case bytes.HasPrefix(line, []byte("data:")):
		value := bytes.TrimPrefix(line[len("data:"):], []byte(" "))
		sep := 0 // the "\n" joining this data line to earlier ones
		if len(c.data) > 0 {
			sep = 1
		}
		if len(c.data)+sep+len(value) > maxCaptureBytes {
			c.skipEvent()
			return
		}
		if len(c.data) > 0 {
			c.data = append(c.data, '\n')
		}
		c.data = append(c.data, value...)
	}
	// Other fields ("event:", "id:", "retry:") and comments are not needed:
	// payloads are recognized by their content.
}

// noteDropped skips the event being assembled if the splitter has dropped an
// oversized line since the last call. The splitter doesn't emit dropped
// lines, so this runs before each emitted line and before the final dispatch
// in finish, where the dropped line may have been the last one.
func (c *sseCapture) noteDropped() {
	if c.lines.oversized != c.dropped {
		c.dropped = c.lines.oversized
		c.skipEvent()
	}
}

// skipEvent drops the event being assembled up to its closing blank line, so
// its remaining data lines aren't parsed as a fragment. An event counts as
// oversized once, however many of its lines exceeded the limit.
func (c *sseCapture) skipEvent() {
	if !c.skip {
		c.d.oversized++
	}
	c.data, c.skip = nil, true
}

// dispatch parses the event assembled so far and starts the next one.
func (c *sseCapture) dispatch() {
	if c.hasDocument() {
		ok, output := c.metrics.mergeDocument(c.data)
		c.d.count(ok)
		c.output.note(output, c.d.documents)
	}
	c.data, c.skip = reuse(c.data), false
}

// hasDocument reports whether the assembled event carries data to parse:
// not skipped as oversized, not empty and not OpenAI's "[DONE]" marker.
func (c *sseCapture) hasDocument() bool {
	return !c.skip && len(c.data) > 0 && !bytes.Equal(c.data, []byte("[DONE]"))
}

func (c *sseCapture) finish() MetricsData {
	c.lines.flush(c.processLine)
	c.noteDropped()
	c.dispatch()
	return c.metrics
}

func (c *sseCapture) diag() captureDiag {
	d := c.d
	d.name = "SSE"
	d.outputDoc = c.output.doc
	return d
}

func (c *sseCapture) firstOutput() time.Time { return c.output.at }

// ndjsonCapture parses a newline-delimited JSON body (Ollama's native
// streaming format) line by line. Metrics from later lines override earlier
// ones; Ollama reports its stats in the final "done" line.
type ndjsonCapture struct {
	lines   lineSplitter
	metrics MetricsData
	d       captureDiag
	output  outputTimer
}

func (c *ndjsonCapture) Write(p []byte) (int, error) {
	c.lines.write(p, c.processLine)
	return len(p), nil
}

func (c *ndjsonCapture) processLine(line []byte) {
	if len(bytes.TrimSpace(line)) > 0 {
		ok, output := c.metrics.mergeDocument(line)
		c.d.count(ok)
		c.output.note(output, c.d.documents)
	}
}

func (c *ndjsonCapture) finish() MetricsData {
	c.lines.flush(c.processLine)
	return c.metrics
}

func (c *ndjsonCapture) diag() captureDiag {
	d := c.d
	d.name = "NDJSON"
	d.oversized += c.lines.oversized
	d.outputDoc = c.output.doc
	return d
}

func (c *ndjsonCapture) firstOutput() time.Time { return c.output.at }
