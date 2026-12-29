package main

import (
	"bytes"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// csvHeader names the columns written by csvRecorder.record. Unknown values
// (no tokens, TPS or TTFT reported) are left empty rather than written as 0.
// New columns go at the end: existing files are appended to as they are.
var csvHeader = []string{
	"timestamp", "method", "path", "status", "model",
	"prompt_tokens", "completion_tokens", "total_tokens",
	"tokens_per_second", "tps_estimated", "ttft_seconds", "duration_seconds", "complete",
	"ttft_measured",
}

// csvRecorder appends one row per recorded query to a CSV file. Each row is
// written with a single Write, so the file is usable while the proxy runs.
type csvRecorder struct {
	mu      sync.Mutex
	f       csvFile
	closed  bool
	partial int64 // bytes of a partly written row still at the end of f
}

// csvFile is the part of *os.File that csvRecorder uses (replaced in tests).
type csvFile interface {
	io.WriteCloser
	Stat() (os.FileInfo, error)
	Truncate(size int64) error
}

// setupCSVLog opens path as csvLog, as given by --csv, and announces it.
// The returned function closes it. An empty path (no --csv) opens nothing.
func setupCSVLog(path string) (func(), error) {
	if path == "" {
		return func() { /* nothing was opened */ }, nil
	}
	rec, err := openCSVLog(path)
	if err != nil {
		return nil, err
	}
	csvLog = rec
	fmt.Fprintf(out, "Writing statistics to %s\n", path)
	return func() { _ = rec.Close() }, nil // close errors at exit have no one to report to
}

// openCSVLog opens path for appending, creating it if needed. The header is
// written only when the file is empty, so restarts keep adding to one file.
//
// A new file is readable by its owner only (0600 before the umask): rows show
// what was queried and when. The mode of an existing file is left alone.
func openCSVLog(path string) (*csvRecorder, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	r := &csvRecorder{f: f}
	if st, err := f.Stat(); err != nil || st.Size() == 0 {
		if err := r.writeRow(csvHeader); err != nil {
			f.Close()
			return nil, err
		}
	}
	return r, nil
}

// writeRow encodes row as CSV and writes it with a single Write. A shared
// csv.Writer would keep the first write error forever (its bufio.Writer does),
// so one failed write, e.g. while Excel locks the file on Windows or the disk
// is briefly full, would stop CSV recording until a restart.
//
// A write that fails after writing part of the row (a full disk) leaves an
// unfinished record, possibly inside a quoted field, that would swallow the
// next rows. Those bytes are cut off the file before anything else is
// written; until that succeeds, rows are refused rather than merged.
func (r *csvRecorder) writeRow(row []string) error {
	if err := r.dropPartial(); err != nil {
		return err
	}
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	_ = w.Write(row) // writes to a bytes.Buffer can't fail
	w.Flush()
	n, err := r.f.Write(buf.Bytes())
	if err != nil && n > 0 {
		r.partial = int64(n)
		err = errors.Join(err, r.dropPartial())
	}
	return err
}

// dropPartial truncates the bytes of a partly written row off the end of the
// file. The file is opened for appending, so they are its last bytes.
func (r *csvRecorder) dropPartial() error {
	if r.partial == 0 {
		return nil
	}
	st, err := r.f.Stat()
	if err == nil {
		err = r.f.Truncate(st.Size() - r.partial)
	}
	if err != nil {
		return fmt.Errorf("removing a partly written row: %w", err)
	}
	r.partial = 0
	return nil
}

// csvText keeps upstream/client text from becoming a spreadsheet formula.
// Inspect past leading whitespace, controls and format characters, but retain
// the original value after the protective apostrophe. CSV quoting alone only
// protects field boundaries, not spreadsheet interpretation.
//
// The same check runs after every ";" in s: Excel in locales whose list
// separator is ";" (Finnish, German, …) splits the comma-separated file at
// semicolons and ignores the quoting, so the text after one starts a new
// cell. Such a part gets an apostrophe after the ";" when it would start a
// formula. Text without ";" is returned without copying when it needs none.
func csvText(s string) string {
	if !utf8.ValidString(s) || startsFormula(s) {
		s = "'" + s
	}
	if !strings.Contains(s, ";") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	first := true
	for part := range strings.SplitSeq(s, ";") { // no slice entry per ";"
		if !first {
			b.WriteByte(';')
			if startsFormula(part) {
				b.WriteByte('\'')
			}
		}
		first = false
		b.WriteString(part)
	}
	return b.String()
}

// maxCSVModelBytes bounds the model name in a CSV row. Real names are far
// shorter, but an upstream can send one of up to maxCaptureBytes, which would
// cost several times its size to encode and fill the disk row by row.
const maxCSVModelBytes = 1 << 10

// csvModel returns the model name s as a CSV cell: cut to maxCSVModelBytes,
// ending in "...", if it is longer, and protected by csvText.
func csvModel(s string) string {
	if len(s) > maxCSVModelBytes {
		cut := maxCSVModelBytes - len("...")
		for i := 1; i < utf8.UTFMax && !utf8.RuneStart(s[cut]); i++ {
			cut-- // keep the last character whole
		}
		s = s[:cut] + "..."
	}
	return csvText(s)
}

// startsFormula reports whether a spreadsheet could read s as a formula: s
// starts with a control character, or with a formula prefix after leading
// whitespace, controls, format characters and double quotes (Excel reads a
// quoted cell "=…" as a formula too).
func startsFormula(s string) bool {
	if first, _ := utf8.DecodeRuneInString(s); unicode.IsControl(first) {
		return true
	}
	trimmed := strings.TrimLeftFunc(s, func(r rune) bool {
		return r == '"' || unicode.IsSpace(r) || unicode.IsControl(r) || unicode.In(r, unicode.Cf)
	})
	first, _ := utf8.DecodeRuneInString(trimmed)
	switch first {
	case '=', '+', '-', '@', '＝', '＋', '－', '＠':
		return true
	}
	return false
}

// record appends q as a row; rows after Close are dropped.
func (r *csvRecorder) record(q queryRecord) error {
	optInt := func(n int) string {
		if n <= 0 {
			return ""
		}
		return strconv.Itoa(n)
	}
	data := q.data
	tps, ttft := "", ""
	if data.TokensPerSecond > 0 {
		tps = strconv.FormatFloat(data.TokensPerSecond, 'f', 2, 64)
	}
	if data.TimeToFirstToken > 0 {
		ttft = strconv.FormatFloat(data.TimeToFirstToken.Seconds(), 'f', 3, 64)
	}
	row := []string{
		q.at.Format("2006-01-02T15:04:05.000Z07:00"), csvText(q.info.method), csvText(q.info.path), strconv.Itoa(q.status), csvModel(data.ModelName),
		optInt(data.PromptTokens), optInt(data.CompletionTokens), optInt(data.TotalTokens),
		tps, strconv.FormatBool(data.TPSEstimated), ttft,
		strconv.FormatFloat(data.Duration.Seconds(), 'f', 3, 64), strconv.FormatBool(q.complete),
		strconv.FormatBool(data.TTFTMeasured),
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil // a request cut off by shutdown finished after Close
	}
	return r.writeRow(row)
}

func (r *csvRecorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	return r.f.Close()
}
