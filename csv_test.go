package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func readCSV(t *testing.T, path string) [][]string {
	t.Helper()
	rows, err := tryReadCSV(path)
	if err != nil {
		t.Fatal(err)
	}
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
			if err := rec.record(queryRecord{at: now, info: info, status: 200, data: d, complete: d.TotalTokens > 0}); err != nil {
				t.Fatal(err)
			}
		}
		if err := rec.Close(); err != nil {
			t.Fatal(err)
		}
		if err := rec.record(queryRecord{at: now, info: info, status: 200, data: sparse, complete: true}); err != nil {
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
		if err := rec.record(queryRecord{at: time.Now(), info: info, status: 200, data: MetricsData{ModelName: tt.raw}, complete: true}); err != nil {
			t.Fatal(err)
		}
	}
	rows := readCSV(t, path)
	for i, tt := range values {
		// method, path and model
		checkRow(t, rows[i+1], map[int]string{1: tt.want, 2: tt.want, 4: tt.want})
	}
}

// checkRow checks the cells of a CSV row given by column index.
func checkRow(t *testing.T, row []string, want map[int]string) {
	t.Helper()
	for column, w := range want {
		if column >= len(row) || row[column] != w {
			t.Errorf("row %q: column %d, want %q", row, column, w)
		}
	}
}

func TestProxyCSVNeutralizesModelAliases(t *testing.T) {
	for _, field := range []string{"model", "model_instance_id"} {
		t.Run(field, func(t *testing.T) { checkProxyCSVModel(t, field, " \t=1+1", "' \t=1+1") })
	}
}

// A long model name is cut in the CSV only: the client gets it whole.
func TestProxyCSVCutsLongModel(t *testing.T) {
	model := "=" + strings.Repeat("a;", maxCSVModelBytes)
	checkProxyCSVModel(t, "model", model, "'"+model[:maxCSVModelBytes-3]+"...")
}

// checkProxyCSVModel sends a response with model in field through the proxy
// and checks that the client gets it unchanged and the CSV model cell is want.
func checkProxyCSVModel(t *testing.T, field, model, want string) {
	t.Helper()
	body, err := json.Marshal(map[string]string{field: model})
	if err != nil {
		t.Fatal(err)
	}
	target := startUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	}))
	srv, _ := startProxy(t, target)
	path := useCSVLog(t)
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
	if got := rows[1][4]; got != want {
		t.Errorf("model cell = %q, want %q", got, want)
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
	path := useCSVLog(t)

	postAndDrain(t, srv.URL+"/v1/models")
	postAndDrain(t, srv.URL+"/v1/chat/completions")
	// QueryCount can advance before the CSV row is flushed.
	rows := waitForCSVRows(t, path, 2)
	if len(rows) != 2 {
		t.Fatalf("want header + 1 query row (models request not written), got %q", rows)
	}
	// Non-streamed OpenAI response without a reported rate: TPS is estimated.
	checkRow(t, rows[1], map[int]string{
		2: "/v1/chat/completions", 4: "qwen2.5-7b-instruct", 7: "30", 9: "true", 12: "true",
	})
}

// csvText runs on three cells of every recorded query; text without ";"
// that needs no protection must not be copied.
func TestCSVTextCleanTextNotCopied(t *testing.T) {
	if allocs := testing.AllocsPerRun(100, func() { _ = csvText("/v1/chat/completions") }); allocs != 0 {
		t.Errorf("csvText allocated %v times for text with nothing to protect", allocs)
	}
}

// A model name is cut to maxCSVModelBytes between characters, before the
// guards are added.
func TestCSVModelLength(t *testing.T) {
	const kept = maxCSVModelBytes - 3
	for name, tt := range map[string]struct{ model, want string }{
		"at the limit":       {strings.Repeat("a", maxCSVModelBytes), strings.Repeat("a", maxCSVModelBytes)},
		"over the limit":     {strings.Repeat("a", maxCSVModelBytes+1), strings.Repeat("a", kept) + "..."},
		"cut in a character": {strings.Repeat("a", kept-2) + "👩👩", strings.Repeat("a", kept-2) + "..."},
		"invalid UTF-8":      {strings.Repeat("\x80", maxCSVModelBytes+1), "'" + strings.Repeat("\x80", kept-3) + "..."},
		"formula":            {"=" + strings.Repeat("a", maxCSVModelBytes), "'=" + strings.Repeat("a", kept-1) + "..."},
	} {
		if got := csvModel(tt.model); got != tt.want {
			t.Errorf("%s: csvModel = %d bytes ending in %q, want %d ending in %q",
				name, len(got), got[len(got)-8:], len(tt.want), tt.want[len(tt.want)-8:])
		}
	}
}

// An upstream's model name full of ";" must not multiply memory use or fill
// the disk: strings.Split took 16 bytes for each ";".
func TestCSVSemicolonDenseModelBounded(t *testing.T) {
	f := &fakeCSVFile{}
	rec := &csvRecorder{f: f}
	model := strings.Repeat(";", maxCaptureBytes-100)
	var errs []error
	if alloc := allocatedDuring(func() { errs = recordModels(rec, model) }); alloc > 1<<20 {
		t.Errorf("recording a %d-byte model name allocated %d bytes", len(model), alloc)
	}
	if errs[0] != nil || f.Len() > 2*maxCSVModelBytes {
		t.Errorf("record = %v, wrote %d bytes, want a short row", errs[0], f.Len())
	}
	// csvText on its own, as for a path: about one copy of the text.
	if alloc := allocatedDuring(func() { _ = csvText(model) }); alloc > 2*maxCaptureBytes {
		t.Errorf("csvText allocated %d bytes for %d bytes of text", alloc, len(model))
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
		errs = append(errs, rec.record(queryRecord{at: now, info: info, status: 200, data: MetricsData{ModelName: m}, complete: true}))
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
	logs := captureOut(t)
	csvLog = nil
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

// Without --csv nothing is opened or announced.
func TestSetupCSVLogWithoutPath(t *testing.T) {
	logs := captureOut(t)
	csvLog = nil
	closeCSV, err := setupCSVLog("")
	if err != nil {
		t.Fatal(err)
	}
	closeCSV()
	if csvLog != nil || logs.String() != "" {
		t.Errorf("setupCSVLog(\"\"): csvLog %v, output %q; want nothing opened", csvLog, logs)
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
	if perm := filePerm(t, newPath); perm&0o077 != 0 {
		t.Errorf("new CSV file: mode %v, want no group or other access", perm)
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
	if perm := filePerm(t, oldPath); perm != 0o644 {
		t.Errorf("existing CSV file: mode %v, want 0644 kept", perm)
	}
}

// filePerm returns the permission bits of the file at path.
func filePerm(t *testing.T, path string) os.FileMode {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return st.Mode().Perm()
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
