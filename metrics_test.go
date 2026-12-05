package main

import (
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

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
		line := formatMetricsLine(queryRecord{at: time.Now(), info: info, status: 200, data: MetricsData{TokensPerSecond: 40, TPSEstimated: tt.est}, complete: true}, snap)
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
		if line := formatMetricsLine(queryRecord{at: time.Now(), info: info, status: 200, data: tt.data, complete: true}, snap); !strings.Contains(line, tt.want) {
			t.Errorf("%+v: line %q does not contain %q", tt.data, line, tt.want)
		}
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
