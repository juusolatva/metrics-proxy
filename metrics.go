package main

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

// Metrics stores collected metrics
type Metrics struct {
	TotalTokens   int64 // cumulative over all queries; int64 so it can't overflow on 32-bit builds
	QueryCount    int
	TotalDuration time.Duration // summed over all queries, for the average
	// History holds the tokens/s of the latest metrics.history_points
	// queries (0 if not known), oldest first.
	History []float64
	mu      sync.Mutex
}

// metricsSnapshot is a consistent copy of the aggregate metrics taken while
// recording a query, so it can be displayed without holding metrics.mu.
type metricsSnapshot struct {
	QueryCount      int
	TotalTokens     int64 // cumulative over all queries
	AvgTimePerQuery time.Duration
	AvgTokensPerSec float64 // over History, ignoring queries without a rate
}

// updateGlobalMetrics updates the global metrics store and returns a snapshot
// of the aggregates including this query.
func updateGlobalMetrics(data MetricsData) metricsSnapshot {
	metrics.mu.Lock()
	defer metrics.mu.Unlock()

	metrics.QueryCount++
	metrics.TotalTokens += int64(data.TotalTokens)
	metrics.TotalDuration += data.Duration

	// Keep only the last N rates
	metrics.History = append(metrics.History, data.TokensPerSecond)
	if len(metrics.History) > cfg.Metrics.HistoryPoints {
		metrics.History = metrics.History[len(metrics.History)-cfg.Metrics.HistoryPoints:]
	}

	var tpsSum float64
	var tpsCount int
	for _, tps := range metrics.History {
		if tps > 0 {
			tpsSum += tps
			tpsCount++
		}
	}

	snap := metricsSnapshot{
		QueryCount:      metrics.QueryCount,
		TotalTokens:     metrics.TotalTokens,
		AvgTimePerQuery: metrics.TotalDuration / time.Duration(metrics.QueryCount),
	}
	if tpsCount > 0 {
		snap.AvgTokensPerSec = tpsSum / float64(tpsCount)
	}
	return snap
}

// displayMetrics shows the metrics of a query and the aggregates in the terminal
func displayMetrics(q queryRecord, snap metricsSnapshot) {
	fmt.Fprintln(out, formatMetricsLine(q, snap))
}

func formatMetricsLine(q queryRecord, snap metricsSnapshot) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[%s] #%d %s %s %d",
		q.at.Format("15:04:05"), snap.QueryCount, q.info.method, escapeControls(q.info.path), q.status)
	writeQueryMetrics(&b, q.data)
	writeAggregates(&b, snap)
	if !q.complete {
		b.WriteString(" | incomplete")
	}
	return b.String()
}

// writeQueryMetrics writes the metrics of one query: those it reported or
// that were derived, then its duration.
func writeQueryMetrics(b *strings.Builder, data MetricsData) {
	if data.ModelName != "" {
		fmt.Fprintf(b, " | Model: %s", escapeTruncated(data.ModelName, 30))
	}
	if data.PromptTokens > 0 || data.CompletionTokens > 0 {
		fmt.Fprintf(b, " | Tokens: %d in / %d out", data.PromptTokens, data.CompletionTokens)
	} else if data.TotalTokens > 0 {
		fmt.Fprintf(b, " | Tokens: %d", data.TotalTokens)
	}
	if data.TokensPerSecond > 0 {
		fmt.Fprintf(b, " | TPS: %.2f", data.TokensPerSecond)
		if data.TPSEstimated {
			b.WriteString(" (est.)")
		}
	}
	if data.TimeToFirstToken > 0 {
		fmt.Fprintf(b, " | TTFT: %.2fs", data.TimeToFirstToken.Seconds())
	}
	fmt.Fprintf(b, " | Time: %.2fs", data.Duration.Seconds())
}

// writeAggregates writes the averages and the token total over all queries.
func writeAggregates(b *strings.Builder, snap metricsSnapshot) {
	fmt.Fprintf(b, " | Avg: %.2fs", snap.AvgTimePerQuery.Seconds())
	if snap.AvgTokensPerSec > 0 {
		fmt.Fprintf(b, " @ %.2f tok/s", snap.AvgTokensPerSec)
	}
	fmt.Fprintf(b, " | Total tokens: %d", snap.TotalTokens)
}
