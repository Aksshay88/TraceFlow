// Package investigator collects deterministic, source-linked incident evidence.
package investigator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"

	"traceflow/internal/correlation"
	"traceflow/internal/storage"
	"traceflow/internal/storage/duckdb"
	"traceflow/internal/storage/parquet"
	"traceflow/internal/telemetry"
)

const (
	MaxEvidenceItems = 512
	MaxEvidenceBytes = 1 << 20
)

type Log struct {
	EventID string
	TimeNS  int64
	Service string
	Body    string
}

type Bundle struct {
	TraceID  string         `json:"trace_id"`
	Status   string         `json:"status"`
	Services []string       `json:"services"`
	Evidence []EvidenceItem `json:"evidence"`
	Timeline []TimelineItem `json:"timeline"`
}

type EvidenceItem struct {
	EvidenceID  string `json:"evidence_id"`
	Type        string `json:"type"`
	TraceID     string `json:"trace_id"`
	SpanID      string `json:"span_id,omitempty"`
	EventID     string `json:"event_id,omitempty"`
	Service     string `json:"service"`
	TimeNS      int64  `json:"time_unix_nano,omitempty"`
	Observation string `json:"observation"`
}

type TimelineItem struct {
	EvidenceID string `json:"evidence_id"`
	TimeNS     int64  `json:"time_unix_nano"`
	Type       string `json:"type"`
}

type TraceReader interface {
	TraceDetails(context.Context, string) (storage.TraceSummary, []telemetry.Envelope, error)
}

type LogReader interface {
	TraceLogsPage(context.Context, string, string, duckdb.Window, *storage.LogCursor, int) ([]parquet.Row, error)
}

// CollectTrace loads persisted trace data and archived logs before constructing
// the deterministic bundle. The interfaces keep database details out of the
// evidence model and make cancellation available through every read.
func CollectTrace(ctx context.Context, traces TraceReader, logs LogReader, traceID string) (Bundle, error) {
	summary, spans, err := traces.TraceDetails(ctx, traceID)
	if err != nil {
		return Bundle{}, err
	}
	graph, err := correlation.Build(traceID, spans)
	if err != nil {
		return Bundle{}, err
	}
	const padding = int64(5 * 60 * 1e9)
	window := duckdb.Window{StartNS: max(0, summary.StartNS-padding), EndNS: summary.EndNS + min(padding, math.MaxInt64-summary.EndNS)}
	rows, err := logs.TraceLogsPage(ctx, traceID, "", window, nil, MaxEvidenceItems+1)
	if err != nil {
		return Bundle{}, err
	}
	if len(rows) > MaxEvidenceItems {
		return Bundle{}, storage.ErrQueryLimit
	}
	items := make([]Log, 0, len(rows))
	for _, row := range rows {
		var envelope struct {
			Body any `json:"body"`
		}
		if err := json.Unmarshal([]byte(row.EnvelopeJSON), &envelope); err != nil {
			return Bundle{}, fmt.Errorf("decode source log: %w", err)
		}
		body := fmt.Sprint(envelope.Body)
		items = append(items, Log{EventID: row.EventID, TimeNS: row.TimeNS, Service: row.ServiceName, Body: body})
	}
	return Collect(summary, graph, items)
}

func Collect(summary storage.TraceSummary, graph *correlation.Graph, logs []Log) (Bundle, error) {
	if graph == nil || graph.TraceID != summary.TraceID || graph.TraceID == "" {
		return Bundle{}, errors.New("trace summary and graph must identify the same trace")
	}
	bundle := Bundle{TraceID: summary.TraceID, Status: graph.Status, Services: slices.Clone(graph.Services), Evidence: []EvidenceItem{}, Timeline: []TimelineItem{}}
	byID := make(map[string]EvidenceItem)
	spansByID := make(map[string]correlation.Node, len(graph.Spans))
	for _, node := range graph.Spans {
		spansByID[node.SpanID] = node
	}
	for _, node := range graph.Spans {
		if node.Status == "ERROR" || node.StatusMessage != "" {
			observation := node.Status
			if node.StatusMessage != "" {
				observation += ": " + node.StatusMessage
			}
			add(&bundle, byID, "span", node.SpanID, "", node.ServiceName, int64(node.StartTimeUnixNano), observation)
		}
		for _, link := range node.SpanLinks {
			observation := "span link to " + link.TraceID + ":" + link.SpanID
			add(&bundle, byID, "span_link", node.SpanID, "", node.ServiceName, int64(node.StartTimeUnixNano), observation)
		}
		for _, event := range node.Events {
			add(&bundle, byID, "span_event", node.SpanID, "", node.ServiceName, int64(event.TimeUnixNano), event.Name)
		}
	}
	// Preserve the explicit parent chain for failed spans as causal context.
	for _, failed := range graph.Spans {
		if failed.Status != "ERROR" {
			continue
		}
		seenParents := map[string]bool{failed.SpanID: true}
		parentID := failed.ParentSpanID
		for parentID != "" && !seenParents[parentID] {
			seenParents[parentID] = true
			parent, exists := spansByID[parentID]
			if !exists {
				break
			}
			add(&bundle, byID, "parent_span", parent.SpanID, "", parent.ServiceName, int64(parent.StartTimeUnixNano), parent.Operation)
			parentID = parent.ParentSpanID
		}
	}
	for _, warning := range graph.Warnings {
		add(&bundle, byID, "correlation_warning", warning.SpanID, "", serviceForSpan(graph, warning.SpanID), 0,
			fmt.Sprintf("%s: referenced span %s", warning.Code, warning.ReferencedSpanID))
	}
	for _, log := range logs {
		if log.EventID == "" || !telemetry.ValidLogEventID(log.EventID) {
			return Bundle{}, errors.New("log evidence is missing a valid source event ID")
		}
		if log.TimeNS < 0 || log.Service == "" {
			return Bundle{}, errors.New("log evidence has invalid source metadata")
		}
		add(&bundle, byID, "log", "", log.EventID, log.Service, log.TimeNS, log.Body)
	}
	if len(bundle.Evidence) > MaxEvidenceItems {
		return Bundle{}, storage.ErrQueryLimit
	}
	bytes := 0
	for _, item := range bundle.Evidence {
		bytes += len(item.Observation) + len(item.Service) + len(item.EvidenceID) + 128
	}
	if bytes > MaxEvidenceBytes {
		return Bundle{}, storage.ErrQueryLimit
	}
	for _, item := range bundle.Evidence {
		if item.TimeNS > 0 {
			bundle.Timeline = append(bundle.Timeline, TimelineItem{item.EvidenceID, item.TimeNS, item.Type})
		}
	}
	slices.SortFunc(bundle.Timeline, func(a, b TimelineItem) int {
		if a.TimeNS < b.TimeNS {
			return -1
		}
		if a.TimeNS > b.TimeNS {
			return 1
		}
		if a.EvidenceID < b.EvidenceID {
			return -1
		}
		if a.EvidenceID > b.EvidenceID {
			return 1
		}
		return 0
	})
	return bundle, nil
}

func add(bundle *Bundle, seen map[string]EvidenceItem, kind, spanID, eventID, service string, timeNS int64, observation string) {
	source := eventID
	if source == "" {
		source = spanID + ":" + kind + ":" + fmt.Sprint(timeNS) + ":" + observation
	}
	digest := sha256.Sum256([]byte(bundle.TraceID + ":" + kind + ":" + source))
	id := "ev-" + hex.EncodeToString(digest[:8])
	if _, exists := seen[id]; exists {
		return
	}
	item := EvidenceItem{id, kind, bundle.TraceID, spanID, eventID, service, timeNS, observation}
	seen[id] = item
	bundle.Evidence = append(bundle.Evidence, item)
}

func serviceForSpan(graph *correlation.Graph, id string) string {
	for _, span := range graph.Spans {
		if span.SpanID == id {
			return span.ServiceName
		}
	}
	return "unknown"
}
