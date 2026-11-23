// Package correlation reconstructs trace graphs from persisted OTLP spans.
package correlation

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"traceflow/internal/telemetry"
)

var (
	ErrInvalidTraceID = errors.New("invalid trace ID")
	ErrTraceNotFound  = errors.New("trace has no persisted spans")
)

// SpanReader retrieves the current spans for a single trace.
type SpanReader interface {
	SpansByTraceID(context.Context, string) ([]telemetry.Envelope, error)
}

type Graph struct {
	TraceID     string          `json:"trace_id"`
	Status      string          `json:"status"`
	Services    []string        `json:"services"`
	Spans       []Node          `json:"spans"`
	RootSpanIDs []string        `json:"root_span_ids"`
	Links       []Link          `json:"links"`
	Timeline    []TimelineEvent `json:"timeline"`
	Warnings    []Warning       `json:"warnings"`
}

type Node struct {
	telemetry.Envelope
	ChildSpanIDs []string `json:"child_span_ids"`
}

type Link struct {
	SourceSpanID  string             `json:"source_span_id"`
	Target        telemetry.SpanLink `json:"target"`
	TargetInGraph bool               `json:"target_in_graph"`
}

type TimelineEvent struct {
	SpanID string `json:"span_id"`
	telemetry.SpanEvent
}

type Warning struct {
	Code             string `json:"code"`
	SpanID           string `json:"span_id"`
	ReferencedSpanID string `json:"referenced_span_id"`
}

const (
	MissingParent     = "missing_parent"
	MissingLinkTarget = "missing_link_target"
	ParentCycle       = "parent_cycle"
)

// Load reconstructs a trace graph from the rows visible to the reader.
func Load(ctx context.Context, reader SpanReader, traceID string) (*Graph, error) {
	if !telemetry.ValidTraceID(traceID) {
		return nil, ErrInvalidTraceID
	}
	spans, err := reader.SpansByTraceID(ctx, traceID)
	if err != nil {
		return nil, fmt.Errorf("load trace spans: %w", err)
	}
	return Build(traceID, spans)
}

// Build reconstructs explicit parent-child edges and span links. Results are
// independent of span arrival order and preserve the original span envelopes.
func Build(traceID string, spans []telemetry.Envelope) (*Graph, error) {
	if !telemetry.ValidTraceID(traceID) {
		return nil, ErrInvalidTraceID
	}
	if len(spans) == 0 {
		return nil, ErrTraceNotFound
	}
	graph := &Graph{
		TraceID: traceID, Status: "UNSET", Services: []string{},
		Spans: make([]Node, 0, len(spans)), RootSpanIDs: []string{},
		Links: []Link{}, Timeline: []TimelineEvent{}, Warnings: []Warning{},
	}
	for _, span := range spans {
		if span.TraceID != traceID || span.SignalType != telemetry.SignalSpan || span.Span == nil || span.Log != nil || span.SpanID == "" {
			return nil, errors.New("trace contains an invalid span envelope")
		}
		graph.Spans = append(graph.Spans, Node{Envelope: span, ChildSpanIDs: []string{}})
	}
	slices.SortFunc(graph.Spans, func(a, b Node) int {
		if byTime := cmp.Compare(a.StartTimeUnixNano, b.StartTimeUnixNano); byTime != 0 {
			return byTime
		}
		return cmp.Compare(a.SpanID, b.SpanID)
	})

	byID := make(map[string]int, len(spans))
	services := make(map[string]struct{})
	for i, node := range graph.Spans {
		if _, duplicate := byID[node.SpanID]; duplicate {
			return nil, fmt.Errorf("trace contains duplicate span ID %s", node.SpanID)
		}
		byID[node.SpanID] = i
		if _, seen := services[node.ServiceName]; !seen {
			services[node.ServiceName] = struct{}{}
			graph.Services = append(graph.Services, node.ServiceName)
		}
		if node.Status == "ERROR" || (graph.Status == "UNSET" && node.Status == "OK") {
			graph.Status = node.Status
		}
		for _, event := range node.Events {
			graph.Timeline = append(graph.Timeline, TimelineEvent{SpanID: node.SpanID, SpanEvent: event})
		}
	}
	slices.Sort(graph.Services)
	slices.SortStableFunc(graph.Timeline, func(a, b TimelineEvent) int {
		if byTime := cmp.Compare(a.TimeUnixNano, b.TimeUnixNano); byTime != 0 {
			return byTime
		}
		return cmp.Compare(a.SpanID, b.SpanID)
	})

	graph.connectParents(byID)
	for _, node := range graph.Spans {
		for _, link := range node.SpanLinks {
			_, found := byID[link.SpanID]
			sameTrace := link.TraceID == traceID
			graph.Links = append(graph.Links, Link{
				SourceSpanID: node.SpanID, Target: link, TargetInGraph: sameTrace && found,
			})
			if sameTrace && !found {
				graph.Warnings = append(graph.Warnings, Warning{MissingLinkTarget, node.SpanID, link.SpanID})
			}
		}
	}
	return graph, nil
}

func (g *Graph) connectParents(byID map[string]int) {
	parents := make([]int, len(g.Spans))
	for i, node := range g.Spans {
		parents[i] = -1
		if node.ParentSpanID == "" {
			g.RootSpanIDs = append(g.RootSpanIDs, node.SpanID)
		} else if parent, exists := byID[node.ParentSpanID]; exists {
			parents[i] = parent
		} else {
			g.Warnings = append(g.Warnings, Warning{MissingParent, node.SpanID, node.ParentSpanID})
		}
	}
	g.breakParentCycles(parents)
	for child, parent := range parents {
		if parent >= 0 {
			g.Spans[parent].ChildSpanIDs = append(g.Spans[parent].ChildSpanIDs, g.Spans[child].SpanID)
		}
	}
}

// Parent IDs form a graph with at most one outgoing parent edge per span.
// Walking each path iteratively visits each span once and detects a cycle
// when it reaches a span already on the current path.
func (g *Graph) breakParentCycles(parents []int) {
	const (
		unvisited = iota
		visiting
		done
	)
	state := make([]uint8, len(parents))
	for i := range parents {
		end := i
		for end >= 0 && state[end] == unvisited {
			state[end] = visiting
			end = parents[end]
		}
		cycle := end >= 0 && state[end] == visiting
		for node := i; node >= 0 && state[node] == visiting; node = parents[node] {
			state[node] = done
		}
		if cycle {
			node := g.Spans[end]
			g.Warnings = append(g.Warnings, Warning{ParentCycle, node.SpanID, node.ParentSpanID})
			parents[end] = -1
		}
	}
}
