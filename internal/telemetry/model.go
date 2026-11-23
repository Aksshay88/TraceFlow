// Package telemetry validates and normalizes incoming OTLP records.
package telemetry

const (
	SchemaVersion = 1
	SignalSpan    = "span"
	SignalLog     = "log"
)

// Envelope is the versioned JSON record published to Kafka. Exactly one of
// Span and Log is populated. Its fields are inlined in the JSON object.
type Envelope struct {
	SchemaVersion                  int            `json:"schema_version"`
	EventID                        string         `json:"event_id"`
	SignalType                     string         `json:"signal_type"`
	ServiceName                    string         `json:"service_name"`
	TraceID                        string         `json:"trace_id,omitempty"`
	SpanID                         string         `json:"span_id,omitempty"`
	Flags                          uint32         `json:"flags,omitempty"`
	Attributes                     map[string]any `json:"attributes,omitempty"`
	DroppedAttributesCount         uint32         `json:"dropped_attributes_count,omitempty"`
	ResourceAttributes             map[string]any `json:"resource_attributes,omitempty"`
	ResourceDroppedAttributesCount uint32         `json:"resource_dropped_attributes_count,omitempty"`
	ResourceSchemaURL              string         `json:"resource_schema_url,omitempty"`
	ResourceEntityRefs             []EntityRef    `json:"resource_entity_refs,omitempty"`
	Scope                          *Scope         `json:"scope,omitempty"`
	*Span
	*Log
}

type EntityRef struct {
	SchemaURL       string   `json:"schema_url,omitempty"`
	Type            string   `json:"type"`
	IDKeys          []string `json:"id_keys,omitempty"`
	DescriptionKeys []string `json:"description_keys,omitempty"`
}

type Scope struct {
	Name                   string         `json:"name,omitempty"`
	Version                string         `json:"version,omitempty"`
	Attributes             map[string]any `json:"attributes,omitempty"`
	DroppedAttributesCount uint32         `json:"dropped_attributes_count,omitempty"`
	SchemaURL              string         `json:"schema_url,omitempty"`
}

type Span struct {
	ParentSpanID       string      `json:"parent_span_id,omitempty"`
	Operation          string      `json:"operation"`
	Kind               string      `json:"kind"`
	TraceState         string      `json:"trace_state,omitempty"`
	StartTimeUnixNano  uint64      `json:"start_time_unix_nano"`
	EndTimeUnixNano    uint64      `json:"end_time_unix_nano"`
	Status             string      `json:"status"`
	StatusMessage      string      `json:"status_message,omitempty"`
	Events             []SpanEvent `json:"events,omitempty"`
	DroppedEventsCount uint32      `json:"dropped_events_count,omitempty"`
	SpanLinks          []SpanLink  `json:"span_links,omitempty"`
	DroppedLinksCount  uint32      `json:"dropped_links_count,omitempty"`
}

type SpanEvent struct {
	Name                   string         `json:"name"`
	TimeUnixNano           uint64         `json:"time_unix_nano"`
	Attributes             map[string]any `json:"attributes,omitempty"`
	DroppedAttributesCount uint32         `json:"dropped_attributes_count,omitempty"`
}

type SpanLink struct {
	TraceID                string         `json:"trace_id"`
	SpanID                 string         `json:"span_id"`
	TraceState             string         `json:"trace_state,omitempty"`
	Flags                  uint32         `json:"flags,omitempty"`
	Attributes             map[string]any `json:"attributes,omitempty"`
	DroppedAttributesCount uint32         `json:"dropped_attributes_count,omitempty"`
}

type Log struct {
	TimeUnixNano         uint64 `json:"time_unix_nano"`
	ObservedTimeUnixNano uint64 `json:"observed_time_unix_nano"`
	SeverityNumber       int32  `json:"severity_number,omitempty"`
	SeverityText         string `json:"severity_text,omitempty"`
	EventName            string `json:"event_name,omitempty"`
	Body                 any    `json:"body,omitempty"`
}

// Record is a validated Kafka key and serialized telemetry envelope.
type Record struct {
	Key   string
	Value []byte
}
