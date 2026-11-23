package telemetry

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
)

// NormalizeTraces validates a complete export before any records are published.
func NormalizeTraces(groups []*trace.ResourceSpans) ([]Record, error) {
	var batch normalizedBatch
	for _, group := range groups {
		base, err := resourceEnvelope(group.GetResource(), group.GetSchemaUrl())
		if err != nil {
			return nil, err
		}
		for _, scoped := range group.GetScopeSpans() {
			base.Scope, err = scopeMetadata(scoped.GetScope(), scoped.GetSchemaUrl())
			if err != nil {
				return nil, err
			}
			for _, span := range scoped.GetSpans() {
				if err := batch.room(); err != nil {
					return nil, err
				}
				event, err := normalizeSpan(base, span)
				if err == nil {
					err = batch.add(event)
				}
				if err != nil {
					return nil, fmt.Errorf("span %d: %w", len(batch.records), err)
				}
			}
		}
	}
	return batch.records, nil
}

// NormalizeLogs validates a complete export before any records are published.
func NormalizeLogs(groups []*logs.ResourceLogs) ([]Record, error) {
	var batch normalizedBatch
	for _, group := range groups {
		base, err := resourceEnvelope(group.GetResource(), group.GetSchemaUrl())
		if err != nil {
			return nil, err
		}
		for _, scoped := range group.GetScopeLogs() {
			base.Scope, err = scopeMetadata(scoped.GetScope(), scoped.GetSchemaUrl())
			if err != nil {
				return nil, err
			}
			for _, log := range scoped.GetLogRecords() {
				if err := batch.room(); err != nil {
					return nil, err
				}
				event, err := normalizeLog(base, log)
				if err == nil {
					err = batch.add(event)
				}
				if err != nil {
					return nil, fmt.Errorf("log %d: %w", len(batch.records), err)
				}
			}
		}
	}
	return batch.records, nil
}

type normalizedBatch struct {
	records []Record
	bytes   int
}

func (b *normalizedBatch) room() error {
	return limit("records per export", len(b.records)+1, MaxRecordsPerBatch)
}

func (b *normalizedBatch) add(event Envelope) error {
	encoded, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode telemetry: %w", err)
	}
	if err := limit("encoded record bytes", len(encoded), MaxRecordBytes); err != nil {
		return err
	}
	if err := limit("encoded export bytes", b.bytes+len(encoded), MaxBatchBytes); err != nil {
		return err
	}
	key := event.TraceID
	if key == "" {
		key = event.ServiceName
	}
	b.records = append(b.records, Record{Key: key, Value: encoded})
	b.bytes += len(encoded)
	return nil
}

func resourceEnvelope(res *resource.Resource, schemaURL string) (Envelope, error) {
	attrs, err := attributes(res.GetAttributes(), 0)
	if err != nil {
		return Envelope{}, fmt.Errorf("resource attributes: %w", err)
	}
	name := "unknown_service"
	if value, exists := attrs["service.name"]; exists {
		service, ok := value.(string)
		if !ok || strings.TrimSpace(service) == "" {
			return Envelope{}, errors.New("service.name must be a nonempty string")
		}
		if err := limit("service.name bytes", len(service), maxServiceNameSize); err != nil {
			return Envelope{}, err
		}
		name = service
	}
	refs := res.GetEntityRefs()
	if err := limit("resource entity references", len(refs), maxCollectionSize); err != nil {
		return Envelope{}, err
	}
	entities := make([]EntityRef, 0, len(refs))
	for _, ref := range refs {
		entities = append(entities, EntityRef{
			SchemaURL: ref.GetSchemaUrl(), Type: ref.GetType(),
			IDKeys: ref.GetIdKeys(), DescriptionKeys: ref.GetDescriptionKeys(),
		})
	}
	return Envelope{
		SchemaVersion: SchemaVersion, ServiceName: name, ResourceAttributes: attrs,
		ResourceSchemaURL: schemaURL, ResourceDroppedAttributesCount: res.GetDroppedAttributesCount(),
		ResourceEntityRefs: entities,
	}, nil
}

func scopeMetadata(scope *common.InstrumentationScope, schemaURL string) (*Scope, error) {
	if scope == nil && schemaURL == "" {
		return nil, nil
	}
	attrs, err := attributes(scope.GetAttributes(), 0)
	if err != nil {
		return nil, fmt.Errorf("scope attributes: %w", err)
	}
	return &Scope{
		Name: scope.GetName(), Version: scope.GetVersion(), Attributes: attrs,
		DroppedAttributesCount: scope.GetDroppedAttributesCount(), SchemaURL: schemaURL,
	}, nil
}

func normalizeSpan(base Envelope, span *trace.Span) (Envelope, error) {
	traceID, err := identifier("trace_id", span.GetTraceId(), 16, false)
	if err != nil {
		return Envelope{}, err
	}
	spanID, err := identifier("span_id", span.GetSpanId(), 8, false)
	if err != nil {
		return Envelope{}, err
	}
	parentID, err := identifier("parent_span_id", span.GetParentSpanId(), 8, true)
	if err != nil {
		return Envelope{}, err
	}
	start, end := span.GetStartTimeUnixNano(), span.GetEndTimeUnixNano()
	if start == 0 || end < start {
		return Envelope{}, errors.New("span timestamps require a nonzero start and an end at or after the start")
	}
	if strings.TrimSpace(span.GetName()) == "" {
		return Envelope{}, errors.New("span name is required")
	}
	attrs, err := attributes(span.GetAttributes(), 0)
	if err != nil {
		return Envelope{}, err
	}
	events, err := normalizeEvents(span.GetEvents())
	if err != nil {
		return Envelope{}, err
	}
	links, err := normalizeLinks(span.GetLinks())
	if err != nil {
		return Envelope{}, err
	}
	status := span.GetStatus()
	base.TraceID, base.SpanID, base.EventID = traceID, spanID, traceID+":"+spanID
	base.SignalType, base.Flags = SignalSpan, span.GetFlags()
	base.Attributes, base.DroppedAttributesCount = attrs, span.GetDroppedAttributesCount()
	base.Span = &Span{
		ParentSpanID: parentID, Operation: span.GetName(), Kind: strings.TrimPrefix(span.GetKind().String(), "SPAN_KIND_"),
		TraceState: span.GetTraceState(), StartTimeUnixNano: start, EndTimeUnixNano: end,
		Status: strings.TrimPrefix(status.GetCode().String(), "STATUS_CODE_"), StatusMessage: status.GetMessage(),
		Events: events, DroppedEventsCount: span.GetDroppedEventsCount(),
		SpanLinks: links, DroppedLinksCount: span.GetDroppedLinksCount(),
	}
	return base, nil
}

func normalizeEvents(input []*trace.Span_Event) ([]SpanEvent, error) {
	if err := limit("span events", len(input), maxCollectionSize); err != nil {
		return nil, err
	}
	events := make([]SpanEvent, 0, len(input))
	for _, event := range input {
		if event.GetTimeUnixNano() == 0 || strings.TrimSpace(event.GetName()) == "" {
			return nil, errors.New("span event requires a name and nonzero timestamp")
		}
		attrs, err := attributes(event.GetAttributes(), 0)
		if err != nil {
			return nil, fmt.Errorf("span event attributes: %w", err)
		}
		events = append(events, SpanEvent{
			Name: event.GetName(), TimeUnixNano: event.GetTimeUnixNano(), Attributes: attrs,
			DroppedAttributesCount: event.GetDroppedAttributesCount(),
		})
	}
	return events, nil
}

func normalizeLinks(input []*trace.Span_Link) ([]SpanLink, error) {
	if err := limit("span links", len(input), maxCollectionSize); err != nil {
		return nil, err
	}
	links := make([]SpanLink, 0, len(input))
	for _, link := range input {
		traceID, err := identifier("link trace_id", link.GetTraceId(), 16, false)
		if err != nil {
			return nil, err
		}
		spanID, err := identifier("link span_id", link.GetSpanId(), 8, false)
		if err != nil {
			return nil, err
		}
		attrs, err := attributes(link.GetAttributes(), 0)
		if err != nil {
			return nil, fmt.Errorf("span link attributes: %w", err)
		}
		links = append(links, SpanLink{
			TraceID: traceID, SpanID: spanID, TraceState: link.GetTraceState(), Flags: link.GetFlags(),
			Attributes: attrs, DroppedAttributesCount: link.GetDroppedAttributesCount(),
		})
	}
	return links, nil
}

func normalizeLog(base Envelope, log *logs.LogRecord) (Envelope, error) {
	if log == nil {
		return Envelope{}, errors.New("log record is empty")
	}
	traceID, err := identifier("trace_id", log.GetTraceId(), 16, true)
	if err != nil {
		return Envelope{}, err
	}
	spanID, err := identifier("span_id", log.GetSpanId(), 8, true)
	if err != nil {
		return Envelope{}, err
	}
	if traceID == "" && spanID != "" {
		return Envelope{}, errors.New("log span_id requires a trace_id")
	}
	attrs, err := attributes(log.GetAttributes(), 0)
	if err != nil {
		return Envelope{}, err
	}
	body, err := anyValue(log.GetBody(), 0)
	if err != nil {
		return Envelope{}, fmt.Errorf("log body: %w", err)
	}
	base.TraceID, base.SpanID, base.SignalType = traceID, spanID, SignalLog
	base.Flags = log.GetFlags()
	base.Attributes, base.DroppedAttributesCount = attrs, log.GetDroppedAttributesCount()
	base.Log = &Log{
		TimeUnixNano: log.GetTimeUnixNano(), ObservedTimeUnixNano: log.GetObservedTimeUnixNano(),
		SeverityNumber: int32(log.GetSeverityNumber()), SeverityText: log.GetSeverityText(),
		EventName: log.GetEventName(), Body: body,
	}

	// A source timestamp is stable across collectors with different observation times.
	identity := base
	logIdentity := *base.Log
	if logIdentity.TimeUnixNano != 0 {
		logIdentity.ObservedTimeUnixNano = 0
	}
	identity.Log = &logIdentity
	encoded, err := json.Marshal(identity)
	if err != nil {
		return Envelope{}, fmt.Errorf("encode log identity: %w", err)
	}
	digest := sha256.Sum256(encoded)
	base.EventID = "log:" + hex.EncodeToString(digest[:])
	return base, nil
}

func anyValue(input *common.AnyValue, depth int) (any, error) {
	if err := limit("value nesting depth", depth, maxValueDepth); err != nil {
		return nil, err
	}
	switch value := input.GetValue().(type) {
	case nil:
		return nil, nil
	case *common.AnyValue_StringValue:
		return value.StringValue, nil
	case *common.AnyValue_BoolValue:
		return value.BoolValue, nil
	case *common.AnyValue_IntValue:
		return value.IntValue, nil
	case *common.AnyValue_DoubleValue:
		number := value.DoubleValue
		formatted := strconv.FormatFloat(number, 'g', -1, 64)
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return map[string]string{"double_value": formatted}, nil
		}
		if !strings.ContainsAny(formatted, ".eE") {
			formatted += ".0"
		}
		return json.Number(formatted), nil
	case *common.AnyValue_BytesValue:
		return map[string][]byte{"bytes_value": value.BytesValue}, nil
	case *common.AnyValue_KvlistValue:
		return attributes(value.KvlistValue.GetValues(), depth+1)
	case *common.AnyValue_ArrayValue:
		items := value.ArrayValue.GetValues()
		if err := limit("array entries", len(items), maxCollectionSize); err != nil {
			return nil, err
		}
		result := make([]any, 0, len(items))
		for _, item := range items {
			normalized, err := anyValue(item, depth+1)
			if err != nil {
				return nil, err
			}
			result = append(result, normalized)
		}
		return result, nil
	default:
		return nil, errors.New("unsupported OTLP attribute value")
	}
}
