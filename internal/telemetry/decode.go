package telemetry

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
)

// Decode validates a normalized Kafka envelope before persistence.
func Decode(raw []byte) (Envelope, error) {
	if err := limit("encoded record bytes", len(raw), MaxRecordBytes); err != nil {
		return Envelope{}, err
	}
	var event Envelope
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&event); err != nil || decoder.Decode(new(any)) != io.EOF {
		return Envelope{}, errors.New("invalid telemetry JSON envelope")
	}
	if event.SchemaVersion != SchemaVersion {
		return Envelope{}, fmt.Errorf("unsupported telemetry schema version %d", event.SchemaVersion)
	}
	if strings.TrimSpace(event.ServiceName) == "" || len(event.ServiceName) > maxServiceNameSize {
		return Envelope{}, errors.New("invalid service_name")
	}
	switch event.SignalType {
	case SignalSpan:
		if err := validateSpanEnvelope(event); err != nil {
			return Envelope{}, err
		}
	case SignalLog:
		if err := validateLogEnvelope(event); err != nil {
			return Envelope{}, err
		}
	default:
		return Envelope{}, errors.New("unsupported telemetry signal")
	}
	return event, nil
}

func validateSpanEnvelope(event Envelope) error {
	if event.Span == nil || event.Log != nil {
		return errors.New("invalid span envelope fields")
	}
	if !validHexID(event.TraceID, 16) || !validHexID(event.SpanID, 8) ||
		(event.ParentSpanID != "" && !validHexID(event.ParentSpanID, 8)) {
		return errors.New("invalid span trace, span, or parent identifier")
	}
	if event.EventID != event.TraceID+":"+event.SpanID {
		return errors.New("invalid span event identity")
	}
	if strings.TrimSpace(event.Operation) == "" || strings.TrimSpace(event.Status) == "" {
		return errors.New("span operation and status are required")
	}
	if event.StartTimeUnixNano == 0 || event.EndTimeUnixNano < event.StartTimeUnixNano || event.EndTimeUnixNano > math.MaxInt64 {
		return errors.New("span timestamps must fit PostgreSQL BIGINT and be in order")
	}
	for _, link := range event.SpanLinks {
		if !validHexID(link.TraceID, 16) || !validHexID(link.SpanID, 8) {
			return errors.New("invalid span link identifier")
		}
	}
	return nil
}

func validateLogEnvelope(event Envelope) error {
	if event.Log == nil || event.Span != nil {
		return errors.New("invalid log envelope fields")
	}
	if (event.TraceID != "" && !validHexID(event.TraceID, 16)) ||
		(event.SpanID != "" && (event.TraceID == "" || !validHexID(event.SpanID, 8))) {
		return errors.New("invalid log trace or span identifier")
	}
	digest, ok := strings.CutPrefix(event.EventID, "log:")
	if !ok || len(digest) != 64 {
		return errors.New("invalid log event identity")
	}
	raw, err := hex.DecodeString(digest)
	if err != nil || hex.EncodeToString(raw) != digest {
		return errors.New("invalid log event identity")
	}
	return nil
}

func validHexID(value string, size int) bool {
	if len(value) != 2*size {
		return false
	}
	raw, err := hex.DecodeString(value)
	if err != nil {
		return false
	}
	id, err := identifier("identifier", raw, size, false)
	return err == nil && id == value
}
