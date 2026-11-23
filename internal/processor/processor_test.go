package processor

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"traceflow/internal/reliability"
	"traceflow/internal/telemetry"
)

func TestCommitFollowsDurableProcessing(t *testing.T) {
	tests := []struct {
		name      string
		malformed bool
		storeErr  error
		dlqErr    error
		commitErr error
		want      []string
		wantErr   error
	}{
		{name: "span persisted", want: []string{"write", "commit"}},
		{name: "malformed record acknowledged by DLQ", malformed: true, want: []string{"dlq", "commit"}},
		{name: "unrepresentable span acknowledged by DLQ", storeErr: reliability.ErrPermanent, want: []string{"write", "dlq", "commit"}},
		{name: "database failure stalls commit", storeErr: errUnavailable, want: []string{"write", "write", "write"}, wantErr: errUnavailable},
		{name: "DLQ failure stalls commit", malformed: true, dlqErr: errUnavailable, want: []string{"dlq", "dlq", "dlq"}, wantErr: errUnavailable},
		{name: "commit retry does not repeat database writes", commitErr: errUnavailable, want: []string{"write", "commit", "commit", "commit"}, wantErr: errUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			record := &kgo.Record{Topic: "telemetry", Partition: 1, Offset: 2}
			if tt.malformed {
				record.Value = []byte("{")
			} else {
				record.Value = validRecord(t)
			}
			var steps []string
			stub := stubOperations{
				store: func() error {
					steps = append(steps, "write")
					return tt.storeErr
				},
				deadLetter: func() error {
					steps = append(steps, "dlq")
					return tt.dlqErr
				},
				commit: func() error {
					steps = append(steps, "commit")
					return tt.commitErr
				},
			}
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			if err := process(t.Context(), stub, stub, stub, logger, record); !errors.Is(err, tt.wantErr) {
				t.Errorf("error = %v, want %v", err, tt.wantErr)
			}
			if !slices.Equal(steps, tt.want) {
				t.Errorf("steps = %v, want %v", steps, tt.want)
			}
		})
	}
}

var errUnavailable = errors.New("dependency unavailable")

type stubOperations struct {
	store, deadLetter, commit func() error
}

func (s stubOperations) Poll(context.Context) (*kgo.Record, error) { panic("unexpected poll") }
func (s stubOperations) AllowRebalance()                           {}
func (s stubOperations) Commit(context.Context, *kgo.Record) error { return s.commit() }
func (s stubOperations) DeadLetter(context.Context, *kgo.Record, string) error {
	return s.deadLetter()
}
func (s stubOperations) SaveSpan(context.Context, telemetry.Envelope, []byte, int32, int64) error {
	return s.store()
}

func validRecord(t *testing.T) []byte {
	t.Helper()
	traceID, spanID := strings.Repeat("01", 16), strings.Repeat("02", 8)
	raw, err := json.Marshal(telemetry.Envelope{
		SchemaVersion: telemetry.SchemaVersion, SignalType: telemetry.SignalSpan, ServiceName: "checkout",
		TraceID: traceID, SpanID: spanID, EventID: traceID + ":" + spanID,
		Span: &telemetry.Span{Operation: "checkout", Status: "OK", StartTimeUnixNano: 1, EndTimeUnixNano: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
