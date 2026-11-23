// Package demo provides the instrumented order-processing example.
package demo

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	Success            = "success"
	PaymentTimeout     = "payment-timeout"
	PaymentUnavailable = "payment-unavailable"
	DuplicateEvent     = "duplicate-event"
	WorkerCrash        = "worker-crash"
	DatabaseFailure    = "database-failure"
	DelayedProcessing  = "delayed-processing"
	OrderTopic         = "traceflow.demo.orders.v1"
	TraceHeader        = "X-Trace-ID"
)

type Order struct {
	OrderID  string `json:"order_id"`
	Scenario string `json:"scenario"`
	Quantity int    `json:"quantity"`
}

type Receipt struct {
	OrderID  string `json:"order_id,omitempty"`
	TraceID  string `json:"trace_id,omitempty"`
	Scenario string `json:"scenario,omitempty"`
	Status   string `json:"status"`
	Error    string `json:"error,omitempty"`
}

func validScenario(scenario string) bool {
	switch scenario {
	case Success, PaymentTimeout, PaymentUnavailable, DuplicateEvent, WorkerCrash, DatabaseFailure, DelayedProcessing:
		return true
	default:
		return false
	}
}

func validOrderID(id string) bool {
	decoded, err := hex.DecodeString(id)
	return err == nil && len(decoded) == 16 && hex.EncodeToString(decoded) == id
}

func validOrder(order Order) bool {
	return validOrderID(order.OrderID) && validScenario(order.Scenario) && order.Quantity >= 1 && order.Quantity <= 100
}

func newOrderID() string {
	var raw [16]byte
	rand.Read(raw[:])
	return hex.EncodeToString(raw[:])
}

func orderAttributes(order Order) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("demo.order.id", order.OrderID),
		attribute.String("demo.scenario", order.Scenario),
		attribute.Int("demo.quantity", order.Quantity),
	}
}

func markFailure(ctx context.Context, logger *slog.Logger, message string) {
	span := trace.SpanFromContext(ctx)
	span.SetStatus(codes.Error, message)
	span.AddEvent(message)
	logger.ErrorContext(ctx, message)
}

func decodeRequest(w http.ResponseWriter, r *http.Request, target any) error {
	reader := http.MaxBytesReader(w, r.Body, 4096)
	defer reader.Close()
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("expected a single JSON object")
	}
	return nil
}

func writeReceipt(w http.ResponseWriter, status int, receipt Receipt) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(receipt)
}

func receipt(order Order, status, reason string) Receipt {
	return Receipt{OrderID: order.OrderID, Scenario: order.Scenario, Status: status, Error: reason}
}

func wait(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
