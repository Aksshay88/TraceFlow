package demo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"traceflow/internal/kafka"
)

var ErrInjectedCrash = errors.New("injected inventory worker crash")

func RunWorker(ctx context.Context, name string, consumer *kafka.Consumer, db *pgxpool.Pool, telemetry *Instrumentation) error {
	for ctx.Err() == nil {
		record, err := consumer.Poll(ctx)
		if err == nil && record != nil {
			attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
			err = processOrder(attempt, name, record, db, telemetry)
			if err == nil {
				err = consumer.Commit(attempt, record)
			}
			cancel()
		}
		consumer.AllowRebalance()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func processOrder(ctx context.Context, worker string, record *kgo.Record, db *pgxpool.Pool, telemetry *Instrumentation) error {
	var order Order
	if json.Unmarshal(record.Value, &order) != nil || !validOrder(order) {
		return errors.New("invalid Kafka order event")
	}
	carrier := propagation.MapCarrier{}
	for _, header := range record.Headers {
		carrier.Set(header.Key, string(header.Value))
	}
	parent := otel.GetTextMapPropagator().Extract(ctx, carrier)
	if !trace.SpanContextFromContext(parent).IsValid() {
		return errors.New("Kafka order has no valid trace context")
	}
	delay := worker == "inventory" && order.Scenario == DelayedProcessing
	if delay {
		if err := wait(parent, 650*time.Millisecond); err != nil {
			return err
		}
	}
	ctx, span := otel.Tracer(tracerName).Start(parent, worker+" process order",
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithLinks(trace.LinkFromContext(parent)),
		trace.WithAttributes(messagingAttributes("process")...))
	defer span.End()
	span.SetAttributes(orderAttributes(order)...)
	span.SetAttributes(attribute.Int64("messaging.kafka.offset", record.Offset),
		attribute.Int("messaging.destination.partition.id", int(record.Partition)))
	if delay {
		span.SetAttributes(attribute.Int("demo.delay_ms", 650))
		span.AddEvent("inventory processing delayed")
		telemetry.Log.InfoContext(ctx, "inventory processing delayed")
	}
	if worker == "inventory" && order.Scenario == WorkerCrash {
		tag, err := db.Exec(ctx, "INSERT INTO traceflow_demo.inventory_crashes (order_id) VALUES ($1) ON CONFLICT DO NOTHING", order.OrderID)
		if err != nil {
			markFailure(ctx, telemetry.Log, "worker crash marker failed")
			return err
		}
		if tag.RowsAffected() == 1 {
			markFailure(ctx, telemetry.Log, "inventory worker crash injected")
			return ErrInjectedCrash
		}
		span.AddEvent("inventory resumed after crash")
		telemetry.Log.InfoContext(ctx, "inventory resumed after crash")
	}
	tag, err := db.Exec(ctx, `INSERT INTO traceflow_demo.order_effects (worker, order_id, quantity)
        VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, worker, order.OrderID, order.Quantity)
	if err != nil {
		markFailure(ctx, telemetry.Log, "worker database write failed")
		return fmt.Errorf("%s order effect: %w", worker, err)
	}
	if tag.RowsAffected() == 0 {
		span.AddEvent("duplicate order ignored")
		telemetry.Log.InfoContext(ctx, "duplicate order ignored")
		return nil
	}
	if worker == "inventory" {
		telemetry.Log.InfoContext(ctx, "inventory reserved")
	} else {
		telemetry.Log.InfoContext(ctx, "notification delivered")
	}
	return nil
}
