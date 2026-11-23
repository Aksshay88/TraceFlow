package demo

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"traceflow/internal/demo/paymentpb"
)

const tracerName = "traceflow.demo"

func OrderService(db *pgxpool.Pool, payments paymentpb.PaymentClient, kafka *kgo.Client, logger *slog.Logger) http.Handler {
	return ordersHandler(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		var order Order
		if err := decodeRequest(w, r, &order); err != nil || !validOrder(order) {
			writeReceipt(w, http.StatusBadRequest, receipt(order, "failed", "invalid order"))
			return
		}
		trace.SpanFromContext(ctx).SetAttributes(orderAttributes(order)...)

		dbCtx, cancel := context.WithTimeout(ctx, time.Second)
		dbCtx, dbSpan := otel.Tracer(tracerName).Start(dbCtx, "insert demo order",
			trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String("db.system.name", "postgresql")))
		err := insertOrder(dbCtx, db, order)
		if err != nil {
			markFailure(dbCtx, logger, "database connection or write failed")
		}
		dbSpan.End()
		cancel()
		if err != nil {
			markFailure(ctx, logger, "order storage failed")
			writeReceipt(w, http.StatusServiceUnavailable, receipt(order, "failed", "order storage failed"))
			return
		}

		paymentDeadline := 2 * time.Second
		if order.Scenario == PaymentTimeout {
			paymentDeadline = 500 * time.Millisecond
		}
		paymentCtx, cancel := context.WithTimeout(ctx, paymentDeadline)
		_, err = payments.Charge(paymentCtx, &paymentpb.ChargeRequest{OrderId: order.OrderID, Scenario: order.Scenario})
		cancel()
		if err != nil {
			httpStatus, message := http.StatusBadGateway, "payment service unavailable"
			if status.Code(err) == codes.DeadlineExceeded {
				httpStatus, message = http.StatusGatewayTimeout, "payment deadline exceeded"
			}
			markFailure(ctx, logger, message)
			writeReceipt(w, httpStatus, receipt(order, "failed", message))
			return
		}
		if err := publishOrder(ctx, kafka, order, logger); err != nil {
			markFailure(ctx, logger, "order event could not be published")
			writeReceipt(w, http.StatusServiceUnavailable, receipt(order, "failed", "order event could not be published"))
			return
		}
		logger.InfoContext(ctx, "order accepted")
		writeReceipt(w, http.StatusAccepted, receipt(order, "accepted", ""))
	})
}

func publishOrder(ctx context.Context, kafka *kgo.Client, order Order, logger *slog.Logger) error {
	ctx, span := otel.Tracer(tracerName).Start(ctx, "publish order",
		trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(messagingAttributes("send")...))
	defer span.End()
	span.SetAttributes(orderAttributes(order)...)
	body, err := json.Marshal(order)
	if err != nil {
		return err
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	headers := make([]kgo.RecordHeader, 0, len(carrier))
	for key, value := range carrier {
		headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}

	count := 1
	if order.Scenario == DuplicateEvent {
		count = 2
		span.AddEvent("duplicate delivery injected")
	}
	records := make([]*kgo.Record, 0, count)
	for range count {
		records = append(records, &kgo.Record{Topic: OrderTopic, Key: []byte(order.OrderID), Value: body, Headers: headers})
	}
	publishCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := kafka.ProduceSync(publishCtx, records...).FirstErr(); err != nil {
		markFailure(ctx, logger, "Kafka publish failed")
		return err
	}
	logger.InfoContext(ctx, "order event published", "messages", count)
	return nil
}

func messagingAttributes(operation string) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("messaging.system.name", "kafka"),
		attribute.String("messaging.destination.name", OrderTopic),
		attribute.String("messaging.operation.name", operation),
		attribute.String("messaging.operation.type", operation),
	}
}
