package demo

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"traceflow/internal/demo/paymentpb"
)

type PaymentService struct {
	paymentpb.UnimplementedPaymentServer
	Log *slog.Logger
}

func (p PaymentService) Charge(ctx context.Context, req *paymentpb.ChargeRequest) (*paymentpb.ChargeResponse, error) {
	if !validOrderID(req.GetOrderId()) || !validScenario(req.GetScenario()) {
		return nil, status.Error(codes.InvalidArgument, "invalid payment request")
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("demo.order.id", req.GetOrderId()), attribute.String("demo.scenario", req.GetScenario()))
	switch req.GetScenario() {
	case PaymentTimeout:
		if err := wait(ctx, 3*time.Second); err != nil {
			markFailure(ctx, p.Log, "payment deadline exceeded")
			return nil, status.FromContextError(err).Err()
		}
		markFailure(ctx, p.Log, "payment deadline exceeded")
		return nil, status.Error(codes.DeadlineExceeded, "payment deadline exceeded")
	case PaymentUnavailable:
		markFailure(ctx, p.Log, "payment service unavailable")
		return nil, status.Error(codes.Unavailable, "payment service unavailable")
	default:
		p.Log.InfoContext(ctx, "payment approved")
		return &paymentpb.ChargeResponse{}, nil
	}
}
