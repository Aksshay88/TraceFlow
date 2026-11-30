package demo

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/trace"
)

func Gateway(orderURL string, logger *slog.Logger) http.Handler {
	client := &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport), Timeout: 6 * time.Second}
	return ordersHandler(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		span := trace.SpanFromContext(ctx)
		traceID := span.SpanContext().TraceID().String()
		w.Header().Set(TraceHeader, traceID)
		var input struct {
			Scenario string `json:"scenario"`
			Quantity int    `json:"quantity"`
		}
		if err := decodeRequest(w, r, &input); err != nil || !validScenario(input.Scenario) ||
			input.Quantity < 1 || input.Quantity > 100 {
			writeReceipt(w, http.StatusBadRequest, Receipt{
				TraceID: traceID, Status: "failed", Error: "scenario must be supported and quantity must be between 1 and 100",
			})
			return
		}
		order := Order{OrderID: newOrderID(), Scenario: input.Scenario, Quantity: input.Quantity}
		span.SetAttributes(orderAttributes(order)...)
		body, err := json.Marshal(order)
		if err != nil {
			writeReceipt(w, http.StatusInternalServerError, receipt(order, "failed", "could not encode order"))
			return
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, orderURL, bytes.NewReader(body))
		if err != nil {
			markFailure(ctx, logger, "order service URL invalid")
			writeReceipt(w, http.StatusBadGateway, receipt(order, "failed", "order service unavailable"))
			return
		}
		request.Header.Set("Content-Type", "application/json")
		response, err := client.Do(request)
		if err != nil {
			markFailure(ctx, logger, "order service unavailable")
			result := receipt(order, "failed", "order service unavailable")
			result.TraceID = traceID
			writeReceipt(w, http.StatusBadGateway, result)
			return
		}
		defer response.Body.Close()
		var result Receipt
		if err := json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&result); err != nil || result.OrderID != order.OrderID {
			markFailure(ctx, logger, "invalid order service response")
			result = receipt(order, "failed", "invalid order service response")
			result.TraceID = traceID
			writeReceipt(w, http.StatusBadGateway, result)
			return
		}
		result.TraceID = traceID
		if response.StatusCode >= 500 {
			markFailure(ctx, logger, "order request failed")
		} else {
			logger.InfoContext(ctx, "order service responded", "http.status_code", response.StatusCode)
		}
		writeReceipt(w, response.StatusCode, result)
	})
}
