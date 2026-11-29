package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"
	"testing"
	"time"
	"traceflow/internal/correlation"

	"traceflow/internal/demo"
	"traceflow/internal/investigator"
)

func TestDemoScenarios(t *testing.T) {
	gateway, api := os.Getenv("TRACEFLOW_INTEGRATION_DEMO"), os.Getenv("TRACEFLOW_INTEGRATION_QUERY_API")
	if gateway == "" || api == "" {
		t.Skip("run make test-demo against the Compose stack")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	var receipt demo.Receipt
	if err := demoRequest(ctx, http.MethodPost, gateway+"/orders", map[string]any{
		"scenario": "payment-timeout", "quantity": 1,
	}, http.StatusGatewayTimeout, &receipt); err != nil {
		t.Fatal(err)
	}
	var logs struct {
		Items []struct {
			EventID string `json:"event_id"`
		}
	}
	waitFor(t, ctx, func() error {
		if err := demoRequest(ctx, http.MethodGet, api+"/api/v1/traces/"+receipt.TraceID+"/logs", nil, 200, &logs); err != nil {
			return err
		}
		if len(logs.Items) == 0 {
			return fmt.Errorf("waiting for archived timeout logs")
		}
		return nil
	})
	var created, loaded investigator.Investigation
	if err := demoRequest(ctx, http.MethodPost, api+"/api/v1/incidents", map[string]string{"trace_id": receipt.TraceID}, 201, &created); err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || created.TraceID != receipt.TraceID || len(created.Report.Observations) == 0 {
		t.Fatal("investigation missing timeout observations")
	}
	if err := investigator.ValidateReport(created.Report, created.Evidence); err != nil {
		t.Fatal(err)
	}
	if err := demoRequest(ctx, http.MethodGet, api+"/api/v1/incidents/"+created.ID, nil, 200, &loaded); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(created, loaded) {
		t.Fatal("stored investigation differs from the created report")
	}

	dsn := os.Getenv("TRACEFLOW_INTEGRATION_POSTGRES")
	if dsn == "" {
		t.Fatal("TRACEFLOW_INTEGRATION_POSTGRES is required for demo verification")
	}
	db, err := pgxpool.New(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	scenarios := []struct {
		name            string
		status          int
		event, recovery string
		accepted        bool
	}{
		{"success", 202, "", "", true},
		{"payment-unavailable", 502, "payment service unavailable", "", false},
		{"database-failure", 503, "database connection or write failed", "", false},
		{"duplicate-event", 202, "duplicate order ignored", "", true},
		{"worker-crash", 202, "inventory worker crash injected", "inventory resumed after crash", true},
		{"delayed-processing", 202, "inventory processing delayed", "", true},
	}
	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			var order demo.Receipt
			if err := demoRequest(ctx, http.MethodPost, gateway+"/orders", map[string]any{
				"scenario": scenario.name, "quantity": 1,
			}, scenario.status, &order); err != nil {
				t.Fatal(err)
			}
			waitFor(t, ctx, func() error {
				var detail struct{ Graph correlation.Graph }
				if err := demoRequest(ctx, http.MethodGet, api+"/api/v1/traces/"+order.TraceID, nil, 200, &detail); err != nil {
					return err
				}
				g := detail.Graph
				if !scenario.accepted && g.Status != "ERROR" {
					return fmt.Errorf("waiting for error span")
				}
				if scenario.accepted && (len(g.Links) < 2 || len(g.Warnings) != 0) {
					return fmt.Errorf("waiting for both async links")
				}
				for _, name := range []string{scenario.event, scenario.recovery} {
					if name != "" && !slices.ContainsFunc(g.Timeline, func(item correlation.TimelineEvent) bool { return item.Name == name }) {
						return fmt.Errorf("waiting for %s", name)
					}
				}
				if scenario.name == "success" && g.Status == "ERROR" {
					return fmt.Errorf("successful order has an error span")
				}
				var effects int
				if err := db.QueryRow(ctx, "SELECT count(*) FROM traceflow_demo.order_effects WHERE order_id=$1", order.OrderID).Scan(&effects); err != nil {
					return err
				}
				want := 0
				if scenario.accepted {
					want = 2
				}
				if effects != want {
					return fmt.Errorf("stored worker effects: got %d, want %d", effects, want)
				}
				return nil
			})
		})
	}
}

func demoRequest(ctx context.Context, method, url string, input any, want int, result any) error {
	var body io.Reader
	if input != nil {
		raw, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != want {
		body, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return fmt.Errorf("%s %s returned %d, want %d: %s", method, url, res.StatusCode, want, body)
	}
	return json.NewDecoder(res.Body).Decode(result)
}
