package investigator

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestOllamaFallback(t *testing.T) {
	for _, tc := range []struct {
		name, response string
		want           int
	}{
		{"valid", `{"done": true, "response": "{\"selection\": \"ev-good\"}"}`, 1},
		{"invalid reference", `{"done": true, "response": "{\"selection\": \"ev-fake\"}"}`, 0},
		{"inconclusive", `{"done": true, "response": "{\"selection\": \"inconclusive\"}"}`, 0},
		{"malformed", `{"done":true,"response":"not JSON"}`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				if strings.Contains(string(raw), "private-token") || r.URL.Path != "/api/generate" {
					t.Error("invalid provider request")
				}
				_, _ = io.WriteString(w, tc.response)
			}))
			defer server.Close()
			provider, err := NewOllama(server.URL, "local")
			if err != nil {
				t.Fatal(err)
			}
			bundle := Bundle{Evidence: []EvidenceItem{{EvidenceID: "ev-good", Type: "span", Service: "private-token", Observation: "ERROR: context deadline exceeded"}}}
			if got := len(Generate(t.Context(), bundle, provider).Hypotheses); got != tc.want {
				t.Fatalf("hypotheses = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestOllamaHonorsDeadline(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { time.Sleep(100 * time.Millisecond) }))
	defer s.Close()
	p, err := NewOllama(s.URL, "local")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err := p.Hypotheses(ctx, Bundle{Evidence: []EvidenceItem{{Type: "span", EvidenceID: "ev-good", Observation: "ERROR: context deadline exceeded"}}}); err == nil {
		t.Fatal("expected deadline")
	}
}
