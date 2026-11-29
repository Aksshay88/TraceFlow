package investigator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var errNoCandidates = errors.New("no supported failure classifications")

type Provider interface {
	Hypotheses(context.Context, Bundle) ([]Hypothesis, error)
}

type Ollama struct {
	endpoint string
	model    string
	client   http.Client
}

func NewOllama(base, model string) (*Ollama, error) {
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || model == "" {
		return nil, errors.New("invalid Ollama URL or model")
	}
	return &Ollama{endpoint: u.JoinPath("api", "generate").String(), model: model, client: http.Client{
		Timeout: 4 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (o *Ollama) Hypotheses(ctx context.Context, bundle Bundle) ([]Hypothesis, error) {
	// Send only generated IDs and fixed classifications. Telemetry text and
	// attributes may contain credentials or instructions.
	candidates := make(map[string]string)
	choices := []string{"inconclusive"}
	for _, item := range bundle.Evidence {
		if item.Type != "span" {
			continue
		}
		var candidate string
		switch strings.ToLower(item.Observation) {
		case "error: payment deadline exceeded", "error: context deadline exceeded":
			candidate = "A deadline may have interrupted the operation."
		case "error: payment service unavailable", "error: unavailable":
			candidate = "An unavailable dependency may have interrupted the operation."
		default:
			continue
		}
		candidates[item.EvidenceID] = candidate
		choices = append(choices, item.EvidenceID)
	}
	if len(candidates) == 0 {
		return nil, errNoCandidates
	}
	data, err := json.Marshal(candidates)
	if err != nil {
		return nil, err
	}
	format := map[string]any{"type": "object", "required": []string{"selection"}, "additionalProperties": false,
		"properties": map[string]any{"selection": map[string]any{"type": "string", "enum": choices}}}
	payload, err := json.Marshal(map[string]any{
		"model": o.model, "stream": false, "format": format, "options": map[string]any{"temperature": 0, "num_predict": 64},
		"prompt": "Select one evidence ID from the supplied candidate explanations, or inconclusive. Reply as a JSON object with a selection string. " + string(data),
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := o.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, errors.New("Ollama returned an error")
	}
	var result struct {
		Response string
		Done     bool
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 65536)).Decode(&result); err != nil || !result.Done {
		return nil, errors.New("invalid Ollama response")
	}
	var output struct {
		Selection string `json:"selection"`
	}
	d := json.NewDecoder(bytes.NewBufferString(result.Response))
	d.DisallowUnknownFields()
	if err := d.Decode(&output); err != nil || d.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid model selection")
	}
	if output.Selection == "inconclusive" {
		return nil, nil
	}
	description, ok := candidates[output.Selection]
	if !ok {
		return nil, errors.New("unknown model evidence selection")
	}
	return []Hypothesis{{Description: description, Confidence: "low", EvidenceIDs: []string{output.Selection}}}, nil
}

func Generate(ctx context.Context, bundle Bundle, provider Provider) Report {
	report := Fallback(bundle)
	if provider == nil {
		return report
	}
	hypotheses, err := provider.Hypotheses(ctx, bundle)
	if errors.Is(err, errNoCandidates) {
		return report
	}
	if err == nil && len(hypotheses) == 0 {
		report.Limitations = append(report.Limitations, "Ollama returned no hypotheses for the available evidence.")
		return report
	}
	if err == nil {
		candidate := report
		candidate.Hypotheses = hypotheses
		if ValidateReport(candidate, bundle) == nil {
			return candidate
		}
	}
	report.Limitations = append(report.Limitations, "Ollama supplied no usable hypotheses.")
	return report
}
