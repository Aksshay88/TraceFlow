package investigator

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

type Finding struct {
	Description string   `json:"description"`
	EvidenceIDs []string `json:"evidence_ids"`
}

type Hypothesis struct {
	Description string   `json:"description"`
	Confidence  string   `json:"confidence"`
	EvidenceIDs []string `json:"evidence_ids"`
}

type Report struct {
	Title              string         `json:"title"`
	Summary            string         `json:"summary"`
	Observations       []Finding      `json:"observations"`
	Hypotheses         []Hypothesis   `json:"hypotheses"`
	Timeline           []TimelineItem `json:"timeline"`
	RecommendedActions []string       `json:"recommended_actions"`
	Limitations        []string       `json:"limitations"`
}

type Investigation struct {
	ID       string `json:"id"`
	TraceID  string `json:"trace_id"`
	Status   string `json:"status"`
	Evidence Bundle `json:"evidence"`
	Report   Report `json:"report"`
}

// Fallback creates a deterministic report using only collected evidence.
func Fallback(bundle Bundle) Report {
	report := Report{Title: "Trace investigation", Summary: "No error evidence was found in the collected trace.",
		Observations: []Finding{}, Hypotheses: []Hypothesis{}, Timeline: slices.Clone(bundle.Timeline),
		RecommendedActions: []string{}, Limitations: []string{}}
	failed := make([]EvidenceItem, 0)
	for _, item := range bundle.Evidence {
		if item.Type == "span" && strings.HasPrefix(item.Observation, "ERROR") {
			failed = append(failed, item)
		}
	}
	if len(failed) > 0 {
		report.Title = "Trace contains failed spans"
		report.Summary = fmt.Sprintf("Observed %d failed span(s) in trace %s.", len(failed), bundle.TraceID)
		for _, item := range failed {
			report.Observations = append(report.Observations, Finding{Description: item.Observation, EvidenceIDs: []string{item.EvidenceID}})
		}
		report.Limitations = append(report.Limitations, "The deterministic fallback reports observed telemetry and does not confirm a root cause.")
	} else if len(bundle.Evidence) == 0 {
		report.Limitations = append(report.Limitations, "No evidence items were available for this trace.")
	}
	return report
}

func ValidateReport(report Report, bundle Bundle) error {
	if strings.TrimSpace(report.Title) == "" || strings.TrimSpace(report.Summary) == "" {
		return errors.New("report title and summary are required")
	}
	known := make(map[string]struct{}, len(bundle.Evidence))
	for _, item := range bundle.Evidence {
		if item.EvidenceID == "" {
			return errors.New("evidence item has empty ID")
		}
		known[item.EvidenceID] = struct{}{}
	}
	check := func(ids []string) error {
		if len(ids) == 0 {
			return errors.New("findings must reference evidence")
		}
		for _, id := range ids {
			if _, ok := known[id]; !ok {
				return fmt.Errorf("unknown evidence ID %q", id)
			}
		}
		return nil
	}
	for _, finding := range report.Observations {
		if strings.TrimSpace(finding.Description) == "" {
			return errors.New("observation description is required")
		}
		if err := check(finding.EvidenceIDs); err != nil {
			return err
		}
	}
	for _, hypothesis := range report.Hypotheses {
		if strings.TrimSpace(hypothesis.Description) == "" {
			return errors.New("hypothesis description is required")
		}
		switch hypothesis.Confidence {
		case "low", "medium", "high":
		default:
			return errors.New("hypothesis confidence must be low, medium, or high")
		}
		if err := check(hypothesis.EvidenceIDs); err != nil {
			return err
		}
	}
	timeline := make(map[TimelineItem]bool, len(bundle.Timeline))
	for _, item := range bundle.Timeline {
		timeline[item] = true
	}
	for _, item := range report.Timeline {
		if !timeline[item] {
			return errors.New("report timeline entry does not match collected evidence")
		}
	}
	return nil
}
