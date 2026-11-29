package investigator

import "testing"

func TestFallbackAndEvidenceValidation(t *testing.T) {
	bundle := Bundle{TraceID: "01010101010101010101010101010101", Evidence: []EvidenceItem{{EvidenceID: "ev-source", Type: "span", Observation: "ERROR: timeout"}}}
	report := Fallback(bundle)
	if len(report.Observations) != 1 || len(report.Hypotheses) != 0 || ValidateReport(report, bundle) != nil {
		t.Fatalf("fallback=%+v", report)
	}
	report.Hypotheses = append(report.Hypotheses, Hypothesis{Description: "possible timeout", Confidence: "medium", EvidenceIDs: []string{"ev-missing"}})
	if ValidateReport(report, bundle) == nil {
		t.Fatal("accepted unknown evidence")
	}
	report.Hypotheses[0].EvidenceIDs = []string{"ev-source"}
	if err := ValidateReport(report, bundle); err != nil {
		t.Fatal(err)
	}
}
