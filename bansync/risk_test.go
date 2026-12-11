package bansync

import "testing"

func TestRiskRequiresIndependentCorroboration(t *testing.T) {
	policy := DefaultRiskPolicy()

	one := []Signal{{Kind: SignalCheatSignature, Confidence: 0.999}}
	if got := policy.Assess(one).Decision; got != RiskReview {
		t.Fatalf("single strong signal decision = %s, want review", got)
	}

	duplicates := []Signal{
		{Kind: SignalCheatSignature, Confidence: 0.99},
		{Kind: SignalCheatSignature, Confidence: 0.99},
		{Kind: SignalCheatSignature, Confidence: 0.99},
	}
	assessment := policy.Assess(duplicates)
	if assessment.IndependentSignals != 1 {
		t.Fatalf("duplicate reports counted as %d independent signals, want 1", assessment.IndependentSignals)
	}
	if assessment.Decision == RiskBan {
		t.Fatal("duplicate reports triggered an automatic ban")
	}

	independent := []Signal{
		{Kind: SignalCheatSignature, Confidence: 0.96},
		{Kind: SignalReplayMismatch, Confidence: 0.96},
		{Kind: SignalImpossibleInput, Confidence: 0.96},
	}
	assessment = policy.Assess(independent)
	if assessment.Decision != RiskBan {
		t.Fatalf("three independent signals decision = %s, want ban (confidence %.6f)", assessment.Decision, assessment.Confidence)
	}
}

func TestFalsePositiveRateBelowThreshold(t *testing.T) {
	policy := DefaultRiskPolicy()
	benign, malicious := SimulatedRiskSamples(200_000, 5_000, 82178)
	evaluation := EvaluateRisk(policy, benign, malicious)
	if !evaluation.Pass {
		t.Fatalf("risk evaluation failed: FPR=%.6f FDR=%.6f detection=%.6f limit=%.6f",
			evaluation.FalsePositiveRate, evaluation.FalseDiscoveryRate,
			evaluation.DetectionRate, evaluation.Limit)
	}
	if evaluation.FalsePositiveRate >= FalsePositiveRateLimit {
		t.Fatalf("false-positive rate %.8f is not below %.8f", evaluation.FalsePositiveRate, FalsePositiveRateLimit)
	}
	if evaluation.FalseDiscoveryRate >= FalsePositiveRateLimit {
		t.Fatalf("false-discovery rate %.8f is not below %.8f", evaluation.FalseDiscoveryRate, FalsePositiveRateLimit)
	}
	if evaluation.DetectionRate < 0.99 {
		t.Fatalf("detection rate %.6f is too low", evaluation.DetectionRate)
	}
}

func TestWeakEvidenceDoesNotCreateBan(t *testing.T) {
	policy := DefaultRiskPolicy()
	weak := []Signal{
		{Kind: SignalBehaviorAnomaly, Confidence: 0.30},
		{Kind: SignalManualReport, Confidence: 0.25},
	}
	if got := policy.Assess(weak).Decision; got != RiskAllow {
		t.Fatalf("weak evidence decision = %s, want allow", got)
	}
}
