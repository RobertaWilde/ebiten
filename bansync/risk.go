package bansync

import (
	"fmt"
	"math"
	"time"
)

// Assess combines independent signal kinds. Repeated reports of the same kind
// are collapsed to the strongest report so that a client cannot turn one weak
// detector into enough corroboration for an automatic ban.
func (p RiskPolicy) Assess(signals []Signal) Assessment {
	policy := p.normalized()
	strongest := make(map[SignalKind]float64)
	for _, signal := range signals {
		if signal.Kind == "" {
			continue
		}
		confidence := clampConfidence(signal.Confidence)
		if confidence > strongest[signal.Kind] {
			strongest[signal.Kind] = confidence
		}
	}

	assessment := Assessment{
		Contributions:      make(map[SignalKind]float64, len(strongest)),
		RequiredConfidence: policy.MinConfidence,
		RequiredSignals:    policy.MinIndependentSignals,
		IndependentSignals: len(strongest),
	}
	survival := 1.0
	for kind, confidence := range strongest {
		assessment.Contributions[kind] = confidence
		survival *= 1 - confidence
	}
	assessment.Confidence = 1 - survival
	if assessment.IndependentSignals == 0 {
		assessment.Confidence = 0
	}

	switch {
	case assessment.IndependentSignals >= policy.MinIndependentSignals &&
		assessment.Confidence >= policy.MinConfidence:
		assessment.Decision = RiskBan
		assessment.Reasons = append(assessment.Reasons,
			fmt.Sprintf("%d independent signals reached confidence %.6f", assessment.IndependentSignals, assessment.Confidence))
	case assessment.Confidence >= policy.ReviewConfidence:
		assessment.Decision = RiskReview
		assessment.Reasons = append(assessment.Reasons,
			fmt.Sprintf("confidence %.6f needs human review", assessment.Confidence))
	default:
		assessment.Decision = RiskAllow
		assessment.Reasons = append(assessment.Reasons,
			fmt.Sprintf("confidence %.6f and %d independent signals are below the automatic-ban floor",
				assessment.Confidence, assessment.IndependentSignals))
	}
	return assessment
}

// EvaluateRisk measures a policy on labeled samples and enforces both the
// false-positive rate over benign players and the false-discovery rate over
// all automatic bans. A sample is the complete signal set for one player.
func EvaluateRisk(policy RiskPolicy, benign, malicious [][]Signal) RiskEvaluation {
	policy = policy.normalized()
	report := RiskEvaluation{
		BenignSamples:    len(benign),
		MaliciousSamples: len(malicious),
		Limit:            policy.MaxFalsePositiveRate,
	}
	for _, signals := range benign {
		if policy.Assess(signals).Decision == RiskBan {
			report.FalsePositives++
		}
	}
	for _, signals := range malicious {
		if policy.Assess(signals).Decision == RiskBan {
			report.TruePositives++
		} else {
			report.FalseNegatives++
		}
	}
	if report.BenignSamples > 0 {
		report.FalsePositiveRate = float64(report.FalsePositives) / float64(report.BenignSamples)
	}
	if report.TruePositives+report.FalseNegatives > 0 {
		report.DetectionRate = float64(report.TruePositives) / float64(report.TruePositives+report.FalseNegatives)
	}
	if report.TruePositives+report.FalsePositives > 0 {
		report.FalseDiscoveryRate = float64(report.FalsePositives) / float64(report.TruePositives+report.FalsePositives)
	}
	report.Pass = report.FalsePositiveRate <= policy.MaxFalsePositiveRate &&
		report.FalseDiscoveryRate <= policy.MaxFalsePositiveRate
	return report
}

// SimulatedRiskSamples builds a deterministic labeled sample set for
// acceptance testing. Benign players can emit weak, uncorrelated signals;
// malicious players emit strong evidence from three independent detectors.
func SimulatedRiskSamples(benignCount, maliciousCount int, seed uint64) (benign, malicious [][]Signal) {
	if benignCount < 0 {
		benignCount = 0
	}
	if maliciousCount < 0 {
		maliciousCount = 0
	}
	kinds := []SignalKind{
		SignalCheatSignature,
		SignalReplayMismatch,
		SignalImpossibleInput,
		SignalClientTamper,
	}
	state := seed
	next := func() float64 {
		// xorshift64* keeps the test deterministic without a global RNG.
		state ^= state >> 12
		state ^= state << 25
		state ^= state >> 27
		value := state * 2685821657736338717
		return float64(value>>11) / float64(uint64(1)<<53)
	}
	benign = make([][]Signal, 0, benignCount)
	for i := 0; i < benignCount; i++ {
		var signals []Signal
		for _, kind := range kinds {
			if next() < 0.02 {
				signals = append(signals, Signal{
					Kind:       kind,
					Confidence: 0.80,
					ObservedAt: time.Unix(0, 0),
				})
			}
		}
		benign = append(benign, signals)
	}
	malicious = make([][]Signal, 0, maliciousCount)
	for i := 0; i < maliciousCount; i++ {
		malicious = append(malicious, []Signal{
			{Kind: SignalCheatSignature, Confidence: 0.96, ObservedAt: time.Unix(0, 0)},
			{Kind: SignalReplayMismatch, Confidence: 0.96, ObservedAt: time.Unix(0, 0)},
			{Kind: SignalImpossibleInput, Confidence: 0.96, ObservedAt: time.Unix(0, 0)},
		})
	}
	return benign, malicious
}

// ShouldBan is a convenience wrapper for callers that only need the final
// automatic-ban decision.
func (p RiskPolicy) ShouldBan(signals []Signal) bool {
	return p.Assess(signals).Decision == RiskBan
}

// Confidence returns the combined confidence of a signal set.
func (p RiskPolicy) Confidence(signals []Signal) float64 {
	return p.Assess(signals).Confidence
}

// ClampConfidence exposes the same normalization used by the policy.
func ClampConfidence(confidence float64) float64 {
	return clampConfidence(confidence)
}

// IsFinite reports whether a policy value is usable without NaN/Inf.
func (p RiskPolicy) IsFinite() bool {
	return !math.IsNaN(p.MinConfidence) && !math.IsInf(p.MinConfidence, 0) &&
		!math.IsNaN(p.ReviewConfidence) && !math.IsInf(p.ReviewConfidence, 0) &&
		!math.IsNaN(p.MaxFalsePositiveRate) && !math.IsInf(p.MaxFalsePositiveRate, 0)
}
