package bansync

import (
	"context"
	"testing"
	"time"
)

func TestSimulationMeetsAllServiceThresholds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	report, err := RunSimulation(ctx, SimulationConfig{
		Nodes: 5,
		Bans:  120,
		Seed:  82178,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !report.Pass() {
		t.Fatalf("simulation failed: p99=%s max=%s overhead=%.4f converged=%t denied=%d/%d",
			report.PropagationP99, report.PropagationMax, report.OverheadRatio,
			report.Converged, report.AdmissionDenied, report.Nodes*report.Bans)
	}
	if report.PropagationP99 > PropagationLimit {
		t.Fatalf("p99 propagation %s exceeds %s", report.PropagationP99, PropagationLimit)
	}
	if report.PropagationMax > PropagationLimit {
		t.Fatalf("max propagation %s exceeds %s", report.PropagationMax, PropagationLimit)
	}
	if report.OverheadRatio > SyncOverheadLimit {
		t.Fatalf("overhead ratio %.4f exceeds %.2f", report.OverheadRatio, SyncOverheadLimit)
	}
	if !report.Converged {
		t.Fatal("simulation did not converge")
	}
	if report.AdmissionDenied != report.Nodes*report.Bans {
		t.Fatalf("admission denied %d checks, want %d", report.AdmissionDenied, report.Nodes*report.Bans)
	}
}

func TestPercentileNearestRank(t *testing.T) {
	values := []time.Duration{
		5 * time.Millisecond,
		1 * time.Millisecond,
		4 * time.Millisecond,
		2 * time.Millisecond,
		3 * time.Millisecond,
	}
	if got, want := Percentile(values, 0.50), 3*time.Millisecond; got != want {
		t.Fatalf("p50 = %s, want %s", got, want)
	}
	if got, want := Percentile(values, 0.99), 5*time.Millisecond; got != want {
		t.Fatalf("p99 = %s, want %s", got, want)
	}
}
