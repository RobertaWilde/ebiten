package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/hajimehoshi/ebiten/v2/bansync"
)

func main() {
	nodes := flag.Int("nodes", 5, "number of game servers")
	bans := flag.Int("bans", 200, "number of bans to propagate")
	seed := flag.Uint64("seed", 82178, "deterministic seed")
	timeout := flag.Duration("timeout", 30*time.Second, "overall simulation timeout")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	report, err := bansync.RunSimulation(ctx, bansync.SimulationConfig{
		Nodes: *nodes,
		Bans:  *bans,
		Seed:  *seed,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "BAN_SYNC_CHECK_FAILED: %v\n", err)
		os.Exit(1)
	}
	benign, malicious := bansync.SimulatedRiskSamples(200_000, 5_000, *seed)
	risk := bansync.EvaluateRisk(bansync.DefaultRiskPolicy(), benign, malicious)

	fmt.Printf("nodes=%d bans=%d\n", report.Nodes, report.Bans)
	fmt.Printf("propagation p50=%s p99=%s max=%s limit=%s\n",
		report.PropagationP50, report.PropagationP99, report.PropagationMax, bansync.PropagationLimit)
	fmt.Printf("sync actual_bytes=%d baseline_bytes=%d ratio=%.6f limit=%.2f\n",
		report.Traffic.ActualBytes, report.Traffic.BaselineBytes, report.OverheadRatio, bansync.SyncOverheadLimit)
	fmt.Printf("risk benign=%d malicious=%d false_positive_rate=%.8f false_discovery_rate=%.8f detection_rate=%.6f limit=%.4f\n",
		risk.BenignSamples, risk.MaliciousSamples,
		risk.FalsePositiveRate, risk.FalseDiscoveryRate, risk.DetectionRate, risk.Limit)
	fmt.Printf("converged=%t admission_denied=%d/%d\n",
		report.Converged, report.AdmissionDenied, report.Nodes*report.Bans)

	if !report.Pass() || !risk.Pass {
		fmt.Fprintln(os.Stderr, "BAN_SYNC_CHECK_FAILED")
		os.Exit(1)
	}
	fmt.Println("BAN_SYNC_CHECK_OK")
}
