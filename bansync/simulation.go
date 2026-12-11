package bansync

import (
	"context"
	"fmt"
	"time"
)

// SimulationConfig controls the deterministic acceptance workload.
type SimulationConfig struct {
	Nodes int
	Bans  int
	Seed  uint64
}

func DefaultSimulationConfig() SimulationConfig {
	return SimulationConfig{
		Nodes: 5,
		Bans:  200,
		Seed:  82178,
	}
}

func (c SimulationConfig) normalized() SimulationConfig {
	defaults := DefaultSimulationConfig()
	if c.Nodes <= 0 {
		c.Nodes = defaults.Nodes
	}
	if c.Bans <= 0 {
		c.Bans = defaults.Bans
	}
	if c.Seed == 0 {
		c.Seed = defaults.Seed
	}
	return c
}

// SimulationReport is the evidence produced by RunSimulation.
type SimulationReport struct {
	Nodes           int
	Bans            int
	PropagationP50  time.Duration
	PropagationP99  time.Duration
	PropagationMax  time.Duration
	OverheadRatio   float64
	Traffic         TrafficStats
	Converged       bool
	AdmissionDenied int
}

// RunSimulation issues a deterministic sequence of bans from different nodes,
// verifies that every node rejects the player, and checks the propagation and
// traffic budgets. It intentionally does not hide failures behind the CLI.
func RunSimulation(ctx context.Context, cfg SimulationConfig) (*SimulationReport, error) {
	cfg = cfg.normalized()
	clusterCfg := DefaultClusterConfig()
	clusterCfg.LinkLatency = DefaultLinkLatency
	cluster := NewCluster(clusterCfg)
	for i := 0; i < cfg.Nodes; i++ {
		if _, err := cluster.AddNode(NodeID(fmt.Sprintf("server-%02d", i))); err != nil {
			return nil, err
		}
	}
	cluster.ResetTraffic()

	origins := cluster.NodeIDs()
	latencies := make([]time.Duration, 0, cfg.Bans)
	for i := 0; i < cfg.Bans; i++ {
		player := PlayerID(fmt.Sprintf("player-%06d", i))
		origin := origins[i%len(origins)]
		banCtx, cancel := context.WithTimeout(ctx, PropagationLimit)
		result, err := cluster.BanForFrom(banCtx, origin, player, "simulation evidence",
			24*time.Hour, []Signal{
				{Kind: SignalCheatSignature, Confidence: 0.99},
				{Kind: SignalReplayMismatch, Confidence: 0.98},
				{Kind: SignalImpossibleInput, Confidence: 0.97},
			})
		cancel()
		if err != nil {
			return nil, fmt.Errorf("ban %d from %s: %w", i, origin, err)
		}
		if !result.AllReached(cfg.Nodes) {
			return nil, fmt.Errorf("ban %d reached %d/%d nodes", i, len(result.Reached), cfg.Nodes)
		}
		latencies = append(latencies, result.Elapsed)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := cluster.Sync(ctx); err != nil {
		return nil, err
	}

	denied := 0
	for i := 0; i < cfg.Bans; i++ {
		player := PlayerID(fmt.Sprintf("player-%06d", i))
		for _, nodeID := range origins {
			node, _ := cluster.Node(nodeID)
			if _, ok := node.IsBanned(player); ok {
				denied++
			}
		}
	}

	report := &SimulationReport{
		Nodes:           cfg.Nodes,
		Bans:            cfg.Bans,
		PropagationP50:  Percentile(latencies, 0.50),
		PropagationP99:  Percentile(latencies, 0.99),
		PropagationMax:  Percentile(latencies, 1),
		Traffic:         cluster.Traffic(),
		Converged:       cluster.Converged(),
		AdmissionDenied: denied,
	}
	report.OverheadRatio = report.Traffic.OverheadRatio()
	return report, nil
}

// Pass applies the task thresholds to a simulation report.
func (r *SimulationReport) Pass() bool {
	return r != nil &&
		r.PropagationP99 <= PropagationLimit &&
		r.PropagationMax <= PropagationLimit &&
		r.OverheadRatio <= SyncOverheadLimit &&
		r.Converged &&
		r.AdmissionDenied == r.Nodes*r.Bans
}
