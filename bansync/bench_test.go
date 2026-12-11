package bansync

import (
	"context"
	"fmt"
	"testing"
)

func BenchmarkNodeBan(b *testing.B) {
	node, err := NewNode("bench", NodeConfig{})
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := node.Ban(PlayerID(fmt.Sprintf("player-%d", i)), "benchmark", nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRiskAssess(b *testing.B) {
	policy := DefaultRiskPolicy()
	signals := []Signal{
		{Kind: SignalCheatSignature, Confidence: 0.96},
		{Kind: SignalReplayMismatch, Confidence: 0.96},
		{Kind: SignalImpossibleInput, Confidence: 0.96},
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if policy.Assess(signals).Decision != RiskBan {
			b.Fatal("expected automatic ban")
		}
	}
}

func BenchmarkBanPropagation5Nodes(b *testing.B) {
	cluster := NewCluster(DefaultClusterConfig())
	for i := 0; i < 5; i++ {
		if _, err := cluster.AddNode(NodeID(fmt.Sprintf("server-%d", i))); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, err := cluster.Ban(context.Background(), PlayerID(fmt.Sprintf("player-%d", i)), "benchmark", nil)
		if err != nil {
			b.Fatal(err)
		}
		if !result.AllReached(5) {
			b.Fatal("ban did not reach all nodes")
		}
	}
}
