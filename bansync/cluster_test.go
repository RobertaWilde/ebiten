package bansync

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func newTestCluster(t *testing.T, nodes int) *Cluster {
	t.Helper()
	cfg := DefaultClusterConfig()
	cfg.LinkLatency = 500 * time.Microsecond
	cluster := NewCluster(cfg)
	for i := 0; i < nodes; i++ {
		if _, err := cluster.AddNode(NodeID(fmt.Sprintf("server-%02d", i))); err != nil {
			t.Fatal(err)
		}
	}
	return cluster
}

func TestBanPropagatesNetworkWideWithinLimit(t *testing.T) {
	cluster := newTestCluster(t, 5)
	ctx, cancel := context.WithTimeout(context.Background(), PropagationLimit)
	defer cancel()

	result, err := cluster.Ban(ctx, "player-1", "signed cheat signature", []Signal{
		{Kind: SignalCheatSignature, Confidence: 0.99},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !result.AllReached(5) {
		t.Fatalf("reached %v, unreachable %v", result.Reached, result.Unreachable)
	}
	if result.Elapsed > PropagationLimit {
		t.Fatalf("propagation took %s, limit %s", result.Elapsed, PropagationLimit)
	}
	for _, nodeID := range cluster.NodeIDs() {
		node, _ := cluster.Node(nodeID)
		admission := node.Authorize("player-1")
		if admission.Allowed || !admission.Banned {
			t.Fatalf("%s admitted banned player: %+v", nodeID, admission)
		}
	}
	if result.Traffic.BaselineBytes == 0 {
		t.Fatal("propagation did not record baseline bytes")
	}
	if ratio := result.Traffic.OverheadRatio(); ratio > SyncOverheadLimit {
		t.Fatalf("propagation overhead ratio %.4f exceeds %.2f", ratio, SyncOverheadLimit)
	}
}

func TestUnbanPropagatesNetworkWide(t *testing.T) {
	cluster := newTestCluster(t, 4)
	ctx := context.Background()
	if _, err := cluster.Ban(ctx, "player-1", "cheat", nil); err != nil {
		t.Fatal(err)
	}
	result, err := cluster.UnbanFrom(ctx, "server-02", "player-1", "appeal accepted")
	if err != nil {
		t.Fatal(err)
	}
	if !result.AllReached(4) {
		t.Fatalf("unban reached %v, unreachable %v", result.Reached, result.Unreachable)
	}
	for _, nodeID := range cluster.NodeIDs() {
		node, _ := cluster.Node(nodeID)
		if admission := node.Authorize("player-1"); !admission.Allowed {
			t.Fatalf("%s still rejects player after unban: %+v", nodeID, admission)
		}
	}
}

func TestSyncTrafficStaysWithin110PercentOfBaseline(t *testing.T) {
	cluster := newTestCluster(t, 4)
	seed, _ := cluster.Node("server-00")
	const initialEvents = 3000
	for i := 0; i < initialEvents; i++ {
		if _, err := seed.Ban(PlayerID(fmt.Sprintf("seed-%05d", i)), "bulk evidence", nil); err != nil {
			t.Fatal(err)
		}
	}

	cluster.ResetTraffic()
	report, err := cluster.Sync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Events < initialEvents {
		t.Fatalf("initial sync transferred %d events, want at least %d", report.Events, initialEvents)
	}
	if ratio := report.OverheadRatio(); ratio <= 0 || ratio > SyncOverheadLimit {
		t.Fatalf("initial sync overhead ratio %.6f outside (0, %.2f]", ratio, SyncOverheadLimit)
	}
	if !cluster.Converged() {
		t.Fatal("cluster did not converge after initial sync")
	}

	seed, _ = cluster.Node("server-00")
	if _, err := seed.Ban("incremental", "new evidence", nil); err != nil {
		t.Fatal(err)
	}
	cluster.ResetTraffic()
	incremental, err := cluster.Sync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if incremental.Events == 0 {
		t.Fatal("incremental sync transferred no event")
	}
	if ratio := incremental.OverheadRatio(); ratio <= 0 || ratio > SyncOverheadLimit {
		t.Fatalf("incremental sync overhead ratio %.6f outside (0, %.2f]", ratio, SyncOverheadLimit)
	}
	if incremental.ActualBytes >= report.ActualBytes {
		t.Fatalf("incremental sync sent %d bytes, initial sync sent %d", incremental.ActualBytes, report.ActualBytes)
	}
}

func TestPartitionHealsAndCatchesUp(t *testing.T) {
	cluster := newTestCluster(t, 5)
	nodes := cluster.NodeIDs()
	for _, left := range nodes[:2] {
		for _, right := range nodes[2:] {
			if err := cluster.Disconnect(left, right); err != nil {
				t.Fatal(err)
			}
		}
	}

	node0, _ := cluster.Node("server-00")
	node1, _ := cluster.Node("server-01")
	node3, _ := cluster.Node("server-03")
	if _, err := node0.Ban("left-player", "left partition evidence", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := node1.Ban("left-player-2", "left partition evidence", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := node3.Ban("right-player", "right partition evidence", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	node2, _ := cluster.Node("server-02")
	if _, ok := node0.IsBanned("right-player"); ok {
		t.Fatal("right-partition ban crossed the cut")
	}
	if _, ok := node2.IsBanned("left-player"); ok {
		t.Fatal("left-partition ban crossed the cut")
	}
	if _, ok := node1.IsBanned("left-player"); !ok {
		t.Fatal("ban did not replicate inside the left partition")
	}
	if _, ok := node2.IsBanned("right-player"); !ok {
		t.Fatal("ban did not replicate inside the right partition")
	}

	cluster.Heal()
	cluster.ResetTraffic()
	report, err := cluster.Sync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Events < 3 {
		t.Fatalf("catch-up transferred %d events, want all 3 partition events", report.Events)
	}
	if !cluster.Converged() {
		t.Fatal("cluster did not converge after healing")
	}
	for _, player := range []PlayerID{"left-player", "left-player-2", "right-player"} {
		for _, nodeID := range cluster.NodeIDs() {
			node, _ := cluster.Node(nodeID)
			if _, ok := node.IsBanned(player); !ok {
				t.Fatalf("%s missing ban for %s after heal", nodeID, player)
			}
		}
	}
}

func TestConcurrentConflictingWritesConverge(t *testing.T) {
	cluster := newTestCluster(t, 4)
	nodeA, _ := cluster.Node("server-00")
	nodeB, _ := cluster.Node("server-01")

	const players = 128
	done := make(chan error, players*2)
	for i := 0; i < players; i++ {
		player := PlayerID(fmt.Sprintf("conflict-%03d", i))
		go func() {
			_, err := nodeA.Ban(player, "ban from A", nil)
			done <- err
		}()
		go func() {
			_, err := nodeB.Unban(player, "appeal from B")
			done <- err
		}()
	}
	for i := 0; i < players*2; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 4; i++ {
		if _, err := cluster.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		if cluster.Converged() {
			break
		}
	}
	if !cluster.Converged() {
		t.Fatal("cluster did not converge after conflicting writes")
	}
	for i := 0; i < players; i++ {
		player := PlayerID(fmt.Sprintf("conflict-%03d", i))
		want, ok := nodeA.CurrentEvent(player)
		if !ok {
			t.Fatalf("no winning event for %s", player)
		}
		for _, nodeID := range cluster.NodeIDs() {
			node, _ := cluster.Node(nodeID)
			got, ok := node.CurrentEvent(player)
			if !ok || got.ID != want.ID {
				t.Fatalf("%s winner for %s = %v, want %v", nodeID, player, got.ID, want.ID)
			}
			if node.Authorize(player).Allowed != nodeA.Authorize(player).Allowed {
				t.Fatalf("%s and server-00 disagree on admission for %s", nodeID, player)
			}
		}
	}
}

func TestBackgroundSyncRepairsAfterHeal(t *testing.T) {
	cluster := newTestCluster(t, 3)
	cluster.Start(context.Background())
	defer cluster.Stop()

	if err := cluster.Isolate("server-00"); err != nil {
		t.Fatal(err)
	}
	node0, _ := cluster.Node("server-00")
	if _, err := node0.Ban("isolated-player", "offline evidence", nil); err != nil {
		t.Fatal(err)
	}
	node1, _ := cluster.Node("server-01")
	time.Sleep(3 * cluster.cfg.SyncInterval)
	if _, ok := node1.IsBanned("isolated-player"); ok {
		t.Fatal("ban crossed a live partition")
	}

	cluster.Heal()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if cluster.Converged() {
			break
		}
		time.Sleep(cluster.cfg.SyncInterval)
	}
	if !cluster.Converged() {
		t.Fatal("background anti-entropy did not repair the partition")
	}
	if _, ok := node1.IsBanned("isolated-player"); !ok {
		t.Fatal("healed node did not receive the missed ban")
	}
}

func TestSubmitEvidenceOnlyBansStrongCases(t *testing.T) {
	cluster := newTestCluster(t, 3)
	weak := []Signal{
		{Kind: SignalBehaviorAnomaly, Confidence: 0.2},
		{Kind: SignalManualReport, Confidence: 0.2},
	}
	assessment, result, err := cluster.SubmitEvidence(context.Background(), "server-00", "weak-player", weak)
	if err != nil {
		t.Fatal(err)
	}
	if assessment.Decision == RiskBan || result != nil {
		t.Fatalf("weak evidence created a ban: assessment=%+v result=%+v", assessment, result)
	}
	node0, _ := cluster.Node("server-00")
	if _, ok := node0.IsBanned("weak-player"); ok {
		t.Fatal("weak evidence is visible as a ban")
	}

	strong := []Signal{
		{Kind: SignalCheatSignature, Confidence: 0.97},
		{Kind: SignalReplayMismatch, Confidence: 0.97},
		{Kind: SignalImpossibleInput, Confidence: 0.97},
	}
	assessment, result, err = cluster.SubmitEvidence(context.Background(), "server-00", "strong-player", strong)
	if err != nil {
		t.Fatal(err)
	}
	if assessment.Decision != RiskBan || result == nil {
		t.Fatalf("strong evidence did not create a ban: assessment=%+v result=%+v", assessment, result)
	}
	for _, nodeID := range cluster.NodeIDs() {
		node, _ := cluster.Node(nodeID)
		if _, ok := node.IsBanned("strong-player"); !ok {
			t.Fatalf("%s did not receive the automatic ban", nodeID)
		}
	}
}
