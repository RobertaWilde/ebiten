package roomscale

import (
	"fmt"
	"hash/fnv"
	"testing"
)

// legacySplitRouter models the pre-fix design from the incident: the
// matchmaking queue is sharded independently by player id while the room is
// placed by an independent hash of the room id. Nothing binds the in-flight
// matching player to the room owner, so the two players of one room can be
// served by different instances.
type legacySplitRouter struct {
	nodes []InstanceID
}

func (router legacySplitRouter) hash(key string) uint64 {
	hasher := fnv.New64a()
	_, _ = hasher.Write([]byte(key))
	return hasher.Sum64() % uint64(len(router.nodes))
}

func (router legacySplitRouter) queueOwner(player PlayerID) InstanceID {
	return router.nodes[router.hash(string(player))]
}

func (router legacySplitRouter) roomOwner(room RoomID) InstanceID {
	return router.nodes[router.hash(string(room))]
}

// TestRegressionLegacyShardingSplitsMatchedPlayers first demonstrates that
// the naive independent sharding really produces the reported symptom, then
// asserts the atomic room/match placement keeps both players on one instance.
func TestRegressionLegacyShardingSplitsMatchedPlayers(t *testing.T) {
	legacy := legacySplitRouter{nodes: []InstanceID{"inst-a", "inst-b"}}

	var splitPlayerA, splitPlayerB PlayerID
	var splitRoom RoomID
	var queueA, queueB, roomInstance InstanceID
	foundSplit := false
search:
	for i := 0; i < 4000 && !foundSplit; i++ {
		for j := 0; j < 200 && !foundSplit; j++ {
			playerA := PlayerID(fmt.Sprintf("legacy-pa-%d-%d", i, j))
			playerB := PlayerID(fmt.Sprintf("legacy-pb-%d-%d", i, j))
			roomID := RoomID(fmt.Sprintf("legacy-room-%d-%d", i, j))
			qA := legacy.queueOwner(playerA)
			qB := legacy.queueOwner(playerB)
			rOwner := legacy.roomOwner(roomID)
			if qA != rOwner || qB != rOwner {
				splitPlayerA, splitPlayerB = playerA, playerB
				splitRoom = roomID
				queueA, queueB, roomInstance = qA, qB, rOwner
				foundSplit = true
				break search
			}
		}
	}
	if !foundSplit {
		t.Fatal("test setup failed: legacy router never produced a split placement")
	}
	t.Logf("legacy split reproduced: matching players routed to %s/%s while room %s lives on %s",
		queueA, queueB, splitRoom, roomInstance)

	cluster := NewCluster(DefaultConfig())
	if _, err := cluster.AddInstance("inst-a", 1000); err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.AddInstance("inst-b", 1000); err != nil {
		t.Fatal(err)
	}

	// The fixed service forms the match and creates the room in one critical
	// section with a single placement for both players.
	_, placement, err := cluster.CreateMatchedRoom(splitRoom, splitPlayerA, splitPlayerB)
	if err != nil {
		t.Fatalf("atomic match formation: %v", err)
	}
	visibility, err := cluster.CheckVisibility(splitRoom, splitPlayerA, splitPlayerB)
	if err != nil {
		t.Fatalf("both players must see each other in one room: %v", err)
	}
	if visibility.InstanceID != placement.InstanceID {
		t.Fatalf("visibility owner=%s placement=%s", visibility.InstanceID, placement.InstanceID)
	}

	// Property check over many generated matches: the fixed router never
	// splits a matched pair, regardless of id hashes or topology.
	for index := 0; index < 200; index++ {
		roomID := RoomID(fmt.Sprintf("fixed-prop-room-%04d", index))
		playerA := PlayerID(fmt.Sprintf("fixed-pa-%04d", index))
		playerB := PlayerID(fmt.Sprintf("fixed-pb-%04d", index))
		_, matchedPlacement, err := cluster.CreateMatchedRoom(roomID, playerA, playerB)
		if err != nil {
			t.Fatalf("create property room %d: %v", index, err)
		}
		observed, err := cluster.CheckVisibility(roomID, playerA, playerB)
		if err != nil {
			t.Fatalf("property room %d visibility: %v", index, err)
		}
		if observed.InstanceID != matchedPlacement.InstanceID {
			t.Fatalf("property room %d split: placement=%s visibility=%s",
				index, matchedPlacement.InstanceID, observed.InstanceID)
		}
	}
	if _, err := cluster.Verify(); err != nil {
		t.Fatalf("verify after property check: %v", err)
	}
}
