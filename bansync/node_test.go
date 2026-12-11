package bansync

import (
	"errors"
	"testing"
	"time"
)

func TestNodeBansAndExpires(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	node, err := NewNode("server-a", NodeConfig{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.BanFor("player", "cheat", time.Minute, nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := node.IsBanned("player"); !ok {
		t.Fatal("player should be banned")
	}
	if admission := node.Authorize("player"); admission.Allowed {
		t.Fatal("banned player was admitted")
	}

	now = now.Add(time.Minute)
	if _, ok := node.IsBanned("player"); ok {
		t.Fatal("ban should expire at the deadline")
	}
	if admission := node.Authorize("player"); !admission.Allowed {
		t.Fatal("expired ban still denied admission")
	}
}

func TestNodeMergeBuffersOutOfOrderEvents(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	source, err := NewNode("source", NodeConfig{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewNode("target", NodeConfig{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	first, err := source.Ban("player-a", "first", nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := source.Ban("player-b", "second", nil)
	if err != nil {
		t.Fatal(err)
	}

	result, err := target.Merge([]Event{second})
	if err != nil {
		t.Fatal(err)
	}
	if result.Buffered != 1 || result.Applied != 0 {
		t.Fatalf("out-of-order merge = %+v, want one buffered event", result)
	}
	if _, ok := target.IsBanned("player-b"); ok {
		t.Fatal("buffered event was visible before its predecessor")
	}

	result, err = target.Merge([]Event{first, first})
	if err != nil {
		t.Fatal(err)
	}
	if result.Applied != 2 {
		t.Fatalf("applied = %d, want 2 (predecessor plus buffered successor)", result.Applied)
	}
	if _, ok := target.IsBanned("player-a"); !ok {
		t.Fatal("first event was not applied")
	}
	if _, ok := target.IsBanned("player-b"); !ok {
		t.Fatal("buffered event was not released")
	}
	if got := target.Version()[source.ID()]; got != 2 {
		t.Fatalf("version = %d, want 2", got)
	}
}

func TestNodeMergeIsIdempotent(t *testing.T) {
	source, err := NewNode("source", NodeConfig{})
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewNode("target", NodeConfig{})
	if err != nil {
		t.Fatal(err)
	}
	event, err := source.Ban("player", "cheat", nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		result, err := target.Merge([]Event{event})
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 && result.Applied != 1 {
			t.Fatalf("first merge applied = %d, want 1", result.Applied)
		}
		if i > 0 && result.Duplicate != 1 {
			t.Fatalf("merge %d duplicates = %d, want 1", i, result.Duplicate)
		}
	}
	if got := len(target.Events()); got != 1 {
		t.Fatalf("event count = %d, want 1", got)
	}
}

func TestNodeRejectsInvalidInput(t *testing.T) {
	node, err := NewNode("server", NodeConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.Ban("", "cheat", nil); !errors.Is(err, ErrEmptyPlayerID) {
		t.Fatalf("empty player error = %v, want %v", err, ErrEmptyPlayerID)
	}
	if _, err := node.BanFor("player", "cheat", -time.Second, nil); !errors.Is(err, ErrInvalidDuration) {
		t.Fatalf("negative duration error = %v, want %v", err, ErrInvalidDuration)
	}
}

func TestNodeConcurrentWritesHaveUniqueIDs(t *testing.T) {
	node, err := NewNode("server", NodeConfig{})
	if err != nil {
		t.Fatal(err)
	}
	const writers = 64
	const perWriter = 100
	errs := make(chan error, writers)
	for writer := 0; writer < writers; writer++ {
		go func(writer int) {
			for i := 0; i < perWriter; i++ {
				player := PlayerID("player-" + string(rune('a'+writer%26)))
				if (writer+i)%2 == 0 {
					if _, err := node.Ban(player, "cheat", nil); err != nil {
						errs <- err
						return
					}
				} else {
					if _, err := node.Unban(player, "appeal"); err != nil {
						errs <- err
						return
					}
				}
			}
			errs <- nil
		}(writer)
	}
	for writer := 0; writer < writers; writer++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	events := node.Events()
	if got, want := len(events), writers*perWriter; got != want {
		t.Fatalf("event count = %d, want %d", got, want)
	}
	seen := make(map[EventID]struct{}, len(events))
	for _, event := range events {
		if _, ok := seen[event.ID]; ok {
			t.Fatalf("duplicate event ID %s", event.ID)
		}
		seen[event.ID] = struct{}{}
	}
}
