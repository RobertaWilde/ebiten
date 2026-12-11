package bansync

import (
	"reflect"
	"testing"
	"time"
)

func TestWireVersionVectorRoundTrip(t *testing.T) {
	version := VersionVector{
		"server-a": 7,
		"server-b": 42,
		"server-c": 1,
	}
	encoded := encodeVersionVector(version)
	decoded, err := decodeVersionVector(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, version) {
		t.Fatalf("decoded version = %#v, want %#v", decoded, version)
	}
}

func TestWireEventsRoundTrip(t *testing.T) {
	events := []Event{
		{
			ID:        EventID{Origin: "server-a", Seq: 1},
			Player:    "玩家-一",
			Action:    ActionBan,
			Reason:    "签名命中 / replay",
			Lamport:   9,
			CreatedAt: time.Unix(1_700_000_000, 123),
			ExpiresAt: time.Unix(1_700_003_600, 456),
			Evidence: []Signal{
				{
					Kind:       SignalCheatSignature,
					Confidence: 0.97,
					Detail:     "sha256:deadbeef",
					ObservedAt: time.Unix(1_700_000_000, 0),
				},
			},
		},
		{
			ID:        EventID{Origin: "server-b", Seq: 2},
			Player:    "player-c",
			Action:    ActionUnban,
			Reason:    "appeal accepted",
			Lamport:   10,
			CreatedAt: time.Unix(1_700_000_001, 0),
		},
	}
	encoded := encodeEvents(events)
	decoded, err := decodeEvents(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, events) {
		t.Fatalf("decoded events = %#v, want %#v", decoded, events)
	}
}

func TestWireRejectsMalformedPayloads(t *testing.T) {
	for _, payload := range [][]byte{
		nil,
		{wireEventsMagic},
		{wireEventsMagic, wireFormat, 1},
		{wireEventsMagic, wireFormat, 1, byte(ActionBan), 255},
	} {
		if _, err := decodeEvents(payload); err == nil {
			t.Fatalf("decodeEvents(%v) succeeded, want error", payload)
		}
	}
	for _, payload := range [][]byte{
		nil,
		{wireVersionMagic},
		{wireVersionMagic, wireFormat, 1},
	} {
		if _, err := decodeVersionVector(payload); err == nil {
			t.Fatalf("decodeVersionVector(%v) succeeded, want error", payload)
		}
	}
}
