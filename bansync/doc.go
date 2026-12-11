// Package bansync provides a server-side, multi-replica ban state store.
//
// A ban is an append-only event with a Lamport timestamp and a per-origin
// sequence number. Every replica materializes the winning event for a player
// using the deterministic order (Lamport, origin, sequence), so concurrent
// bans and unbans converge without a central write lock. Events form a
// contiguous stream per origin. A replica buffers out-of-order events and
// releases them when the missing predecessor arrives.
//
// Healthy propagation takes the minimum spanning tree of the current topology
// and sends only the recipient's missing event prefix. After a partition or
// packet loss, VersionVector anti-entropy exchanges cursors and transfers only
// the missing suffix. The package uses only the Go standard library and does
// not touch Ebitengine graphics APIs.
package bansync
