// Package roomscale contains a reference implementation for keeping one game
// room and all of its players on one consistently routed instance during
// matchmaking and horizontal scaling.
//
// The package is deliberately transport-free. The in-process Cluster is a
// deterministic executable model of the placement registry, room state,
// instance hosts, and the fenced snapshot migration protocol. Production
// deployments replace the in-memory pieces with a durable registry, snapshot
// store, and network transport while preserving the same compare-and-swap and
// fencing rules.
package roomscale
