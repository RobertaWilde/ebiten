// Package matchmaking implements a bounded and rule-auditable rank-segment
// matchmaking engine.
//
// The default PolicyFairEquity tick interleaves rank segments by wait-equity
// pressure, uses FIFO age inside each segment, and only expands rank/rating
// compatibility windows as players wait. Every completed Match carries a
// ordered RuleStep trace and a decisive rule ID. DiagnoseBias compares segment
// wait distributions and attributes a deviation to rank ordering,
// compatibility filtering, resource caps, or arrival patterns.
//
// All queue memory and per-tick CPU work are bounded through Budget. The
// package uses only the Go standard library and has no graphics dependency.
package matchmaking
