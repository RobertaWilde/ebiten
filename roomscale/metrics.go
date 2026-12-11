package roomscale

import "sync/atomic"

// Metrics keeps the counters needed to detect leaked or failed migrations.
type Metrics struct {
	totalMigrations  atomic.Int64
	failedMigrations atomic.Int64
	activeMigrations atomic.Int64
	commandsAccepted atomic.Int64
}

func (metrics *Metrics) MigrationStarted() {
	metrics.activeMigrations.Add(1)
}

func (metrics *Metrics) MigrationSucceeded() {
	metrics.activeMigrations.Add(-1)
	metrics.totalMigrations.Add(1)
}

func (metrics *Metrics) MigrationFailed() {
	metrics.activeMigrations.Add(-1)
	metrics.failedMigrations.Add(1)
}

func (metrics *Metrics) CommandAccepted() {
	metrics.commandsAccepted.Add(1)
}

func (metrics *Metrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		TotalMigrations:  metrics.totalMigrations.Load(),
		FailedMigrations: metrics.failedMigrations.Load(),
		ActiveMigrations: metrics.activeMigrations.Load(),
		CommandsAccepted: metrics.commandsAccepted.Load(),
	}
}
