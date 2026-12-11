package roomscale

import (
	"context"
	"time"
)

// migrationFaults is a test-only injection seam for the data-plane handoff
// steps. Production code leaves Cluster.faults nil and follows the same
// staged protocol against a real transport.
type migrationFaults struct {
	// prepareDelay blocks Stage/Prepare until it elapses or ctx is done.
	prepareDelay time.Duration
	// prepareErr, when non-nil, fails the checkpoint handoff at the source
	// freeze destination preparation step.
	prepareErr error
	// activateErr fails destination activation before the routing CAS.
	activateErr error
}

func (faults *migrationFaults) beforePrepare(ctx context.Context) error {
	if faults == nil {
		return nil
	}
	if faults.prepareDelay > 0 {
		timer := time.NewTimer(faults.prepareDelay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return faults.prepareErr
}

func (faults *migrationFaults) beforeActivate() error {
	if faults == nil {
		return nil
	}
	return faults.activateErr
}

// injectFaults installs a fault seam. It is intended for in-package tests.
func (cluster *Cluster) injectFaults(faults *migrationFaults) {
	cluster.faults = faults
}
