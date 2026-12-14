package lifecycle

import (
	"context"
	"errors"
	"fmt"
)

// StopPhase is an ordered shutdown boundary. Each phase receives its own share
// of the remaining overall budget; one stalled subsystem cannot consume time
// reserved for every subsystem after it.
type StopPhase struct {
	Name string
	Stop func(context.Context) error
}

func StopPhases(ctx context.Context, phases ...StopPhase) error {
	var errs []error
	for i, phase := range phases {
		phaseCtx, cancel := perComponentContext(ctx, len(phases)-i)
		// Bounds a phase that ignores cancellation too: past its share, the
		// phase is an incomplete stop and the next one runs.
		if err := beginComponentStop(phaseCtx, "phase_stop", phase.Stop).wait(phaseCtx); err != nil {
			errs = append(errs, fmt.Errorf("stop %s: %w", phase.Name, err))
		}
		cancel()
	}
	return errors.Join(errs...)
}
