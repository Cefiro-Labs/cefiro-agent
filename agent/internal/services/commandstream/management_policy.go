package commandstream

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"sync/atomic"
	"time"
)

// policyFenceTimeout bounds how long a Kubernetes write under a newer policy
// revision waits for Kubernetes handlers admitted under an older one. Past it
// the write is refused before its handler runs, so a wedged handler can delay
// writes but never stall the command processor.
const policyFenceTimeout = 60 * time.Second

// abandonedFenceRestartAfter is how long every handler still holding the fence
// must have been abandoned before a refused write asks for a restart. The
// handler bound is 3m, so this is reached only by a call that ignored its
// context for 8m: a leaked goroutine that only a restart can clear.
const abandonedFenceRestartAfter = 5 * time.Minute

// handlerState is one handler's hold on the policy fence. abandonedAt is set
// (time.Now(), monotonic reading included, so a step of the node's clock does
// not move it) when Dispatch stops waiting for it; the hold itself lasts until
// the handler really returns.
type handlerState struct {
	revision    int64
	abandonedAt atomic.Pointer[time.Time]
}

type handlerStateKey struct{}

func handlerStateFrom(ctx context.Context) *handlerState {
	if h, ok := ctx.Value(handlerStateKey{}).(*handlerState); ok {
		return h
	}
	return &handlerState{}
}

// policyGate is the management-policy gate every command passes before its
// handler runs. A revision is adopted the moment a command carrying it
// arrives, so every command (reads included) is validated without waiting.
// Only a Kubernetes write waits, at the fence, and only for Kubernetes
// handlers admitted under an older revision; that wait is bounded. Reads,
// Ceph and internal commands never take the fence.
type policyGate struct {
	// require enforces the policy before any handler runs. newPolicyGate
	// turns it on and production never turns it off; only a handler test that
	// does not exercise the policy clears it.
	require bool
	logger  *slog.Logger
	// onLeak asks for the agent's restart when abandoned handlers keep a
	// revision blocked (requestRestartIfFenceLeaked). It runs on its own
	// goroutine, once per process.
	onLeak           func(reason string)
	restartRequested atomic.Bool

	// mu guards the adopted revision and the fence.
	mu            sync.Mutex
	revision      int64
	mode          string
	resourceModes map[string]string
	holders       map[*handlerState]struct{}
	changed       chan struct{} // Closed and replaced whenever a holder leaves.
}

// newPolicyGate returns a gate that enforces the policy.
func newPolicyGate(logger *slog.Logger, onLeak func(reason string)) *policyGate {
	return &policyGate{require: true, logger: logger, onLeak: onLeak}
}

// view is a consistent copy of the adopted policy.
func (g *policyGate) view() (int64, string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.revision, g.mode
}

func (g *policyGate) leave(h *handlerState) {
	g.mu.Lock()
	delete(g.holders, h)
	if g.changed != nil {
		close(g.changed)
		g.changed = nil
	}
	g.mu.Unlock()
}

// olderHolders is called with mu held.
func (g *policyGate) olderHolders(revision int64) []*handlerState {
	var older []*handlerState
	for h := range g.holders {
		if h.revision < revision {
			older = append(older, h)
		}
	}
	return older
}

// begin admits cmd under the policy, adopting the newer revision it carries
// first, and for a Kubernetes write takes the fence for h, the handler that
// will run it. The returned release gives the fence back; it is idempotent.
func (g *policyGate) begin(ctx context.Context, cmd *v1.Command, h *handlerState) (func(), error) {
	if !g.require {
		return func() {}, nil
	}
	g.mu.Lock()
	if cmd.PolicyRevision > g.revision && commandpolicy.ValidateModes(cmd.ManagementMode, cmd.ResourceManagementModes) == nil {
		g.revision, g.mode = cmd.PolicyRevision, cmd.ManagementMode
		g.resourceModes = commandpolicy.NormalizeModes(cmd.ResourceManagementModes)
	}
	if err := g.admitLocked(cmd); err != nil {
		g.mu.Unlock()
		return nil, err
	}
	if commandpolicy.Classify(cmd) != commandpolicy.Kubernetes {
		g.mu.Unlock()
		return func() {}, nil
	}
	timer := time.NewTimer(policyFenceTimeout)
	defer timer.Stop()
	for {
		older := g.olderHolders(cmd.PolicyRevision)
		if len(older) == 0 {
			h.revision = cmd.PolicyRevision
			if g.holders == nil {
				g.holders = make(map[*handlerState]struct{})
			}
			g.holders[h] = struct{}{}
			g.mu.Unlock()
			var once sync.Once
			return func() { once.Do(func() { g.leave(h) }) }, nil
		}
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			g.requestRestartIfFenceLeaked(older)
			return nil, fmt.Errorf("management policy revision %d is waiting for an earlier Kubernetes write to finish; this write was not started, retry later", cmd.PolicyRevision)
		}
		g.mu.Lock()
		// A newer revision may have been adopted while this write waited.
		if err := g.admitLocked(cmd); err != nil {
			g.mu.Unlock()
			return nil, err
		}
	}
}

// policyRefusal is a policy decision made before any handler ran: stale or
// conflicting policy, a Kubernetes write under a newer revision this agent
// cannot adopt, an unclassified command, or GitOps. Nothing ran for the
// command, so its result carries mutation_not_started. A fence timeout or a
// cancelled wait is not a policyRefusal.
type policyRefusal struct{ reason string }

func (r policyRefusal) Error() string { return r.reason }

// admitLocked validates cmd against the adopted policy. Called with mu held.
func (g *policyGate) admitLocked(cmd *v1.Command) error {
	effect := commandpolicy.Classify(cmd)
	if cmd.PolicyRevision > g.revision {
		// A newer revision this agent could not adopt: begin adopts every one
		// commandpolicy.ValidateModes accepts, so its modes are outside this
		// agent's vocabulary (an API ahead of the agent). Only Kubernetes
		// writes depend on the mode; the rest runs.
		if effect == commandpolicy.Kubernetes {
			return policyRefusal{"management policy revision cannot be adopted by this agent; Kubernetes writes are refused until the agent is upgraded"}
		}
	} else if cmd.PolicyRevision > 0 && (cmd.PolicyRevision != g.revision || cmd.ManagementMode != g.mode || !maps.Equal(commandpolicy.NormalizeModes(cmd.ResourceManagementModes), g.resourceModes)) {
		return policyRefusal{"stale or conflicting management policy"}
	}
	if effect == commandpolicy.Unknown {
		return policyRefusal{"unclassified command is disabled"}
	}
	if effect == commandpolicy.Kubernetes && (!commandpolicy.AllowsCommand(cmd) || cmd.PolicyRevision != g.revision || cmd.PolicyRevision == 0) {
		return policyRefusal{"GITOPS_EXECUTION_DISABLED: Kubernetes writes require an effective imperative policy"}
	}
	return nil
}

// requestRestartIfFenceLeaked asks for a graceful restart when every handler
// blocking a policy revision was abandoned long ago. Such a handler ignored its
// cancelled context, and nothing but a process restart ends it; until then
// every Kubernetes write under the new policy is refused. A restart is safe for
// the mutation lifecycle: the abandoned command already reported an error that
// claims nothing, the API reservation blocks any replay of its ID (the agent's
// ledger is in memory and does not survive the restart), and in-flight
// commands end as unknown on the API side.
func (g *policyGate) requestRestartIfFenceLeaked(blocking []*handlerState) {
	now := time.Now()
	for _, h := range blocking {
		at := h.abandonedAt.Load()
		if at == nil || now.Sub(*at) < abandonedFenceRestartAfter {
			return
		}
	}
	if !g.restartRequested.CompareAndSwap(false, true) {
		return
	}
	g.logger.Error("Abandoned Kubernetes handlers still block a management policy revision; requesting agent restart",
		"blocking_handlers", len(blocking), "abandoned_for_at_least", abandonedFenceRestartAfter.String())
	if g.onLeak != nil {
		go g.onLeak("abandoned command handlers block a management policy revision")
	}
}
