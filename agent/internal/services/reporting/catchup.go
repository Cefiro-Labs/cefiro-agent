package reporting

import (
	"sync"
	"time"
)

// policyCatchUp re-sends what the capacity gate refused (agent-kinds-and-outbox
// criterion 68).
//
// A policy_rejected receipt stores nothing, and the full scans that produced
// the refused reports are not repeated for 5 minutes (Kubernetes) or 10
// minutes (RADOS). The API restricts an organization whose capacity evidence
// is still incomplete, which is every new agent's first seconds: its census is
// still arriving. Without a catch-up the cluster stays empty until the next
// periodic scan.
//
// The first refusal of an episode schedules one full scan and one RADOS
// resync after the first delay; a refusal that follows the catch-up schedules
// the next, up to len(policyCatchUpDelays) per episode. An episode ends after
// policyCatchUpQuiet without a refusal. An organization that really is over
// its limits is refused continuously, so its episode never ends and it costs
// the API at most that many extra scans, not one per refusal.
type policyCatchUp struct {
	mu       sync.Mutex
	last     time.Time // the last refusal
	used     int       // catch-ups scheduled in the episode
	pending  bool
	now      func() time.Time
	schedule func(time.Duration, func())
}

var policyCatchUpDelays = []time.Duration{15 * time.Second, 45 * time.Second, 2 * time.Minute}

const policyCatchUpQuiet = 15 * time.Minute

func newPolicyCatchUp() *policyCatchUp {
	return &policyCatchUp{
		now:      time.Now,
		schedule: func(d time.Duration, f func()) { time.AfterFunc(d, f) },
	}
}

// refused notes a policy_rejected receipt; run is called once, later, when a
// catch-up is due.
func (c *policyCatchUp) refused(run func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if !c.last.IsZero() && now.Sub(c.last) > policyCatchUpQuiet {
		c.used = 0
	}
	c.last = now
	if c.pending || c.used >= len(policyCatchUpDelays) {
		return
	}
	delay := policyCatchUpDelays[c.used]
	c.used++
	c.pending = true
	c.schedule(delay, func() {
		c.mu.Lock()
		c.pending = false
		c.mu.Unlock()
		run()
	})
}

// catchUpAfterPolicyRejection asks for the full scan and the RADOS resync the
// refused reports belonged to.
func (s *Service) catchUpAfterPolicyRejection() {
	s.catchUp.refused(func() {
		if s.ctx.Err() != nil || !s.IsRunning() {
			return
		}
		s.logger.Info("Re-sending after the subscription gate refused reports: requesting a full scan and a RADOS resync")
		s.TriggerFullScan()
		if s.radosResync != nil {
			s.radosResync()
		}
	})
}
