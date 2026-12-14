package failover

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

func waitCode(name string) string {
	switch name {
	case stepWaitPromotion:
		return StopPromotionPending
	case stepWaitResync:
		return StopResyncPending
	case stepWaitFence:
		return StopFencePending
	}
	return StopDemotionPending
}

// readSide is the side whose agent a wait reads image_state from. The
// demotion wait reads the side giving the claims up until it names each
// claim's demotion, then the standby with those names, and from then on the
// two in turn (criterion 21): the name the standby is asked with, and the one
// the wait holds on, is never older than one poll, and a side that was
// promoted again, demoted again or whose agent was upgraded is seen. It is a
// function of the run alone, so the answer of a read is recorded on the side
// the read was sent to.
func readSide(r Run, name string) string {
	if name == stepWaitDemotion && r.ImagesLast == r.Source && sourceDemotionsKnown(r) {
		return r.Target
	}
	return r.Source
}

// sourceDemotion is what the run's read of the side giving a claim up says of
// its demotion. known is false until that read shows the image non-primary
// there and either names the demotion (snapshot mode: the pool's mirror UUID
// and the image's newest mirror snapshot, its own demotion) or has none to
// name: a journal-mode image has no mirror snapshot, and an agent older than
// the field reports no mirror mode. ref is nil when there is none to name.
func sourceDemotion(r Run, claim string) (ref *DemotionRef, known bool) {
	im, ok := imageSeen(r, r.Source, claim)
	if !ok || !im.Exists || !im.Mirrored || im.Primary {
		return nil, false
	}
	if im.MirrorMode != MirrorModeSnapshot {
		return nil, true
	}
	d, ok := im.OwnDemotion()
	if !ok {
		return nil, false
	}
	return &d, true
}

// sourceDemotionsKnown says the run has read, on the side giving it up, the
// demotion of every claim that is not promoted yet.
func sourceDemotionsKnown(r Run) bool {
	for _, c := range r.Claims {
		if c.Promoted {
			continue
		}
		if _, known := sourceDemotion(r, c.Name); !known {
			return false
		}
	}
	return len(r.Claims) > 0
}

// sourceReadFresh says the run's read of the side giving the claims up is at
// most demotionReadAge old. A run stored before the reads were timed has no
// time for it, so it is not.
func sourceReadFresh(r Run, now time.Time) bool {
	at, ok := r.ImagesAt[r.Source]
	return ok && now.Sub(at) <= demotionReadAge
}

// demotionSeen says the run's reads show a claim's image non-primary on the
// standby with the demotion of the side giving it up received: that side's
// read names the demotion (or has none to name), the standby's agent, asked
// with that name, says it is received (criterion 22), and when the standby's
// read carries the image's mirror snapshot the run checks for itself that it
// is the copy of the named one. Where there is none to name, the word of the
// standby's agent stands alone, on the status: a journal-mode image, and two
// agents older than the fields. A named demotion is never proven by a standby
// read without a mirror snapshot: an agent older than the fields ignores the
// name and answers on the status (criterion 22).
func demotionSeen(r Run, claim string) bool {
	ref, known := sourceDemotion(r, claim)
	if !known {
		return false
	}
	im, seen := imageSeen(r, r.Target, claim)
	if !seen || !im.Exists || im.Primary || !im.DemotionReceived {
		return false
	}
	if ref == nil {
		return im.MirrorMode == "" || im.MirrorMode == MirrorModeJournal
	}
	return im.MirrorSnapshot.CopyOf(ref)
}

func imageSeen(r Run, side, claim string) (ImageState, bool) {
	for _, im := range r.Images[side] {
		if im.Claim == claim {
			return im, true
		}
	}
	return ImageState{}, false
}

// waitHolds evaluates a wait step against the stored facts and the run's reads.
func waitHolds(r Run, f Facts, st Step) bool {
	label := f.groupValue()
	sreps := f.side(r.Source).cefiroReps(label)
	treps := f.side(r.Target).cefiroReps(label)
	switch st.Name {
	case stepWaitDemotion:
		return demotionHolds(r, f)
	case stepWaitPromotion:
		for _, c := range r.claimNames() {
			rep, ok := treps[c]
			if !ok || rep.StatusState != ReplicationStatusPrimary || !rep.Conditions[ReplicationConditionCompleted] {
				return false
			}
		}
		return true
	case stepWaitSecondary:
		for _, c := range r.claimNames() {
			rep, ok := sreps[c]
			if !ok || rep.StatusState != ReplicationStatusSecondary {
				return false
			}
		}
		return true
	case stepWaitResync:
		return waitResyncHolds(r, sreps)
	case stepWaitFence:
		return waitFenceHolds(r, f)
	}
	return false
}

// demotionHolds is waitHolds for the wait-demotion step, and what a
// relocate's promote needs to still hold when it is sent (criterion 22): of
// every claim that is not promoted yet, the replication of the side giving it
// up is set to secondary and reports Secondary, and the run's reads prove its
// demotion received, on a read of that side that is recent. The stored reads
// alone are no proof at the promote: the name is as old as the read it came
// from, and that side may have been promoted again, outside the run, since.
func demotionHolds(r Run, f Facts) bool {
	sreps := f.side(r.Source).cefiroReps(f.groupValue())
	open := false
	for _, c := range r.Claims {
		if c.Promoted {
			continue
		}
		open = true
		rep, ok := sreps[c.Name]
		if !ok || rep.State != StateSecondary || rep.StatusState != ReplicationStatusSecondary || !rep.Conditions[ReplicationConditionCompleted] {
			return false
		}
		if !demotionSeen(r, c.Name) {
			return false
		}
	}
	return len(r.Claims) > 0 && (!open || sourceReadFresh(r, f.Now))
}

// heldDemotionWait is the index of the demotion wait that held before step i
// of a relocate, or -1.
func heldDemotionWait(r Run, i int) int {
	if r.Action != GroupRelocate || i < 0 || i > len(r.Steps) {
		return -1
	}
	for k := range r.Steps[:i] {
		if r.Steps[k].Name == stepWaitDemotion && r.Steps[k].Status == StepSucceeded {
			return k
		}
	}
	return -1
}

// waitResyncHolds is waitHolds for the wait-resync step.
func waitResyncHolds(r Run, sreps map[string]ReplicationFacts) bool {
	var since *time.Time
	if rs := r.step(stepResync); rs != nil {
		since = rs.EndedAt
	}
	for _, c := range r.Claims {
		if !c.Resync {
			continue
		}
		rep, ok := sreps[c.Name]
		if !ok || rep.Conditions[ReplicationConditionResyncing] {
			return false
		}
		if since != nil && (rep.ObservedAt == nil || rep.ObservedAt.Before(*since)) {
			return false
		}
		im, seen := imageSeen(r, r.Source, c.Name)
		if !seen || !im.Exists || im.Primary || im.LocalState != "up+replaying" {
			return false
		}
	}
	return true
}

// waitFenceHolds is waitHolds for the wait-fence step.
func waitFenceHolds(r Run, f Facts) bool {
	if r.Fence == nil || r.Fence.Revoked || r.Fence.UID == "" || r.Fence.Name != FenceName(r.ID) {
		return false
	}
	for _, fe := range f.side(r.Source).Fences {
		// Once the run knows its fence's UID, a fence of the same name with
		// another UID is not the one it made.
		if fe.UID != r.Fence.UID || fe.Name != r.Fence.Name {
			continue
		}
		if fe.Confirmed() {
			return true
		}
		if fe.changed() {
			return false
		}
	}
	return r.Fence.Confirmed
}

func waitMessage(r Run, f Facts, st Step) string {
	label := f.groupValue()
	reps := f.side(st.Side).cefiroReps(label)
	var parts []string
	for _, c := range r.claimNames() {
		msg := "no replication"
		if rep, ok := reps[c]; ok {
			msg = rep.Message
			if msg == "" {
				msg = "no message"
			}
		}
		parts = append(parts, fmt.Sprintf("%s: %s", c, msg))
	}
	msg := fmt.Sprintf("The wait %s did not finish within %s. Last messages: %s.", st.Name, WaitLimit, strings.Join(parts, "; "))
	if st.Name == stepWaitDemotion {
		msg += demotionReads(r, f)
	}
	if readsImages(st.Name) && st.Message != "" {
		// A pending wait keeps a message only while its last read failed.
		msg += " The last image read failed: " + strings.TrimRight(st.Message, ". ") + "."
	}
	return msg
}

// demotionReads says, for the message of a demotion wait that expired, what
// the run's image reads showed of each claim whose demotion they do not
// prove: the claims the source does not name a demotion for, which is as far
// as the reads went, or else what the standby showed of each.
func demotionReads(r Run, f Facts) string {
	var parts []string
	named := sourceDemotionsKnown(r)
	for _, rc := range r.Claims {
		c := rc.Name
		ref, known := sourceDemotion(r, c)
		im, seen := imageSeen(r, r.Target, c)
		switch {
		case rc.Promoted:
		case !named && !known && sourceUnnamed(r, c):
			im, _ := imageSeen(r, r.Source, c)
			parts = append(parts, fmt.Sprintf("%s: %s shows its image demoted, but its agent reports the pool's mirror UUID as %s, not a 36-character UUID, so the demotion cannot be named",
				c, f.label(r.Source), quoteBounded(im.MirrorUUID)))
		case !named && !known:
			parts = append(parts, fmt.Sprintf("%s: %s does not show its image demoted with a demotion snapshot to name", c, f.label(r.Source)))
		case !named || demotionSeen(r, c):
		case !seen:
			parts = append(parts, fmt.Sprintf("%s: %s has not answered the read of its image", c, f.label(r.Target)))
		case ref != nil && im.MirrorMode == "":
			parts = append(parts, fmt.Sprintf("%s: %s reports no mirror snapshot to tell the named demotion by: its agent is older than this check and has to be upgraded", c, f.label(r.Target)))
		case im.DemotionDetail != "":
			parts = append(parts, fmt.Sprintf("%s: on %s %s", c, f.label(r.Target), im.DemotionDetail))
		default:
			parts = append(parts, fmt.Sprintf("%s: %s does not show the demotion received", c, f.label(r.Target)))
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return " Image reads: " + strings.Join(parts, "; ") + "."
}

// sourceUnnamed says the run's read of the side giving a claim up shows its
// image demoted with its own demotion snapshot and names no demotion only
// because the pool's mirror UUID is not a canonical one.
func sourceUnnamed(r Run, claim string) bool {
	im, ok := imageSeen(r, r.Source, claim)
	return ok && im.UnnamedDemotion()
}

// quotedLimit bounds the agent value a stop message quotes.
const quotedLimit = 64

// quoteBounded quotes an agent's value for a message, at most quotedLimit
// bytes of it, with every byte that is not printable escaped (a NUL reads
// \x00), so the message says what came and stores as text.
func quoteBounded(s string) string {
	if len(s) > quotedLimit {
		return strconv.Quote(s[:quotedLimit]) + "..."
	}
	return strconv.Quote(s)
}
