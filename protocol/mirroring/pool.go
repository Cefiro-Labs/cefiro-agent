package mirroring

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

// What a stored CephBlockPool says about its peers (D11): the peers Ceph lists
// in status.mirroringInfo, the Secrets Rook declares in
// spec.mirroring.peers.secretNames and the pairings Cefiro made, which its
// annotations record. These read the stored document only.

// PoolPeer is one peer of a stored pool's status.mirroringInfo.
type PoolPeer struct {
	UUID       string
	SiteName   string
	Direction  string
	ClientName string
}

// CefiroPeer is one annotation Cefiro wrote: the source FSID, and the Secret's
// name and UID.
type CefiroPeer struct {
	SourceFSID string
	SecretName string
	SecretUID  string
}

func dig(doc map[string]any, path ...string) any {
	var cur any = doc
	for _, key := range path {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = m[key]
	}
	return cur
}

// Directions of a peer as Ceph lists them.
const (
	DirectionTxOnly = "tx-only"
	DirectionRxOnly = "rx-only"
	DirectionRxTx   = "rx-tx"
)

// Pulls says this cluster pulls from the peer: its direction is rx-only or
// rx-tx (D14). A peer whose status names no direction does not count: an
// unknown direction never reads as a pairing.
func (p PoolPeer) Pulls() bool { return p.Direction == DirectionRxOnly || p.Direction == DirectionRxTx }

// TxOnlyRegistration says the peer is a tx-only one with no client: the
// registration Ceph's rbd-mirror makes on a pool it pulls from and that lists
// no peer of its site. An import of that site's token leaves it tx-only (D14).
func (p PoolPeer) TxOnlyRegistration() bool {
	return p.Direction == DirectionTxOnly && p.ClientName == ""
}

// SitePeer is what a stored pool lists of one site (D14). At most one of
// Pulls, Other and TxOnly is set; none when the pool lists no peer of the site.
type SitePeer struct {
	// Pulls: a peer of the site that this cluster pulls from.
	Pulls bool
	// Other: no such peer, and a peer of the site that is no tx-only
	// registration either: its status names no direction, or it is tx-only
	// with a client. It is no pairing, and no import is made over it.
	Other bool
	// TxOnly: only tx-only registrations of the site with no client;
	// TxOnlyUUID is the first one's UUID, "" when the status names none.
	TxOnly     bool
	TxOnlyUUID string
}

// Listed says the pool lists a peer of the site that is not a tx-only
// registration: one an import must not be made over.
func (s SitePeer) Listed() bool { return s.Pulls || s.Other }

// PoolSitePeer reads the peers of one site from a stored pool's status.
func PoolSitePeer(pool map[string]any, site string) SitePeer {
	var out SitePeer
	if site == "" {
		return out
	}
	for _, p := range PoolPeers(pool) {
		switch {
		case p.SiteName != site:
		case p.Pulls():
			out.Pulls = true
		case p.TxOnlyRegistration():
			if !out.TxOnly {
				out.TxOnly, out.TxOnlyUUID = true, p.UUID
			}
		default:
			out.Other = true
		}
	}
	if out.Pulls {
		out.Other = false
	}
	if out.Listed() {
		out.TxOnly, out.TxOnlyUUID = false, ""
	}
	return out
}

// PoolPeerSiteNames are the distinct site names of the peers of a stored pool's
// status, in their order.
func PoolPeerSiteNames(pool map[string]any) []string {
	var out []string
	for _, p := range PoolPeers(pool) {
		if p.SiteName != "" && !slices.Contains(out, p.SiteName) {
			out = append(out, p.SiteName)
		}
	}
	return out
}

// PoolPeers lists the peers of status.mirroringInfo.peers of a stored pool.
func PoolPeers(pool map[string]any) []PoolPeer {
	list, _ := dig(pool, "status", "mirroringInfo", "peers").([]any)
	var out []PoolPeer
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		str := func(k string) string { s, _ := m[k].(string); return s }
		out = append(out, PoolPeer{UUID: str("uuid"), SiteName: str("site_name"), Direction: str("direction"), ClientName: str("client_name")})
	}
	return out
}

// PoolSiteName is the site name of the stored pool's own mirroring info.
func PoolSiteName(pool map[string]any) string {
	s, _ := dig(pool, "status", "mirroringInfo", "site_name").(string)
	return s
}

// PoolMirroringEnabled and PoolMirroringMode read spec.mirroring.
func PoolMirroringEnabled(pool map[string]any) bool {
	b, _ := dig(pool, "spec", "mirroring", "enabled").(bool)
	return b
}

// PoolMirroringMode is spec.mirroring.mode.
func PoolMirroringMode(pool map[string]any) string {
	s, _ := dig(pool, "spec", "mirroring", "mode").(string)
	return s
}

// PoolSecretNames lists spec.mirroring.peers.secretNames.
func PoolSecretNames(pool map[string]any) []string {
	list, _ := dig(pool, "spec", "mirroring", "peers", "secretNames").([]any)
	var out []string
	for _, item := range list {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// CefiroPeers lists the pairings the pool's annotations record, in the order
// of the source FSIDs. An annotation whose value is not name/UID is listed
// with an empty Secret name, so a caller still sees that the pool has one.
func CefiroPeers(pool map[string]any) []CefiroPeer {
	annotations, _ := dig(pool, "metadata", "annotations").(map[string]any)
	var out []CefiroPeer
	for key, raw := range annotations {
		fsid, ok := strings.CutPrefix(key, AnnotationPrefix)
		if !ok || fsid == "" {
			continue
		}
		value, _ := raw.(string)
		peer := CefiroPeer{SourceFSID: fsid}
		if name, uid, err := ParseAnnotationValue(value); err == nil {
			peer.SecretName, peer.SecretUID = name, uid
		}
		out = append(out, peer)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j].SourceFSID < out[j-1].SourceFSID; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// CefiroPeerFor is the annotation of one source, if the pool has it.
func CefiroPeerFor(pool map[string]any, sourceFSID string) (CefiroPeer, bool) {
	for _, p := range CefiroPeers(pool) {
		if p.SourceFSID == sourceFSID {
			return p, true
		}
	}
	return CefiroPeer{}, false
}

// PoolHasPeer reports whether the pool has a peer in its status or a Cefiro
// annotation (criteria 36 and 37).
func PoolHasPeer(pool map[string]any) bool {
	return len(PoolPeers(pool)) > 0 || len(CefiroPeers(pool)) > 0
}

// PoolPeerSites names the peers of a pool for a refusal: the site names Ceph
// lists and the source FSIDs Cefiro's annotations name, each once, in order.
func PoolPeerSites(pool map[string]any) []string {
	var out []string
	seen := map[string]bool{}
	add := func(s string) {
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	for _, p := range PoolPeers(pool) {
		add(p.SiteName)
	}
	for _, p := range CefiroPeers(pool) {
		add(p.SourceFSID)
	}
	return out
}

// ParseInterval reads a Ceph schedule interval: a number and one of s, m, h, d, w.
func ParseInterval(s string) (time.Duration, bool) {
	s = strings.TrimSpace(s)
	if len(s) < 2 {
		return 0, false
	}
	n := 0
	for _, c := range s[:len(s)-1] {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
		if n > 1<<24 {
			return 0, false
		}
	}
	unit := map[byte]time.Duration{'s': time.Second, 'm': time.Minute, 'h': time.Hour, 'd': 24 * time.Hour, 'w': 7 * 24 * time.Hour}[s[len(s)-1]]
	if unit == 0 || n == 0 {
		return 0, false
	}
	return time.Duration(n) * unit, true
}

// SameInterval reports whether two schedule intervals are one: the same length ("60m" and "1h"), or the same
// text when either does not parse.
func SameInterval(a, b string) bool {
	da, okA := ParseInterval(a)
	db, okB := ParseInterval(b)
	if okA && okB {
		return da == db
	}
	return strings.TrimSpace(a) == strings.TrimSpace(b)
}

// SameSchedule reports whether two schedules, each an interval with an optional "@" and start time (as
// PoolSpecSchedules and PoolStatusSchedules write them), are one: the same interval (SameInterval) and the same
// start time. A schedule that declares no start time is the same only as another that declares none
// (docs/specs/mirroring-adoption.md, criteria 3 and 4).
func SameSchedule(a, b string) bool {
	intervalA, startA, _ := strings.Cut(a, "@")
	intervalB, startB, _ := strings.Cut(b, "@")
	if !SameInterval(intervalA, intervalB) {
		return false
	}
	startA, startB = strings.TrimSpace(startA), strings.TrimSpace(startB)
	if startA == "" || startB == "" {
		return startA == startB
	}
	return SameStartTime(startA, startB)
}

// startLayouts are the forms a schedule's start time takes: Rook's spec writes ISO 8601, a date and time or a time
// of day, and Ceph's schedule list may print a date and time without an offset. A time without an offset is UTC.
var startLayouts = []struct {
	layout  string
	hasDate bool
}{
	{time.RFC3339, true}, {"2006-01-02T15:04:05", true}, {"2006-01-02 15:04:05", true}, {"2006-01-02T15:04Z07:00", true},
	{"2006-01-02T15:04", true}, {"2006-01-02 15:04", true}, {"15:04:05Z07:00", false}, {"15:04:05", false},
	{"15:04Z07:00", false}, {"15:04", false},
}

func parseStartTime(s string) (time.Time, bool, bool) {
	for _, l := range startLayouts {
		if t, err := time.Parse(l.layout, s); err == nil {
			return t.UTC(), l.hasDate, true
		}
	}
	return time.Time{}, false, false
}

// SameStartTime reports whether two start times are one: the same instant when both give a date, the same time of
// day in UTC when either gives only a time of day, or the same text when either does not parse.
func SameStartTime(a, b string) bool {
	ta, dateA, okA := parseStartTime(a)
	tb, dateB, okB := parseStartTime(b)
	if !okA || !okB {
		return strings.TrimSpace(a) == strings.TrimSpace(b)
	}
	if dateA && dateB {
		return ta.Equal(tb)
	}
	return ta.Hour() == tb.Hour() && ta.Minute() == tb.Minute() && ta.Second() == tb.Second()
}

// schedulesOf lists the schedules of a list of snapshot schedules, each its interval followed, when it declares
// one, by "@" and its start time under startKey.
func schedulesOf(list any, startKey string) []string {
	items, _ := list.([]any)
	var out []string
	for _, item := range items {
		m, _ := item.(map[string]any)
		s, _ := m["interval"].(string)
		if s = strings.TrimSpace(s); s == "" {
			continue
		}
		if start, _ := m[startKey].(string); strings.TrimSpace(start) != "" {
			s += "@" + strings.TrimSpace(start)
		}
		out = append(out, s)
	}
	return out
}

// PoolSpecSchedules lists the schedules of spec.mirroring.snapshotSchedules of a stored pool, each its interval
// and, when it declares one, "@" and its startTime.
func PoolSpecSchedules(pool map[string]any) []string {
	return schedulesOf(dig(pool, "spec", "mirroring", "snapshotSchedules"), "startTime")
}

// PoolStatusSchedules lists the pool-level schedules Ceph runs, as Rook's status.snapshotScheduleStatus lists
// them (interval and, when Ceph gives one, "@" and its start_time): the entries that name no RADOS namespace and
// no image. Rook resets exactly these to the spec's as soon as the spec lists any (Rook 1.21,
// EnableSnapshotSchedules).
func PoolStatusSchedules(pool map[string]any) []string {
	entries, _ := dig(pool, "status", "snapshotScheduleStatus", "snapshotSchedules").([]any)
	var out []string
	for _, entry := range entries {
		m, _ := entry.(map[string]any)
		if ns, _ := m["namespace"].(string); ns != "" {
			continue
		}
		if image, _ := m["image"].(string); image != "" {
			continue
		}
		out = append(out, schedulesOf(m["items"], "start_time")...)
	}
	return out
}

// SchedulesNotKept lists the schedules of have that keep does not hold (SameSchedule), each once, in order.
func SchedulesNotKept(have, keep []string) []string {
	var out []string
	for _, h := range have {
		held := false
		for _, k := range append(append([]string{}, keep...), out...) {
			if SameSchedule(h, k) {
				held = true
				break
			}
		}
		if !held {
			out = append(out, h)
		}
	}
	return out
}

// PoolNativeSchedules lists the pool-level schedules made outside Rook: those its status lists and its spec
// does not declare (docs/specs/mirroring-adoption.md, criteria 3 and 4).
func PoolNativeSchedules(pool map[string]any) []string {
	return SchedulesNotKept(PoolStatusSchedules(pool), PoolSpecSchedules(pool))
}

// PoolStatusBehind says Rook's status of a stored pool whose mirroring is enabled cannot be trusted yet to list
// the pool's snapshot schedules: the status was last written for an older generation of the resource
// (status.observedGeneration under metadata.generation), or Rook has not reported the pool's mirroring since the
// spec enabled it (R4 of docs/specs/mirroring-adoption.md: the status lists schedules only while it is). A pool
// whose mirroring is not enabled is not behind: its status says nothing and nothing waits for it. A generation
// either side does not give is no evidence of lag.
func PoolStatusBehind(pool map[string]any) bool {
	if !PoolMirroringEnabled(pool) {
		return false
	}
	generation, _ := dig(pool, "metadata", "generation").(float64)
	observed, _ := dig(pool, "status", "observedGeneration").(float64)
	if generation > 0 && observed > 0 && observed < generation {
		return true
	}
	return !poolMirroringReported(pool)
}

// poolMirroringReported says Rook's mirroring check has written the pool's status: one of its three fields is
// there. Rook writes them as empty objects when the check finds nothing to say (a pool with no peer and no
// schedule), and that is a report: only a status that lacks all three has not been checked since the spec
// enabled the mirroring. Reading an empty object as "not yet" would hold such a pool for good.
func poolMirroringReported(pool map[string]any) bool {
	for _, key := range []string{"mirroringInfo", "mirroringStatus", "snapshotScheduleStatus"} {
		if _, ok := dig(pool, "status", key).(map[string]any); ok {
			return true
		}
	}
	return false
}

// PoolStatusCheckedAt is status.mirroringInfo.lastChecked of a stored pool: when Rook last read the pool's peers.
// ok is false when the document has none (or none that parses), and callers then keep reading the peers as they are.
func PoolStatusCheckedAt(pool map[string]any) (checked time.Time, ok bool) {
	raw, _ := dig(pool, "status", "mirroringInfo", "lastChecked").(string)
	checked, err := time.Parse(time.RFC3339, raw)
	return checked, err == nil
}

// StatusRefresh says whether the peers a stored pool's status lists are older than Cefiro's last pairing or unpairing
// write of the pool, which landed writeAge ago (the time since its reservation closed: it landed before then, so a
// check made while the reservation was open may still predate it), and so may be the peers from before it: Rook refreshes
// status.mirroringInfo only every StatusCheckInterval, while Cefiro's annotation reaches the inventory at once. It is
// false when the status has no lastChecked, when it was read after the write, and when the write is older than
// StatusRefreshWindow. refreshIn is roughly how long until Rook's next check, never negative.
func StatusRefresh(pool map[string]any, writeAge time.Duration, now time.Time) (pending bool, refreshIn time.Duration) {
	checked, ok := PoolStatusCheckedAt(pool)
	if !ok || writeAge < 0 || writeAge > StatusRefreshWindow || !checked.Before(now.Add(-writeAge)) {
		return false, 0
	}
	return true, max(0, checked.Add(StatusCheckInterval).Sub(now))
}

// StatusRefreshWording says when Rook's status refreshes, for a note: "in about 25 seconds", or "shortly" when its
// check is due.
func StatusRefreshWording(refreshIn time.Duration) string {
	if refreshIn <= 0 {
		return "shortly"
	}
	return fmt.Sprintf("in about %d seconds", int(math.Ceil(refreshIn.Seconds())))
}
