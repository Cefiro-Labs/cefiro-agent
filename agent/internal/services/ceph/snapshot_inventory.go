// CSI snapshot inventory. Assembles the real Ceph-side snapshot list the API
// correlates against the K8s VolumeSnapshot CRs: RBD snapshot images via
// librbd (native/rbd_snapshots.go) plus CephFS subvolume snapshots via the
// volumes mgr module. One `{"snapshots":[...],"collected_at":...}` blob, full
// overwrite (like device_health / rbd_inventory) — no per-row reconciliation.
//
// The walk runs off the collection goroutine, in the automatic collector's
// own loop (walkSnapshots), with its own cadence (SnapshotInventoryInterval)
// and a budget per round (SnapshotInventoryBudget). A walk resumes across
// rounds: it keeps what it read per RBD pool and per CephFS filesystem, an
// RBD pool resumes after the last image it read, a filesystem after the last
// group and subvolume it read, and the walk publishes only once every pool and
// filesystem has a complete pass in it. What cannot be read keeps the walk
// unpublished and is retried, backing off while a round cannot progress; a
// pool, filesystem or group deleted since the walk listed it is dropped. A
// collect, the automatic one and the diagnostic one alike, never walks: it
// reports the last published blob. The walk shares the snapshot removals'
// scope: a snapshot rbd_snap_rm or cephfs_snap_rm could never target (a
// custom-prefixed volume, a name outside their charset) is out of scope, not
// listed.

package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
)

const (
	// SnapshotInventoryBudget bounds one round of a namespace's snapshot walk.
	// Every image read is bounded on its own (cephcontract.RadosCommandTimeout);
	// a walk the budget cuts short resumes on the next round (walkSnapshots).
	SnapshotInventoryBudget = 2 * time.Minute
	// SnapshotInventoryInterval is the snapshot walk's own cadence. The walk
	// costs one librbd read per CSI snapshot image and one mgr command per
	// CephFS subvolume, so it does not run on every collect; a snapshot
	// removal through the agent triggers it early.
	SnapshotInventoryInterval = 10 * time.Minute
	// SnapshotInventoryRetry is how long the snapshot walk waits after a round
	// that could not progress (a pool, filesystem, group or subvolume could not
	// be read and nothing else was left, or the budget ran out before anything
	// was read), doubling with each such round in a row up to
	// SnapshotInventoryInterval.
	SnapshotInventoryRetry = 30 * time.Second
)

// snapshotInventoryState is one namespace's snapshot walk bookkeeping.
type snapshotInventoryState struct {
	// payload is the last published inventory, stamped with collected_at,
	// the time its walk started; nil until a walk completes.
	payload json.RawMessage
	// groups is the fs_subvolume_groups document of the last walk that ended or was held back
	// (stamped with its start); nil until one does.
	groups      json.RawMessage
	completedAt time.Time
	// lastStart and epoch are when the last walk that ended started and the
	// manager's snapshot-removal epoch at that moment. The next walk is due
	// SnapshotInventoryInterval after lastStart, or as soon as a removal
	// moves the epoch: a walk claims the epoch only once it ends, so one
	// that cannot finish leaves the removal's re-walk pending.
	lastStart time.Time
	epoch     uint64
	// walk is the walk in progress, resumed by the next round; nil between
	// walks.
	walk *snapshotWalk
	// retryAt holds the next round back after rounds that could not progress;
	// stuck counts them in a row. Both reset once a round progresses or a
	// walk ends.
	retryAt time.Time
	stuck   int
	// fsid is the confirmed Ceph identity the walk and the payload were read
	// under. A different live identity under the same namespace means the
	// cluster was replaced: the previous cursor and publication are dropped.
	fsid string
}

// due reports whether the walk loop owes the namespace a round.
func (st *snapshotInventoryState) due(now time.Time, epoch uint64, interval time.Duration) bool {
	if now.Before(st.retryAt) {
		return false
	}
	return st.walk != nil || st.lastStart.IsZero() || st.epoch != epoch || now.Sub(st.lastStart) >= interval
}

// holdBack backs the next round off after one that could not progress:
// SnapshotInventoryRetry after the first, doubling with each one in a row up
// to ceiling (the walk interval). It returns the wait.
func (st *snapshotInventoryState) holdBack(now time.Time, ceiling time.Duration) time.Duration {
	wait := ceiling
	if st.stuck < 16 {
		wait = min(SnapshotInventoryRetry<<st.stuck, ceiling)
	}
	st.stuck++
	st.retryAt = now.Add(wait)
	return wait
}

// progressed clears the backoff after a round that progressed.
func (st *snapshotInventoryState) progressed() {
	st.stuck, st.retryAt = 0, time.Time{}
}

// snapshotWalk is one walk over a namespace's RBD pools and CephFS
// filesystems, listed when it started. It is resumable: rounds advance it
// until every unit is done.
type snapshotWalk struct {
	started     time.Time
	epoch       uint64
	pools       []*rbdPoolPass
	filesystems []*cephfsPass
	// used is the serialized size of the rows read so far, bounded by
	// maxSnapshotInventoryBytes.
	used int
	// reads counts the reads that advanced the walk; a round that adds none
	// made no progress.
	reads int
	// relist asks the next round to list the pools and filesystems again
	// before resuming, after a round in which something could not be read: a
	// unit deleted since the walk listed it is dropped instead of retried
	// until the agent restarts.
	relist bool
	// warned holds the units already logged at Warn in this walk.
	warned map[string]bool
}

// rbdPoolPass is the walk of one RBD unit, a (pool, namespace): its snapshot
// images, listed once inside that namespace, are read in order, and an
// interrupted pass resumes at next. The walk lists a pool as one unit still to
// expand (expand): its first round lists the pool's RBD namespaces, the unit
// becomes the default namespace's and one unit per other namespace follows it.
type rbdPoolPass struct {
	pool      string
	namespace string
	expand    bool
	listed    bool
	images    []string
	next      int
	snapshotRows
}

func (p *rbdPoolPass) done() bool { return p.listed && p.next >= len(p.images) }

// cephfsPass is the walk of one CephFS filesystem: its subvolume groups,
// listed once, then each group's subvolumes, then each subvolume's snapshots,
// one mgr command each and in order. An interrupted pass resumes at the first
// group or subvolume it has not read; one that could not be read is set aside
// and retried first on the next round.
type cephfsPass struct {
	fs     string
	listed bool
	// groups are the groups whose subvolumes are still to be listed;
	// subvolumes, those whose snapshots are still to be listed.
	groups     []string
	subvolumes []cephfsSubvolume
	// relistGroups asks for the groups to be listed again before a group
	// whose subvolumes could not be listed is retried: a group the listing no
	// longer has was removed and is dropped.
	relistGroups bool
	// entries are the filesystem's groups as listed, with what the walk read
	// of each (fs_subvolume_groups).
	entries []*fsGroupEntry
	snapshotRows
}

// cephfsSubvolume is a subvolume of the walk, in its group.
type cephfsSubvolume struct{ group, name string }

func (f *cephfsPass) done() bool { return f.listed && len(f.groups) == 0 && len(f.subvolumes) == 0 }

// snapshotRows are the rows a unit of the walk read and their serialized size,
// each row counted once, as it is added.
type snapshotRows struct {
	rows  []snapshotInventoryEntry
	bytes int
}

// overflowed reports whether the rows read exceed what may be published.
func (w *snapshotWalk) overflowed() bool { return w.used > maxSnapshotInventoryBytes }

// addRow appends one row to a unit's rows and counts its serialized size, with
// its separator, in the unit and in the walk.
func (w *snapshotWalk) addRow(unit *snapshotRows, row snapshotInventoryEntry) {
	raw, _ := json.Marshal(row)
	unit.bytes += len(raw) + 1
	w.used += len(raw) + 1
	unit.rows = append(unit.rows, row)
}

// forget drops the rows of a unit found deleted and uncounts them.
func (w *snapshotWalk) forget(unit *snapshotRows) {
	w.used -= unit.bytes
	*unit = snapshotRows{}
}

// snapshotInventoryDocument is the snapshot_inventory blob. collected_at is
// when the walk that produced the list started, so a consumer can tell the
// inventory's age: between walks the same blob is re-reported. The fields are
// in the order the blob always had (a sorted map wrote it before).
type snapshotInventoryDocument struct {
	CollectedAt string                   `json:"collected_at"`
	Snapshots   []snapshotInventoryEntry `json:"snapshots"`
}

// payload is the blob of a complete walk, encoded once: the pools in listing
// order, then the filesystems. A complete read is published even when empty,
// so the API's overwrite can retract deleted snapshots. Nil when marshalling
// fails.
func (w *snapshotWalk) payload() json.RawMessage {
	n := 0
	for _, p := range w.pools {
		n += len(p.rows)
	}
	for _, f := range w.filesystems {
		n += len(f.rows)
	}
	doc := snapshotInventoryDocument{CollectedAt: w.started.UTC().Format(time.RFC3339), Snapshots: make([]snapshotInventoryEntry, 0, n)}
	for _, p := range w.pools {
		doc.Snapshots = append(doc.Snapshots, p.rows...)
	}
	for _, f := range w.filesystems {
		doc.Snapshots = append(doc.Snapshots, f.rows...)
	}
	b, err := json.Marshal(doc)
	if err != nil {
		return nil
	}
	return b
}

// walkSnapshots runs one round of the namespace's snapshot walk when one is
// due, and reports whether it published a new inventory. The round starts a
// walk (listing the pools and filesystems) or resumes the one in progress,
// and advances it for at most SnapshotInventoryBudget on the namespace's
// cached connection. A round that cannot progress holds the next one back
// (holdBack). Only the automatic collector's walk loop calls it.
func (c *CephStateCollector) walkSnapshots(ctx context.Context, namespace string) bool {
	now := time.Now()
	epoch := c.epochs.Epoch(namespace)
	c.inventoryMu.Lock()
	st := c.inventories[namespace]
	due := st == nil || st.due(now, epoch, c.snapshotInterval)
	c.inventoryMu.Unlock()
	if !due {
		return false
	}

	ctx, finish := startCephSpan(ctx, "ceph.discovery.snapshot_walk")
	var incomplete error
	defer func() { finish(incomplete) }()
	// A round ended by the loop's shutdown is neither counted nor held back.
	stopping := ctx.Done()
	ctx, cancel := context.WithTimeout(ctx, c.snapshotBudget)
	defer cancel()
	lease, err := c.acquireConn(ctx, namespace)
	if err != nil {
		c.logger.Debug("snapshot walk skipped: no Ceph connection", "namespace", namespace, "error", err)
		incomplete = err
		return false
	}
	defer lease.release()
	client := discoveryTraceClient{CephReader: lease.entry.client}

	// Bind the walk to the cluster that answers now: a replaced cluster must
	// not inherit the previous one's cursor or rows.
	liveID, idErr := liveFSID(ctx, client)
	if idErr != nil {
		incomplete = idErr
		c.logger.Debug("snapshot walk paused before reading its cursor", "namespace", namespace, "error", idErr)
		return false
	}
	st, walk, reads, ok := c.beginOrResumeWalk(ctx, client, namespace, liveID, now, epoch, stopping)
	if !ok {
		incomplete = errSnapshotWalkIncomplete
		return false
	}
	complete, failed := c.advanceSnapshotWalk(ctx, client, walk)
	var payload json.RawMessage
	if complete {
		payload = walk.payload()
	}
	// A walk ends once every unit is done, or once its rows exceed what may be
	// published; an oversized one is not retried before the interval.
	ended := complete || walk.overflowed()
	progressed := walk.reads > reads
	// A round that cannot progress is held back: what is left could not be
	// read while the budget lasted, or the budget ran out before anything was
	// read. One the budget cut short after reading something resumes on the
	// next round.
	stuck := !ended && !isClosed(stopping) && (!progressed || (failed && ctx.Err() == nil))
	walk.relist = walk.relist || failed
	// The subvolume groups document is published whenever the walk ends or is held back, complete or
	// not: a group that could not be read is incomplete in it, never carried over from an earlier walk.
	var groups json.RawMessage
	if ended || stuck {
		groups = walk.groupsPayload()
	}

	round := walkRound{walk: walk, payload: payload, groups: groups, ended: ended, stuck: stuck, failed: failed, progressed: progressed}
	wait, kept := c.settleWalkRound(namespace, st, round)
	if !kept {
		// Released while walking: the namespace's state is gone.
		return false
	}
	published, roundErr := c.logWalkRound(namespace, round, wait, isClosed(stopping))
	incomplete = roundErr
	return published
}

// beginOrResumeWalk returns the namespace's walk to advance this round: the
// one in progress (relisting its units when a failed read asked for it), or a
// new one started from the pool and filesystem listings. reads is the count
// of reads the resumed walk had already made. It reports false when no walk
// could be started: the pool or filesystem listing was not readable, and the
// next walk is held back unless the loop is stopping.
func (c *CephStateCollector) beginOrResumeWalk(ctx context.Context, client CephReader, namespace, fsid string, now time.Time, epoch uint64, stopping <-chan struct{}) (st *snapshotInventoryState, walk *snapshotWalk, reads int, ok bool) {
	c.inventoryMu.Lock()
	if st = c.inventories[namespace]; st == nil || st.fsid != fsid {
		st = &snapshotInventoryState{fsid: fsid}
		c.inventories[namespace] = st
	}
	walk = st.walk
	c.inventoryMu.Unlock()
	if walk != nil {
		if walk.relist {
			c.relistSnapshotUnits(ctx, client, namespace, walk)
		}
		return st, walk, walk.reads, true
	}
	c.logger.Debug(collectingResourceLog, "namespace", namespace, "resource", "snapshot_inventory")
	poolsRaw, poolsErr := c.readSnapshotPools(ctx, client)
	if poolsErr != nil {
		c.logger.Warn("snapshot walk: the pool listing is not authoritative; not starting a walk", "namespace", namespace, "error", poolsErr)
	} else {
		walk = c.startSnapshotWalk(ctx, client, poolsRaw, epoch, now)
	}
	if walk != nil {
		return st, walk, 0, true
	}
	if !isClosed(stopping) {
		c.inventoryMu.Lock()
		wait := st.holdBack(time.Now(), c.snapshotInterval)
		c.inventoryMu.Unlock()
		c.countIncompleteWalk(namespace, "the pool or filesystem listing could not be read; the next walk starts in "+wait.String())
	}
	return st, nil, 0, false
}

// walkRound is what one round of a walk found.
type walkRound struct {
	walk               *snapshotWalk
	payload, groups    json.RawMessage
	ended, stuck       bool
	failed, progressed bool
}

// settleWalkRound records the round in the namespace's state: the published
// inventory and groups, and whether the walk ended, is held back (wait is
// then the hold-back) or resumes next round. It reports false when the
// namespace was released meanwhile and nothing was recorded.
func (c *CephStateCollector) settleWalkRound(namespace string, st *snapshotInventoryState, r walkRound) (wait time.Duration, kept bool) {
	c.inventoryMu.Lock()
	defer c.inventoryMu.Unlock()
	if c.inventories[namespace] != st {
		return 0, false
	}
	if r.payload != nil {
		st.payload, st.completedAt = r.payload, r.walk.started
	}
	if r.groups != nil {
		st.groups = r.groups
	}
	switch {
	case r.ended:
		st.lastStart, st.epoch, st.walk = r.walk.started, r.walk.epoch, nil
		st.progressed()
	case r.stuck:
		st.walk = r.walk
		wait = st.holdBack(time.Now(), c.snapshotInterval)
	default:
		st.walk = r.walk
		st.progressed()
	}
	return wait, true
}

// logWalkRound says how the round ended and reports whether it published a
// new inventory; incomplete is the span's error when the round could not
// publish for a reason other than its budget.
func (c *CephStateCollector) logWalkRound(namespace string, r walkRound, wait time.Duration, stopping bool) (published bool, incomplete error) {
	retry := "the next round retries it"
	if r.stuck {
		retry = "the walk retries it in " + wait.String()
	}
	switch {
	case r.payload != nil:
		c.logger.Debug(collectedResourceLog, "namespace", namespace, "resource", "snapshot_inventory", "bytes", len(r.payload))
		return true, nil
	case r.ended:
		incomplete = errSnapshotWalkIncomplete
		c.countIncompleteWalk(namespace, fmt.Sprintf("the inventory exceeds %d bytes or could not be encoded; the next walk is due after the interval", maxSnapshotInventoryBytes))
	case stopping:
		c.logger.Debug("snapshot walk round ended by shutdown", "namespace", namespace)
	case r.failed:
		incomplete = errSnapshotWalkIncomplete
		c.countIncompleteWalk(namespace, "a pool, filesystem, group or subvolume could not be read; "+retry)
	case !r.progressed:
		incomplete = errSnapshotWalkIncomplete
		c.countIncompleteWalk(namespace, "the round's budget ran out before it read anything; "+retry)
	default:
		c.logger.Debug("snapshot walk round used its budget; the next round resumes it", "namespace", namespace)
	}
	return false, incomplete
}

// isClosed reports whether done is closed, without waiting.
func isClosed(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// errSnapshotWalkIncomplete marks the trace span of a walk round that could
// not publish for a reason other than its budget, or that read nothing within
// it.
var errSnapshotWalkIncomplete = errors.New("snapshot walk incomplete")

// countIncompleteWalk counts a walk round that could not publish for a
// reason other than its own budget, or that read nothing within it, and says
// why (at most once a minute).
func (c *CephStateCollector) countIncompleteWalk(namespace, reason string) {
	metrics.LogDrop(c.logger, metrics.DropCeph, "snapshot_walk_incomplete", "snapshot inventory walk incomplete; reporting the last complete inventory", "namespace", namespace, "reason", reason)
}

// walkUnitFailed logs a pool, filesystem, group or subvolume the walk could
// not read: at Warn the first time in the walk, then at Debug, since the walk
// keeps retrying it.
func (c *CephStateCollector) walkUnitFailed(w *snapshotWalk, key, msg string, args ...any) {
	if w.warned[key] {
		c.logger.Debug(msg, args...)
		return
	}
	if w.warned == nil {
		w.warned = make(map[string]bool)
	}
	w.warned[key] = true
	c.logger.Warn(msg, args...)
}

// readSnapshotPools reads the pool listing the walk derives its RBD pools
// from. A failed, malformed or names-only response is an error, never an
// empty inventory.
func (c *CephStateCollector) readSnapshotPools(ctx context.Context, client CephReader) (json.RawMessage, error) {
	read := radosResource("osd_pools")
	out, _, err := client.MonCommand(ctx, marshalCephArgs(c.logger, read.Prefix, read.Args))
	switch {
	case err != nil:
		return nil, err
	case !validPoolDetail(out):
		return nil, errors.New("the pool listing has no pool detail")
	}
	return out, nil
}

// listSnapshotFilesystems lists the CephFS filesystems (`fs volume ls`). A row
// without a name is an error: an unreadable listing is never an empty one.
func listSnapshotFilesystems(ctx context.Context, client CephReader) ([]string, error) {
	var volumes []struct {
		Name string `json:"name"`
	}
	if err := mgrJSONCommand(ctx, client, map[string]any{"prefix": "fs volume ls"}, &volumes); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(volumes))
	for _, vol := range volumes {
		if vol.Name == "" {
			return nil, fmt.Errorf("%w: unnamed filesystem", errMgrDecode)
		}
		names = append(names, vol.Name)
	}
	return names, nil
}

// startSnapshotWalk lists the units of a new walk: the RBD pools of poolsRaw,
// a pool listing readSnapshotPools accepted, and the CephFS filesystems (`fs
// volume ls`), each inside the removal scope. Nil when the filesystem listing
// is not authoritative: an unreadable listing is never an empty one.
func (c *CephStateCollector) startSnapshotWalk(ctx context.Context, client CephReader, poolsRaw json.RawMessage, epoch uint64, now time.Time) *snapshotWalk {
	filesystems, err := listSnapshotFilesystems(ctx, client)
	if err != nil {
		c.logger.Warn("cephfs snapshot inventory: 'fs volume ls' failed; snapshot inventory will not be published this cycle", "error", err)
		return nil
	}
	w := &snapshotWalk{started: now, epoch: epoch}
	for _, pool := range rbdPoolNames(poolsRaw) {
		if !cephNamePattern.MatchString(pool) {
			c.logger.Debug("rbd snapshot inventory: pool name outside the snapshot removal scope; skipped", "pool", pool)
			continue
		}
		w.pools = append(w.pools, &rbdPoolPass{pool: pool, expand: true})
	}
	for _, fs := range filesystems {
		if !cephNamePattern.MatchString(fs) {
			c.logger.Debug("cephfs snapshot inventory: filesystem name outside the snapshot removal scope; skipped", "fs", fs)
			continue
		}
		w.filesystems = append(w.filesystems, &cephfsPass{fs: fs})
	}
	return w
}

// relistSnapshotUnits lists the pools and filesystems again before a round
// resumes a walk in which something could not be read, and drops the units
// the listings no longer have: deleted since the walk listed them, they would
// be retried until the agent restarts. A unit listed since is left for the
// next walk. A listing that cannot be read keeps every unit, and the next
// round lists again.
func (c *CephStateCollector) relistSnapshotUnits(ctx context.Context, client CephReader, namespace string, w *snapshotWalk) {
	poolsRaw, err := c.readSnapshotPools(ctx, client)
	if err != nil {
		c.logger.Debug("snapshot walk: the pool listing could not be read again; keeping every pool and filesystem", "namespace", namespace, "error", err)
		return
	}
	filesystems, err := listSnapshotFilesystems(ctx, client)
	if err != nil {
		c.logger.Debug("snapshot walk: 'fs volume ls' could not be read again; keeping every pool and filesystem", "namespace", namespace, "error", err)
		return
	}
	w.relist = false
	pools := rbdPoolNames(poolsRaw)
	w.pools = slices.DeleteFunc(w.pools, func(p *rbdPoolPass) bool {
		if slices.Contains(pools, p.pool) {
			return false
		}
		c.logger.Debug("snapshot walk: pool deleted since the walk listed it; dropped", "namespace", namespace, "pool", p.pool)
		w.forget(&p.snapshotRows)
		w.reads++
		return true
	})
	w.filesystems = slices.DeleteFunc(w.filesystems, func(f *cephfsPass) bool {
		if slices.Contains(filesystems, f.fs) {
			return false
		}
		c.logger.Debug("snapshot walk: filesystem removed since the walk listed it; dropped", "namespace", namespace, "fs", f.fs)
		w.forget(&f.snapshotRows)
		w.reads++
		return true
	})
}

// advanceSnapshotWalk advances every unit that is not done until ctx (the
// round's budget) ends. complete reports every unit done within the byte
// bound; failed reports something that could not be read while the budget
// lasted.
func (c *CephStateCollector) advanceSnapshotWalk(ctx context.Context, client CephReader, w *snapshotWalk) (complete, failed bool) {
	complete = true
	// Indexed: expanding a pool inserts its namespaces' units after it, which
	// this round goes on to advance.
	for i := 0; i < len(w.pools); i++ {
		p := w.pools[i]
		if p.done() {
			continue
		}
		done, unitFailed := c.advanceRBDPool(ctx, client, w, p)
		complete, failed = complete && done, failed || unitFailed
	}
	for _, f := range w.filesystems {
		if f.done() {
			continue
		}
		done, unitFailed := c.advanceCephFS(ctx, client, w, f)
		complete, failed = complete && done, failed || unitFailed
	}
	return complete && !w.overflowed(), failed
}

// advanceRBDPool expands a pool into its namespaces' units on its first round,
// lists the unit's snapshot images (opened in its namespace), then reads them
// one native call each from where the last round stopped. A pool whose
// namespace listing answers ENOENT was deleted after the walk listed it: done,
// with no rows. A namespace whose image listing answers ENOENT was removed
// since: done, with no rows. An image deleted after the listing (ENOENT) is omitted; one
// whose read fails or times out otherwise is listed without metadata. A read
// the round's budget cut short is read again when the pass resumes.
func (c *CephStateCollector) advanceRBDPool(ctx context.Context, client CephReader, w *snapshotWalk, p *rbdPoolPass) (done, failed bool) {
	if p.expand {
		if ctx.Err() != nil {
			return false, false
		}
		namespaces, err := client.RBDNamespaces(ctx, p.pool)
		switch {
		case err != nil && ctx.Err() != nil:
			return false, false
		case cephcontract.IsNotFound(err):
			c.logger.Debug("rbd snapshot inventory: pool deleted after the listing", "pool", p.pool)
			p.expand, p.listed = false, true
			w.reads++
			return true, false
		case err != nil:
			c.walkUnitFailed(w, "pool/"+p.pool, "rbd snapshot inventory: listing the pool's RBD namespaces failed; the walk retries it", "pool", p.pool, "error", err)
			return false, true
		}
		// The default namespace is the unit itself; the others follow it, in
		// the listing's order. A name outside the removal scope is skipped.
		var extra []*rbdPoolPass
		for _, namespace := range namespaces {
			switch {
			case namespace == "":
			case !cephNamePattern.MatchString(namespace):
				c.logger.Debug("rbd snapshot inventory: namespace name outside the snapshot removal scope; skipped", "pool", p.pool, "namespace", namespace)
			default:
				extra = append(extra, &rbdPoolPass{pool: p.pool, namespace: namespace})
			}
		}
		if i := slices.Index(w.pools, p); i >= 0 {
			w.pools = slices.Insert(w.pools, i+1, extra...)
		}
		p.expand = false
		w.reads++
	}
	if !p.listed {
		if ctx.Err() != nil {
			return false, false
		}
		images, err := client.RBDSnapshotImages(ctx, p.pool, p.namespace)
		switch {
		case err != nil && ctx.Err() != nil:
			return false, false
		case cephcontract.IsNotFound(err):
			c.logger.Debug("rbd snapshot inventory: pool or namespace deleted after the listing", "pool", p.pool, "namespace", p.namespace)
			images = nil
		case err != nil:
			c.walkUnitFailed(w, "pool/"+p.pool+"/"+p.namespace, "rbd snapshot inventory: listing the namespace's snapshot images failed; the walk retries it", "pool", p.pool, "namespace", p.namespace, "error", err)
			return false, true
		}
		p.images, p.listed = images, true
		w.reads++
	}
	for p.next < len(p.images) {
		if ctx.Err() != nil || w.overflowed() {
			return false, false
		}
		name := p.images[p.next]
		entry, err := client.RBDSnapshotImage(ctx, p.pool, p.namespace, name)
		if ctx.Err() != nil {
			return false, false
		}
		p.next++
		w.reads++
		switch {
		case cephcontract.IsNotFound(err):
			continue
		case err != nil:
			c.logger.Debug("rbd snapshot inventory: reading a snapshot image failed; listed without metadata", "pool", p.pool, "namespace", p.namespace, "image", name, "error", err)
			entry = RBDSnapEntry{Name: name, Kind: cephcontract.RBDSnapKindClone}
		}
		if inRBDRemovalScope(entry) {
			w.addRow(&p.snapshotRows, rbdSnapshotRow(p.pool, p.namespace, entry))
		}
	}
	return true, false
}

// advanceCephFS lists the filesystem's groups on its first round, then each
// group's subvolumes and each subvolume's snapshots, one mgr command each,
// from where the last round stopped. ENOENT for the group listing means the
// filesystem was removed after the walk listed it (the volumes module answers
// it only for a filesystem that does not exist): done, with no rows. A group
// or subvolume that cannot be read is set aside and retried first on the next
// round, so the rest of the filesystem is still read; a group set aside is
// retried only if a new group listing still has it.
func (c *CephStateCollector) advanceCephFS(ctx context.Context, client CephReader, w *snapshotWalk, f *cephfsPass) (done, failed bool) {
	if !f.listed || f.relistGroups {
		if finished, done, failed := c.listCephFSGroups(ctx, client, w, f); finished {
			return done, failed
		}
	}

	var heldGroups []string
	var heldSubvolumes []cephfsSubvolume
	defer func() {
		f.groups = append(heldGroups, f.groups...)
		f.subvolumes = append(heldSubvolumes, f.subvolumes...)
		f.relistGroups = f.relistGroups || len(heldGroups) > 0
	}()
	for len(f.subvolumes) > 0 || len(f.groups) > 0 {
		if ctx.Err() != nil || w.overflowed() {
			break
		}
		if len(f.subvolumes) > 0 {
			subvolume := f.subvolumes[0]
			read, ok := c.readCephFSSubvolume(ctx, client, w, f, subvolume)
			if !read {
				break
			}
			if !ok {
				heldSubvolumes = append(heldSubvolumes, subvolume)
			}
			f.subvolumes = f.subvolumes[1:]
			continue
		}
		group := f.groups[0]
		subvolumes, outcome := c.openCephFSGroup(ctx, client, w, f, group)
		switch outcome {
		case groupAborted:
			return false, len(heldGroups)+len(heldSubvolumes) > 0
		case groupUnreadable:
			heldGroups = append(heldGroups, group)
		default:
			f.subvolumes = subvolumes
		}
		f.groups = f.groups[1:]
	}
	held := len(heldGroups)+len(heldSubvolumes) > 0
	return !held && len(f.subvolumes) == 0 && len(f.groups) == 0, held
}

// listCephFSGroups reads the filesystem's group listing: the first one, or a
// relist after a group failed. finished is true when advanceCephFS returns
// with done and failed as given: the round's budget ended, the filesystem was
// removed (done, no rows), or the listing could not be read (failed).
func (c *CephStateCollector) listCephFSGroups(ctx context.Context, client CephReader, w *snapshotWalk, f *cephfsPass) (finished, done, failed bool) {
	if ctx.Err() != nil || w.overflowed() {
		return true, false, false
	}
	groups, err := listSubvolumeGroups(ctx, client, f.fs)
	switch {
	case err != nil && ctx.Err() != nil:
		return true, false, false
	case cephcontract.IsNotFound(err):
		c.logger.Debug("cephfs snapshot inventory: filesystem removed after the listing", "fs", f.fs)
		w.forget(&f.snapshotRows)
		f.groups, f.subvolumes, f.entries, f.listed, f.relistGroups = nil, nil, nil, true, false
		w.reads++
		return true, true, false
	case err != nil:
		c.walkUnitFailed(w, "fs/"+f.fs, "cephfs snapshot inventory: 'fs subvolumegroup ls' failed; the walk retries it", "fs", f.fs, "error", err)
		return true, false, true
	}
	if f.listed {
		f.groups = slices.DeleteFunc(f.groups, func(group string) bool { return !slices.Contains(groups, group) })
		f.entries = slices.DeleteFunc(f.entries, func(e *fsGroupEntry) bool { return !slices.Contains(groups, e.group) })
	} else {
		f.groups = groups
		f.entries = make([]*fsGroupEntry, 0, len(groups))
		for _, group := range groups {
			f.entries = append(f.entries, &fsGroupEntry{group: group})
		}
	}
	f.listed, f.relistGroups = true, false
	w.reads++
	return false, false, false
}

// groupOutcome is how reading one group's info and subvolume listing ended.
type groupOutcome int

const (
	// groupOpened: the group's subvolumes were listed.
	groupOpened groupOutcome = iota
	// groupUnreadable: the group is set aside and retried on a later round.
	groupUnreadable
	// groupAborted: the round's budget ended first.
	groupAborted
)

// openCephFSGroup reads a group's info and lists its subvolumes in the
// removal scope.
func (c *CephStateCollector) openCephFSGroup(ctx context.Context, client CephReader, w *snapshotWalk, f *cephfsPass, group string) ([]cephfsSubvolume, groupOutcome) {
	if e := f.entry(group); e != nil && !c.readGroupInfo(ctx, client, f.fs, e) {
		return nil, groupAborted
	}
	subvolumes, total, err := listGroupSubvolumes(ctx, client, f.fs, group)
	switch {
	case err != nil && ctx.Err() != nil:
		return nil, groupAborted
	case err != nil:
		c.walkUnitFailed(w, "group/"+f.fs+"/"+group, "cephfs snapshot inventory: 'fs subvolume ls' failed; the walk retries it", "fs", f.fs, "group", group, "error", err)
		return nil, groupUnreadable
	}
	if e := f.entry(group); e != nil {
		e.listed, e.subvolumes = true, total
	}
	w.reads++
	return subvolumes, groupOpened
}

// listGroupSubvolumes lists a group's subvolumes inside the removal scope (a
// subvolume outside it costs no snapshot listing) and counts all of them,
// those outside it too. The group was listed, so a failure, ENOENT included, is
// an unreadable group, never an empty one, and so is a row without a name.
func listGroupSubvolumes(ctx context.Context, client CephReader, fs, group string) ([]cephfsSubvolume, int, error) {
	var rows []struct {
		Name string `json:"name"`
	}
	if err := mgrJSONCommand(ctx, client, map[string]any{"prefix": "fs subvolume ls", "vol_name": fs, "group_name": group}, &rows); err != nil {
		return nil, 0, err
	}
	subvolumes := make([]cephfsSubvolume, 0, len(rows))
	for _, row := range rows {
		switch {
		case row.Name == "":
			return nil, 0, fmt.Errorf("%w: unnamed subvolume", errMgrDecode)
		case isCSIObjectName(row.Name, cephcontract.CSIVolPrefix):
			subvolumes = append(subvolumes, cephfsSubvolume{group: group, name: row.Name})
		}
	}
	return subvolumes, len(rows), nil
}

// readCephFSSubvolume lists one subvolume's snapshots into the pass's rows.
// read is false when the round's budget ended first; ok is false when the
// subvolume could not be read. ENOENT means the subvolume was removed after
// the listing, with its snapshots: a genuine absence. Any other failure is
// unreadable, logged at Warn with the filesystem, group and subvolume, unless
// `fs clone status` says it is a clone that is not complete, which holds no
// snapshots.
func (c *CephStateCollector) readCephFSSubvolume(ctx context.Context, client CephReader, w *snapshotWalk, f *cephfsPass, sv cephfsSubvolume) (read, ok bool) {
	snapshots, err := listCephFSSnapshots(ctx, client, f.fs, sv.name, sv.group)
	switch {
	case err != nil && ctx.Err() != nil:
		return false, false
	case cephcontract.IsNotFound(err):
		c.logger.Debug("cephfs snapshot inventory: subvolume removed after the listing", "fs", f.fs, "group", sv.group, "subvolume", sv.name)
		w.reads++
		return true, true
	case err != nil:
		if !errors.Is(err, errMgrDecode) && cloneNotComplete(ctx, client, f.fs, sv.group, sv.name) {
			c.logger.Debug("cephfs snapshot inventory: subvolume is a clone that is not complete; it holds no snapshots", "fs", f.fs, "group", sv.group, "subvolume", sv.name, "error", err)
			w.reads++
			return true, true
		}
		if ctx.Err() != nil {
			return false, false
		}
		c.walkUnitFailed(w, "subvolume/"+f.fs+"/"+sv.group+"/"+sv.name, "cephfs snapshot inventory: 'fs subvolume snapshot ls' failed; the walk retries it", "fs", f.fs, "group", sv.group, "subvolume", sv.name, "error", err)
		return true, false
	}
	w.reads++
	for _, snapshot := range snapshots {
		if !isCSIObjectName(snapshot.Name, cephcontract.CSISnapPrefix) {
			continue
		}
		w.addRow(&f.snapshotRows, snapshotInventoryEntry{ID: strings.TrimPrefix(snapshot.Name, cephcontract.CSISnapPrefix), CephName: snapshot.Name, Backend: "cephfs", Filesystem: f.fs, Subvolume: sv.name, SourceVolume: sv.name, Kind: "cephfs"})
		if w.overflowed() {
			// The walk ends unpublished; the subvolume is not read in full.
			return false, false
		}
	}
	return true, true
}

// rbdSnapshotRow is the inventory row of one RBD snapshot.
func rbdSnapshotRow(pool, namespace string, e RBDSnapEntry) snapshotInventoryEntry {
	return snapshotInventoryEntry{
		Namespace:    &namespace,
		ID:           strings.TrimPrefix(e.Name, cephcontract.CSISnapPrefix),
		CephName:     e.Name,
		Backend:      "rbd",
		Pool:         pool,
		SourceImage:  e.SourceImage,
		SourceVolume: e.SourceVolume,
		Kind:         e.Kind,
		SizeBytes:    e.SizeBytes,
		CreatedAt:    formatSnapTime(e.CreatedAt),
	}
}

// snapshotInventoryFor returns both cached documents only for the cluster
// whose status this collect read. A replacement makes a fresh walk due.
func (c *CephStateCollector) snapshotInventoryFor(namespace, fsid string) (json.RawMessage, json.RawMessage) {
	c.inventoryMu.Lock()
	defer c.inventoryMu.Unlock()
	if st := c.inventories[namespace]; st != nil {
		if st.fsid == fsid {
			return st.payload, st.groups
		}
		delete(c.inventories, namespace)
	}
	return nil, nil
}

// forgetSnapshotInventory drops a released namespace's inventory state.
func (c *CephStateCollector) forgetSnapshotInventory(namespace string) {
	c.inventoryMu.Lock()
	delete(c.inventories, namespace)
	c.inventoryMu.Unlock()
}

// Bound the complete inventory by bytes; the report transport fragments it.
const maxSnapshotInventoryBytes = 64 << 20

// snapshotInventoryEntry is one row of the snapshot_inventory payload. The JSON
// tags are the LOCKED wire contract shared with the API/UI — do not rename.
type snapshotInventoryEntry struct {
	ID       string `json:"id"`
	CephName string `json:"ceph_name"`
	Backend  string `json:"backend"`
	Pool     string `json:"pool"`
	// Namespace is the RBD namespace of the entry's pool the snapshot lives in,
	// "" for the default one. A row from an agent without the capability has no
	// such field, and the API reads it as the default namespace. Nil (omitted) on
	// a CephFS row.
	Namespace   *string `json:"namespace,omitempty"`
	Filesystem  string  `json:"filesystem"`
	Subvolume   string  `json:"subvolume"`
	SourceImage string  `json:"source_image"`
	// SourceVolume is the csi-vol-<uuid> image (RBD) or subvolume (CephFS) the
	// snapshot ultimately belongs to — the PVC's backing store. For an RBD clone
	// snapshot this is the parent volume, NOT the intermediate clone image.
	SourceVolume string `json:"source_volume"`
	// Kind: "clone" (RBD child-clone image — the CSI norm), "direct" (RBD snapshot
	// straight on the volume image; the walk no longer lists those, older agents
	// did) or "cephfs" (subvolume snapshot).
	Kind string `json:"kind"`
	// SizeBytes is nil (JSON null) when the size was not observed: the CephFS
	// walk never reads it, and a failed RBD image read leaves it unknown. The
	// API/UI render null as "—" and 0 as an observed "0 B".
	SizeBytes *uint64 `json:"size_bytes"`
	CreatedAt string  `json:"created_at"`
}

// inRBDRemovalScope reports whether rbd_snap_rm accepts the row's snapshot: a
// `csi-snap-` name of a clone or direct snapshot whose source volume, when it
// has one, is a `csi-vol-` image. A clone without a source (flattened, or its
// parent unread) is in scope; a clone of a custom-prefixed volume is not.
func inRBDRemovalScope(e RBDSnapEntry) bool {
	switch {
	case !isCSIObjectName(e.Name, cephcontract.CSISnapPrefix):
		return false
	case e.SourceVolume == "":
		return e.Kind == cephcontract.RBDSnapKindClone
	default:
		return (e.Kind == cephcontract.RBDSnapKindClone || e.Kind == cephcontract.RBDSnapKindDirect) &&
			isCSIObjectName(e.SourceVolume, cephcontract.CSIVolPrefix)
	}
}

// listSubvolumeGroups returns the filesystem's subvolume groups. Ceph's own
// internal directories ("_nogroup", "_deleting", ...) start with "_" and hold
// no Ceph-CSI subvolumes, so they are left out. A row without a name is an
// error: an unreadable listing is never an empty one.
func listSubvolumeGroups(ctx context.Context, client CephReader, volume string) ([]string, error) {
	var rows []struct {
		Name string `json:"name"`
	}
	if err := mgrJSONCommand(ctx, client, map[string]any{"prefix": "fs subvolumegroup ls", "vol_name": volume}, &rows); err != nil {
		return nil, err
	}
	groups := make([]string, 0, len(rows))
	for _, row := range rows {
		switch {
		case row.Name == "":
			return nil, fmt.Errorf("%w: unnamed subvolume group", errMgrDecode)
		case strings.HasPrefix(row.Name, "_"):
			continue
		default:
			groups = append(groups, row.Name)
		}
	}
	return groups, nil
}

// cloneIncompleteStates are the `fs clone status` states (the volumes module's
// SubvolumeStates) of a clone whose copy has not completed. Such a subvolume
// answers EAGAIN to every operation but clone status, cancel and forced
// removal, and cannot hold snapshots.
var cloneIncompleteStates = map[string]bool{"pending": true, "in-progress": true, "failed": true, "canceled": true}

// cloneNotComplete reports whether `fs clone status` says the subvolume is a
// clone that is not complete. Every other answer is false (fail-closed):
// complete, snapshot-retained, an unknown state, a subvolume that is not a
// clone (ENOTSUP), a malformed reply or any error.
func cloneNotComplete(ctx context.Context, client CephReader, volume, group, subvolume string) bool {
	res, _, err := cephCommand(ctx, client, map[string]any{"prefix": "fs clone status", "vol_name": volume, "clone_name": subvolume, "group_name": group})
	if err != nil {
		return false
	}
	var reply struct {
		Status struct {
			State string `json:"state"`
		} `json:"status"`
	}
	if json.Unmarshal(res, &reply) != nil {
		return false
	}
	return cloneIncompleteStates[reply.Status.State]
}

// errMgrDecode distinguishes malformed replies from successful empty inventories.
var errMgrDecode = errors.New("mgr command reply did not decode")

type cephfsSnapshotName struct {
	Name string `json:"name"`
}

func listCephFSSnapshots(ctx context.Context, client CephReader, fs, subvolume, group string) ([]cephfsSnapshotName, error) {
	var rows []cephfsSnapshotName
	err := mgrJSONCommand(ctx, client, map[string]any{"prefix": "fs subvolume snapshot ls", "vol_name": fs, "sub_name": subvolume, "group_name": group}, &rows)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if row.Name == "" {
			return nil, fmt.Errorf("%w: unnamed snapshot", errMgrDecode)
		}
	}
	return rows, nil
}

// mgrJSONCommand dispatches a JSON command of a manager module (cephCommand:
// it goes to a monitor, which forwards it to the active manager) and
// unmarshals the result, a JSON array, into out. A decode failure is wrapped
// in errMgrDecode; a dispatch failure is returned raw.
func mgrJSONCommand(ctx context.Context, client CephReader, cmd map[string]any, out any) error {
	res, _, err := cephCommand(ctx, client, cmd)
	if err != nil {
		return err
	}
	trimmed := bytes.TrimSpace(res)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return fmt.Errorf("%w: expected a JSON inventory array", errMgrDecode)
	}
	if err := json.Unmarshal(res, out); err != nil {
		return fmt.Errorf("%w: %w", errMgrDecode, err)
	}
	return nil
}

// formatSnapTime renders a librbd create timestamp as RFC3339 UTC, or "" when
// the read failed (zero time).
func formatSnapTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}
