package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"
)

// The ceph_mirroring collection (docs/specs/mirroring.md, criteria 2 to 7):
// for every RBD pool and RADOS namespace whose mirror mode is not disabled, the
// mode, site, peers, summary and the status of each mirrored image, on its own
// cadence (mirroring.Cadence) and within its own budget
// (mirroring.CollectionBudget). The librbd reads are behind
// cephcontract.RBDMirrorReader; this file bounds, parses and cuts what they
// return, and has no CGO.
//
// Like the snapshot inventory it runs in the automatic collector's own loop
// (observeMirroring), never in a collect: every collect reports the last
// observation, which the unchanged-digest rule then does not resend.

// Codes of PoolReport.Error. They never carry Ceph's error text.
const (
	mirrorErrBudget = "budget_exceeded"
	mirrorErrRead   = "read_failed"
)

// mirrorState is one namespace's last observation and when it was taken.
type mirrorState struct {
	fsid    string
	at      time.Time
	payload json.RawMessage
}

// mirrorObservations keeps, per namespace, the last observation. Guarded by mu.
type mirrorObservations struct {
	mu   sync.Mutex
	byNS map[string]*mirrorState
}

func (m *mirrorObservations) get(namespace string) *mirrorState {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.byNS[namespace]
}

func (m *mirrorObservations) put(namespace string, st *mirrorState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.byNS == nil {
		m.byNS = map[string]*mirrorState{}
	}
	m.byNS[namespace] = st
}

func (m *mirrorObservations) forget(namespace string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.byNS, namespace)
}

// reportedMirroring is the observation every collect reports: the last one, or
// nil when none was ever taken.
func (c *CephStateCollector) reportedMirroring(namespace, fsid string) json.RawMessage {
	m := &c.mirrors
	m.mu.Lock()
	defer m.mu.Unlock()
	if st := m.byNS[namespace]; st != nil {
		if st.fsid == fsid {
			return st.payload
		}
		delete(m.byNS, namespace)
	}
	return nil
}

// observeMirroring takes the namespace's observation when one is due and
// reports whether it stored a new one. A connection whose client cannot read
// mirroring (no cephcontract.RBDMirrorReader) is never observed, so the agent
// advertises ceph-mirroring-v1 only with a reader (criterion 7).
func (c *CephStateCollector) observeMirroring(ctx context.Context, namespace string) bool {
	now := time.Now()
	if st := c.mirrors.get(namespace); st != nil && now.Sub(st.at) < mirroring.Cadence {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, mirroring.CollectionBudget)
	defer cancel()
	lease, err := c.acquireConn(ctx, namespace)
	if err != nil {
		c.logger.Debug("mirroring observation skipped: no Ceph connection", "namespace", namespace, "error", err)
		return false
	}
	defer lease.release()
	reader, ok := lease.entry.client.(cephcontract.RBDMirrorReader)
	if !ok {
		return false
	}
	client := discoveryTraceClient{CephReader: lease.entry.client}
	fsid, err := liveFSID(ctx, client)
	if err != nil {
		c.logger.Debug("mirroring observation has no cluster identity", "namespace", namespace, "error", err)
		return false
	}
	poolsRaw, err := c.readSnapshotPools(ctx, client)
	if err != nil {
		c.logger.Debug("mirroring observation skipped: the pool listing is not usable", "namespace", namespace, "error", err)
		return false
	}
	obs := c.observeMirroringPools(ctx, client, reader, rbdPoolNames(poolsRaw), now)
	obs.FSID = fsid
	raw, err := json.Marshal(obs)
	if err != nil {
		c.logger.Warn("failed to marshal the mirroring observation", "namespace", namespace)
		return false
	}
	c.mirrors.put(namespace, &mirrorState{fsid: fsid, at: now, payload: raw})
	return true
}

// observeMirroringPools builds the observation of the given RBD pools.
//
//   - A pool that no longer exists (ENOENT) has no entry; one with no mirrored
//     namespace has none either.
//   - A pool whose namespaces cannot be listed, or any of whose namespaces
//     cannot be read, is reported with an error code and no namespaces:
//     incomplete, never absent (criterion 5). So is every pool the budget ended
//     before.
//   - No more than MaxImagesPerNamespace images are listed per namespace and
//     MaxImagesPerCluster per observation; a namespace cut at either says so.
func (c *CephStateCollector) observeMirroringPools(ctx context.Context, lister cephcontract.CephReader, reader cephcontract.RBDMirrorReader, pools []string, now time.Time) mirroring.Observation {
	obs := mirroring.Observation{Protocol: mirroring.Protocol, CollectedAt: now.UTC(), Pools: []mirroring.PoolReport{}}
	listed := 0
	for _, pool := range pools {
		if ctx.Err() != nil {
			obs.Pools = append(obs.Pools, incompleteMirrorPool(pool, mirrorErrBudget))
			continue
		}
		report, ok := c.observeMirroringPool(ctx, lister, reader, pool, &listed, &obs.Truncated)
		if ok {
			obs.Pools = append(obs.Pools, report)
		}
	}
	return obs
}

func incompleteMirrorPool(pool, code string) mirroring.PoolReport {
	return mirroring.PoolReport{Pool: pool, Error: code, Namespaces: []mirroring.NamespaceReport{}}
}

// observeMirroringPool reports whether the pool has an entry.
func (c *CephStateCollector) observeMirroringPool(ctx context.Context, lister cephcontract.CephReader, reader cephcontract.RBDMirrorReader, pool string, listed *int, clusterTruncated *bool) (mirroring.PoolReport, bool) {
	namespaces, err := lister.RBDNamespaces(ctx, pool)
	if cephcontract.IsNotFound(err) {
		return mirroring.PoolReport{}, false
	}
	if err != nil {
		c.logger.Warn("mirroring observation incomplete: listing the pool's RBD namespaces failed", "pool", pool, "code", mirrorErrorCode(err))
		return incompleteMirrorPool(pool, mirrorErrorCode(err)), true
	}
	report := mirroring.PoolReport{Pool: pool, Namespaces: []mirroring.NamespaceReport{}}
	// A pool that ends without rows must not keep the quota its namespaces took.
	poolListed, poolTruncated := *listed, false
	for _, namespace := range namespaces {
		limit := min(mirroring.MaxImagesPerNamespace, max(mirroring.MaxImagesPerCluster-poolListed, 0))
		raw, err := reader.RBDMirrorNamespace(ctx, pool, namespace, limit)
		switch {
		case cephcontract.IsNotFound(err) && namespace == "":
			return mirroring.PoolReport{}, false
		case cephcontract.IsNotFound(err):
			continue
		case err != nil:
			c.logger.Warn("mirroring observation incomplete: reading the namespace failed", "pool", pool, "namespace", namespace, "code", mirrorErrorCode(err))
			return incompleteMirrorPool(pool, mirrorErrorCode(err)), true
		case raw.Mode == "" || raw.Mode == "disabled":
			continue
		}
		ns := buildMirrorNamespace(namespace, raw, limit)
		poolListed += len(ns.Images)
		if ns.Truncated && limit < mirroring.MaxImagesPerNamespace {
			poolTruncated = true
		}
		report.Namespaces = append(report.Namespaces, ns)
	}
	if len(report.Namespaces) == 0 {
		return report, false
	}
	*listed = poolListed
	*clusterTruncated = *clusterTruncated || poolTruncated
	return report, true
}

// mirrorErrorCode is the fixed code of a failed read.
func mirrorErrorCode(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return mirrorErrBudget
	default:
		if code, ok := cephcontract.ErrorCode(err); ok {
			return "errno_" + strconv.Itoa(-code)
		}
		return mirrorErrRead
	}
}

// buildMirrorNamespace turns the raw answer into the namespace's report, with
// at most limit images (criteria 3 to 5).
func buildMirrorNamespace(namespace string, raw cephcontract.RBDMirrorNamespace, limit int) mirroring.NamespaceReport {
	ns := mirroring.NamespaceReport{
		Namespace:       namespace,
		Mode:            raw.Mode,
		SiteName:        raw.SiteName,
		MirrorUUID:      raw.MirrorUUID,
		Peers:           make([]mirroring.Peer, 0, len(raw.Peers)),
		States:          raw.States,
		Images:          []mirroring.Image{},
		UnmirroredCount: len(raw.Unmirrored),
		Unmirrored:      []string{},
	}
	if ns.States == nil {
		ns.States = map[string]int{}
	}
	for _, p := range raw.Peers {
		ns.Peers = append(ns.Peers, mirroring.Peer{UUID: p.UUID, SiteName: p.SiteName, MirrorUUID: p.MirrorUUID, Direction: p.Direction, ClientName: p.ClientName})
	}
	for _, img := range raw.Images {
		if len(ns.Images) >= limit {
			break
		}
		ns.Images = append(ns.Images, buildMirrorImage(img))
	}
	ns.Truncated = raw.MirroredImages > len(ns.Images)
	ns.Unmirrored = append(ns.Unmirrored, raw.Unmirrored[:min(len(raw.Unmirrored), mirroring.MaxUnmirroredNames)]...)
	return ns
}

func buildMirrorImage(img cephcontract.RBDMirrorImage) mirroring.Image {
	out := mirroring.Image{Name: img.Name, GlobalID: img.GlobalID, Mode: img.Mode, Primary: img.Primary, State: img.State, Sites: make([]mirroring.Site, 0, len(img.Sites))}
	for _, s := range img.Sites {
		out.Sites = append(out.Sites, mirroring.Site{
			MirrorUUID: s.MirrorUUID, State: s.State, Up: s.Up,
			Description: mirroring.CutDescription(s.Description), LastUpdate: s.LastUpdate,
			Replay: parseReplay(s.Description),
		})
	}
	return out
}

// parseReplay reads the JSON object a site description carries: the whole
// description, or the object embedded in it as librbd writes it ("replaying,
// {...}"). It is nil when none parses, and the description stays as text
// (criterion 3). A field that is absent or not a number or numeric string
// (replay_state: a string) is left unset.
func parseReplay(description string) *mirroring.Replay {
	start, end := strings.Index(description, "{"), strings.LastIndex(description, "}")
	if start < 0 || end <= start {
		return nil
	}
	var fields map[string]any
	if json.Unmarshal([]byte(description[start:end+1]), &fields) != nil || fields == nil {
		return nil
	}
	r := &mirroring.Replay{}
	r.LocalSnapshotTimestamp = replayInt(fields["local_snapshot_timestamp"])
	r.RemoteSnapshotTimestamp = replayInt(fields["remote_snapshot_timestamp"])
	r.EntriesBehindPrimary = replayInt(fields["entries_behind_primary"])
	if f, ok := replayNumber(fields["bytes_per_second"]); ok {
		r.BytesPerSecond = &f
	}
	if s, ok := fields["replay_state"].(string); ok {
		r.ReplayState = s
	}
	return r
}

// replayNumber is a finite number, or a numeric string of one. ParseFloat
// accepts "NaN" and "Inf", which json.Marshal refuses: one such field would
// drop the whole mirroring observation, so it is no number.
func replayNumber(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	}
	return 0, false
}

// replayInt is a replayNumber that an int64 holds; converting one outside that
// range is implementation-defined, so it is left unset.
func replayInt(v any) *int64 {
	f, ok := replayNumber(v)
	if !ok || f < math.MinInt64 || f >= math.MaxInt64 {
		return nil
	}
	n := int64(f)
	return &n
}

// forgetMirroring drops a released namespace's observation.
func (c *CephStateCollector) forgetMirroring(namespace string) { c.mirrors.forget(namespace) }
