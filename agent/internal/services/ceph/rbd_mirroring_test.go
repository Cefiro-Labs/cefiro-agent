package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"
)

// mirrorMock is a mock Ceph client that can read mirroring: raw namespace
// answers by "pool/namespace", an error by the same key, and the contexts and
// limits it was called with.
type mirrorMock struct {
	*mockCephClient
	ns    map[string]cephcontract.RBDMirrorNamespace
	errs  map[string]error
	calls []string
	limit map[string]int
	ctxs  []context.Context
}

func (m *mirrorMock) RBDMirrorNamespace(ctx context.Context, pool, namespace string, maxImages int) (cephcontract.RBDMirrorNamespace, error) {
	key := pool + "/" + namespace
	m.calls = append(m.calls, key)
	m.ctxs = append(m.ctxs, ctx)
	if m.limit == nil {
		m.limit = map[string]int{}
	}
	m.limit[key] = maxImages
	if err := m.errs[key]; err != nil {
		return cephcontract.RBDMirrorNamespace{}, err
	}
	return m.ns[key], nil
}

func newMirrorMock() *mirrorMock {
	return &mirrorMock{mockCephClient: newMockCephClient(CephConnInfo{}).withDefaultCollectResponses(),
		ns: map[string]cephcontract.RBDMirrorNamespace{}, errs: map[string]error{}}
}

func observe(t *testing.T, m *mirrorMock, pools ...string) mirroring.Observation {
	t.Helper()
	c, _, _, _, _ := newConnCacheHarness(t, "rook-ceph")
	return c.observeMirroringPools(context.Background(), m, m, pools, time.Unix(1700000000, 0))
}

func mirroredImages(n int) []cephcontract.RBDMirrorImage {
	images := make([]cephcontract.RBDMirrorImage, n)
	for i := range images {
		images[i] = cephcontract.RBDMirrorImage{Name: fmt.Sprintf("img-%05d", i), GlobalID: fmt.Sprintf("g-%d", i), Mode: "snapshot", State: "enabled"}
	}
	return images
}

// Criterion 2: for each RBD pool and each of its namespaces, the default one
// included, whose mirror mode is not disabled, the report holds the mode, the
// site, the peers, the summary and each mirrored image with its site statuses.
func TestMirroringObservationHoldsEveryMirroredNamespace(t *testing.T) {
	m := newMirrorMock()
	m.rbdNamespacesByPool = map[string][]string{"rbd": {"", "off", "team-a"}}
	m.ns["rbd/"] = cephcontract.RBDMirrorNamespace{
		Mode: "image", SiteName: "site-a", MirrorUUID: "uuid-a",
		Peers:  []cephcontract.RBDMirrorPeer{{UUID: "p1", SiteName: "site-b", MirrorUUID: "uuid-b", Direction: "rx-tx", ClientName: "client.rbd-mirror-peer"}},
		States: map[string]int{"replaying": 1},
		Images: []cephcontract.RBDMirrorImage{{Name: "vol", GlobalID: "g", Mode: "journal", Primary: true, State: "enabled",
			Sites: []cephcontract.RBDMirrorSite{{MirrorUUID: "uuid-b", State: "replaying", Up: true, Description: "replaying", LastUpdate: 7}}}},
		MirroredImages: 1,
	}
	m.ns["rbd/off"] = cephcontract.RBDMirrorNamespace{Mode: "disabled"}
	m.ns["rbd/team-a"] = cephcontract.RBDMirrorNamespace{Mode: "pool", SiteName: "site-a", MirrorUUID: "uuid-a"}
	obs := observe(t, m, "rbd")

	require.Equal(t, mirroring.Protocol, obs.Protocol)
	require.Len(t, obs.Pools, 1)
	require.Len(t, obs.Pools[0].Namespaces, 2, "the disabled namespace is not reported")
	def := obs.Pools[0].Namespaces[0]
	require.Equal(t, "", def.Namespace)
	require.Equal(t, "image", def.Mode)
	require.Equal(t, "site-a", def.SiteName)
	require.Equal(t, []mirroring.Peer{{UUID: "p1", SiteName: "site-b", MirrorUUID: "uuid-b", Direction: "rx-tx", ClientName: "client.rbd-mirror-peer"}}, def.Peers)
	require.Equal(t, map[string]int{"replaying": 1}, def.States)
	require.Equal(t, "vol", def.Images[0].Name)
	require.True(t, def.Images[0].Primary)
	require.Equal(t, mirroring.Site{MirrorUUID: "uuid-b", State: "replaying", Up: true, Description: "replaying", LastUpdate: 7, Replay: nil}, def.Images[0].Sites[0])
	require.Equal(t, "team-a", obs.Pools[0].Namespaces[1].Namespace)
}

// Criterion 2: a pool with no mirrored namespace has no entry, and a pool the
// listing no longer finds has none either.
func TestMirroringObservationOmitsPoolsWithoutMirroring(t *testing.T) {
	m := newMirrorMock()
	m.ns["rbd/"] = cephcontract.RBDMirrorNamespace{Mode: "disabled"}
	m.rbdNamespacesErr = map[string]error{"gone": cephcontract.NotStarted("enoent")}
	obs := observe(t, m, "rbd")
	require.Empty(t, obs.Pools)
}

// Criterion 2: the collection runs every mirroring.Cadence (2 minutes) within
// mirroring.CollectionBudget (20 s); between two, every collect reports the
// last observation.
func TestMirroringObservationRunsOnItsOwnCadenceAndBudget(t *testing.T) {
	require.Equal(t, 2*time.Minute, mirroring.Cadence)
	require.Equal(t, 20*time.Second, mirroring.CollectionBudget)

	const ns = "rook-ceph"
	deps := newTestDependencies()
	mock := newMirrorMock()
	mock.ns["rbd/"] = cephcontract.RBDMirrorNamespace{Mode: "pool", SiteName: "a"}
	deps.clientFactory = func(ci CephConnInfo) CephClient { mock.info = ci; return mock }
	c := collectorFor(mgrWithConnInfoDeps(deps, readyConnInfo(ns)), nil, 0)
	t.Cleanup(func() { _ = c.CloseConnections(context.Background()) })

	snap, err := c.Collect(context.Background(), ns)
	require.NoError(t, err)
	require.Nil(t, snap.CephMirroring, "no observation before the loop took one")

	require.True(t, c.observeMirroring(context.Background(), ns))
	deadline, ok := mock.ctxs[0].Deadline()
	require.True(t, ok)
	require.LessOrEqual(t, time.Until(deadline), mirroring.CollectionBudget)

	first, err := c.Collect(context.Background(), ns)
	require.NoError(t, err)
	require.Contains(t, string(first.CephMirroring), `"site_name":"a"`)

	require.False(t, c.observeMirroring(context.Background(), ns), "not due before the cadence")
	require.Len(t, mock.calls, 1)
	c.mirrors.get(ns).at = time.Now().Add(-mirroring.Cadence)
	require.True(t, c.observeMirroring(context.Background(), ns))
	require.Len(t, mock.calls, 2)

	mock.monByPrefix["status"] = fsidReply(otherFSID)
	moved, err := c.Collect(t.Context(), ns)
	require.NoError(t, err)
	require.Empty(t, moved.CephMirroring, "the replacement cannot report another cluster's peers")
	mock.monByPrefix["fsid"] = fsidReply(otherFSID)
	mock.ns["rbd/"] = cephcontract.RBDMirrorNamespace{Mode: "pool", SiteName: "new-site"}
	require.True(t, c.observeMirroring(t.Context(), ns))
	moved, err = c.Collect(t.Context(), ns)
	require.NoError(t, err)
	require.Contains(t, string(moved.CephMirroring), otherFSID)
	require.Contains(t, string(moved.CephMirroring), "new-site")

	c.forgetMirroring(ns)
	require.Nil(t, c.reportedMirroring(ns, otherFSID))
}

// Criterion 7: a connection whose client cannot read mirroring is never
// observed, so nothing is reported for it.
func TestMirroringIsNotCollectedWithoutAReader(t *testing.T) {
	deps := newTestDependencies()
	deps.clientFactory = func(ci CephConnInfo) CephClient {
		// Only the interface's methods: the mock's mirroring reader is hidden.
		return struct{ CephClient }{newMockCephClient(ci).withDefaultCollectResponses()}
	}
	c := collectorFor(mgrWithConnInfoDeps(deps, readyConnInfo("rook-ceph")), nil, 0)
	t.Cleanup(func() { _ = c.CloseConnections(context.Background()) })
	require.False(t, c.observeMirroring(context.Background(), "rook-ceph"))
	snap, err := c.Collect(context.Background(), "rook-ceph")
	require.NoError(t, err)
	require.Nil(t, snap.CephMirroring)
}

// Criterion 3: a description that holds a JSON object also gives the replay
// fields, as numbers or strings of their own; one that does not leaves them nil
// and stays as text.
func TestMirroringDescriptionParsesIntoReplay(t *testing.T) {
	r := parseReplay(`replaying, {"replay_state":"idle","remote_snapshot_timestamp":1700000100,"local_snapshot_timestamp":"1700000000","bytes_per_second":12.5,"entries_behind_primary":42}`)
	require.NotNil(t, r)
	assert.Equal(t, "idle", r.ReplayState)
	assert.EqualValues(t, 1700000100, *r.RemoteSnapshotTimestamp)
	assert.EqualValues(t, 1700000000, *r.LocalSnapshotTimestamp)
	assert.Equal(t, 12.5, *r.BytesPerSecond)
	assert.EqualValues(t, 42, *r.EntriesBehindPrimary)

	whole := parseReplay(`{"entries_behind_primary":"7"}`)
	require.NotNil(t, whole)
	assert.EqualValues(t, 7, *whole.EntriesBehindPrimary)
	assert.Nil(t, whole.BytesPerSecond, "an absent field stays null")

	for _, text := range []string{"", "replaying", "starting replay {", "{not json}", "[1,2]", "} {"} {
		assert.Nilf(t, parseReplay(text), "%q", text)
	}

	// "NaN" and "Inf" parse as floats, and json.Marshal refuses them: the field
	// stays unset and the observation still encodes. A count past int64 too.
	odd := parseReplay(`{"bytes_per_second":"NaN","entries_behind_primary":"+Inf","local_snapshot_timestamp":"-Inf","remote_snapshot_timestamp":"1e30"}`)
	require.NotNil(t, odd)
	assert.Nil(t, odd.BytesPerSecond)
	assert.Nil(t, odd.EntriesBehindPrimary)
	assert.Nil(t, odd.LocalSnapshotTimestamp)
	assert.Nil(t, odd.RemoteSnapshotTimestamp)
	_, err := json.Marshal(odd)
	require.NoError(t, err)

	img := buildMirrorImage(cephcontract.RBDMirrorImage{Name: "v", Sites: []cephcontract.RBDMirrorSite{{Description: "stopped: " + strings.Repeat("é", 400)}}})
	assert.Nil(t, img.Sites[0].Replay)
	assert.LessOrEqual(t, len(img.Sites[0].Description), mirroring.MaxDescriptionBytes, "cut at 512 bytes")
	assert.True(t, strings.HasPrefix(img.Sites[0].Description, "stopped: é"))
}

// Criterion 4: the report counts the images that are not mirrored and names
// the first 100.
func TestMirroringCountsUnmirroredImagesAndNamesTheFirst100(t *testing.T) {
	m := newMirrorMock()
	names := make([]string, 250)
	for i := range names {
		names[i] = fmt.Sprintf("plain-%03d", i)
	}
	m.ns["rbd/"] = cephcontract.RBDMirrorNamespace{Mode: "image", Unmirrored: names}
	ns := observe(t, m, "rbd").Pools[0].Namespaces[0]
	require.Equal(t, 250, ns.UnmirroredCount)
	require.Len(t, ns.Unmirrored, mirroring.MaxUnmirroredNames)
	require.Equal(t, names[:100], ns.Unmirrored)
}

// Criterion 5: at most 2,000 images per namespace and 10,000 per cluster are
// listed; past either bound the namespace says truncated and its counts still
// come from Ceph's summary.
func TestMirroringBoundsImagesPerNamespaceAndPerCluster(t *testing.T) {
	m := newMirrorMock()
	m.rbdNamespacesByPool = map[string][]string{"rbd": {"", "n1", "n2", "n3", "n4", "n5", "n6"}}
	for _, ns := range m.rbdNamespacesByPool["rbd"] {
		// Honour the limit as the native reader does.
		m.ns["rbd/"+ns] = cephcontract.RBDMirrorNamespace{Mode: "image", States: map[string]int{"replaying": 2500}, MirroredImages: 2500}
	}
	reader := &limitingMirror{mirrorMock: m}
	c, _, _, _, _ := newConnCacheHarness(t, "rook-ceph")
	obs := c.observeMirroringPools(context.Background(), m, reader, []string{"rbd"}, time.Now())

	namespaces := obs.Pools[0].Namespaces
	require.Len(t, namespaces, 7)
	total := 0
	for i, ns := range namespaces {
		total += len(ns.Images)
		require.True(t, ns.Truncated, "namespace %d", i)
		require.Equal(t, 2500, ns.States["replaying"], "the counts come from the summary, not from the cut list")
		require.LessOrEqual(t, len(ns.Images), mirroring.MaxImagesPerNamespace)
	}
	require.Equal(t, mirroring.MaxImagesPerCluster, total)
	require.Equal(t, 2000, len(namespaces[0].Images))
	require.Equal(t, 0, len(namespaces[6].Images))
	require.True(t, obs.Truncated, "the cluster bound was reached")
	require.Equal(t, 0, reader.limit["rbd/n6"], "the exhausted cluster budget is asked as 0 images")

	// A namespace that fits is not truncated.
	small := newMirrorMock()
	small.ns["rbd/"] = cephcontract.RBDMirrorNamespace{Mode: "image", Images: mirroredImages(3), MirroredImages: 3}
	one := observe(t, small, "rbd")
	require.False(t, one.Pools[0].Namespaces[0].Truncated)
	require.False(t, one.Truncated)
}

// limitingMirror trims a namespace's images to the limit it is asked, as the
// native reader does, and generates them.
type limitingMirror struct{ *mirrorMock }

func (l *limitingMirror) RBDMirrorNamespace(ctx context.Context, pool, namespace string, maxImages int) (cephcontract.RBDMirrorNamespace, error) {
	raw, err := l.mirrorMock.RBDMirrorNamespace(ctx, pool, namespace, maxImages)
	raw.Images = mirroredImages(min(raw.MirroredImages, maxImages))
	return raw, err
}

// Criterion 5: a pool whose read fails is reported incomplete with an error
// code and no namespaces; so is every pool the budget ended before.
func TestMirroringReportsAFailedPoolIncompleteNeverAbsent(t *testing.T) {
	m := newMirrorMock()
	m.rbdNamespacesByPool = map[string][]string{"bad": {"", "x"}, "listfail": {""}}
	m.ns["good/"] = cephcontract.RBDMirrorNamespace{Mode: "pool"}
	m.ns["bad/"] = cephcontract.RBDMirrorNamespace{Mode: "pool"}
	m.errs["bad/x"] = errors.New("secret-bearing text: key=AQD")
	m.rbdNamespacesErr = map[string]error{"listfail": context.DeadlineExceeded}
	obs := observe(t, m, "good", "bad", "listfail")

	require.Len(t, obs.Pools, 3)
	require.Empty(t, obs.Pools[0].Error)
	require.Equal(t, mirroring.PoolReport{Pool: "bad", Error: "read_failed", Namespaces: []mirroring.NamespaceReport{}}, obs.Pools[1])
	require.True(t, obs.Pools[1].Incomplete())
	require.Equal(t, "budget_exceeded", obs.Pools[2].Error)
	raw, err := json.Marshal(obs)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "AQD", "an error's text never reaches the report")

	// A budget that ended before a pool was reached.
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	c, _, _, _, _ := newConnCacheHarness(t, "rook-ceph")
	late := c.observeMirroringPools(ended, m, m, []string{"good"}, time.Now())
	require.Equal(t, "budget_exceeded", late.Pools[0].Error)
}

// A pool that fails after some namespaces publishes no rows, so the images
// those namespaces listed do not use the cluster's quota or mark it truncated.
func TestMirroringFailedPoolReturnsItsQuotaToTheCluster(t *testing.T) {
	m := newMirrorMock()
	m.rbdNamespacesByPool = map[string][]string{"bad": {"", "n1", "n2", "n3", "n4", "n5"}, "good": {""}}
	for _, ns := range m.rbdNamespacesByPool["bad"] {
		m.ns["bad/"+ns] = cephcontract.RBDMirrorNamespace{Mode: "image", MirroredImages: 2500}
	}
	m.errs["bad/n5"] = errors.New("read failed")
	m.ns["good/"] = cephcontract.RBDMirrorNamespace{Mode: "image", MirroredImages: 5}
	reader := &limitingMirror{mirrorMock: m}
	c, _, _, _, _ := newConnCacheHarness(t, "rook-ceph")
	obs := c.observeMirroringPools(context.Background(), m, reader, []string{"bad", "good"}, time.Now())

	require.Equal(t, "read_failed", obs.Pools[0].Error)
	require.Len(t, obs.Pools[1].Namespaces[0].Images, 5, "the healthy pool is not cut by the failed one")
	require.False(t, obs.Truncated)
}

var commentLines = regexp.MustCompile(`(?m)^\s*//.*$`)

// Criterion 6: no report, port or native source of the agent carries a peer's
// attributes: the report's JSON names no key or monitor host field, and no
// agent source outside tests calls the function that reads them.
func TestMirroringNeverCarriesAPeerCredential(t *testing.T) {
	m := newMirrorMock()
	m.ns["rbd/"] = cephcontract.RBDMirrorNamespace{Mode: "image",
		Peers: []cephcontract.RBDMirrorPeer{{UUID: "p", SiteName: "s", MirrorUUID: "m", Direction: "rx-only", ClientName: "client.rbd-mirror-peer"}}}
	raw, err := json.Marshal(observe(t, m, "rbd"))
	require.NoError(t, err)
	for _, forbidden := range []string{"mon_host", "mon_hosts", `"key"`, `"token"`, "attributes", "secret"} {
		require.NotContains(t, strings.ToLower(string(raw)), forbidden)
	}

	agentDir := filepath.Join("..", "..", "..")
	require.NoError(t, filepath.WalkDir(agentDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		src, err := os.ReadFile(path)
		require.NoError(t, err)
		code := commentLines.ReplaceAllString(string(src), "")
		require.NotContains(t, code, "GetAttributesMirrorPeerSite", path)
		require.NotContains(t, code, "MirrorPeerSiteAttributes", path)
		return nil
	}))
}
