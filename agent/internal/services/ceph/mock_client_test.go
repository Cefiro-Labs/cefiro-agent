package ceph

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// Test-only short names for cephcontract types.
type (
	CephClient          = CephAdminClient
	RBDTrashPurgeResult = cephcontract.RBDTrashPurgeResult
	RBDTrashPurgeItem   = cephcontract.RBDTrashPurgeItem
)

// mockCephClient is a configurable CephClient for unit tests.
type mockCephClient struct {
	info CephConnInfo

	// connectCtx is the context of the last Connect call, so tests can assert the
	// deadline the collector imposed.
	connectCtx context.Context
	connectErr error
	closeErr   error
	monErr     error
	// monErrBody is returned ALONGSIDE monErr. Ceph does this for real: `osd
	// ok-to-stop` answers rc -16 with the full JSON verdict in the body. Nil (the
	// default) keeps the plain "error, no output" behaviour every other test uses.
	monErrBody []byte

	// monByPrefix answers by prefix, the commands a manager module serves
	// included: the agent sends those to a monitor too.
	monByPrefix map[string][]byte
	// monErrByPrefix fails one mon command (with an optional body in
	// monByPrefix) while the rest answer, e.g. a guard query that errors or a
	// walk that dies partway instead of not starting at all.
	monErrByPrefix map[string]error

	rbdInv    *RBDPoolInventory
	rbdInvErr error
	// rbdSnaps is every pool's snapshot images; rbdSnapsErr fails their
	// listing and rbdSnapReadErr the read of one image. An image reads as a
	// clone, as the native reader returns every csi-snap- image.
	rbdSnaps       []RBDSnapEntry
	rbdSnapsErr    error
	rbdSnapReadErr map[string]error
	// rbdNamespacesByPool is a pool's RBD namespaces (default: only the
	// default one ""), rbdNamespacesErr fails the listing of a pool, and
	// rbdNamespaceStats / rbdNamespaceStatsErr answer "pool/namespace".
	// rbdSnapsByNamespace, when it has "pool/namespace", replaces rbdSnaps for
	// that unit; the namespaces it names are the only ones whose images list.
	rbdNamespacesByPool  map[string][]string
	rbdNamespacesErr     map[string]error
	rbdNamespaceStats    map[string]cephcontract.RBDNamespaceStats
	rbdNamespaceStatsErr map[string]error
	rbdSnapsByNamespace  map[string][]RBDSnapEntry
	rbdSnapsNamespaceErr map[string]error
	trashPurged          int
	trashErr             error
	trashCalls           int
	trashCallArgs        []string // "pool/namespace" per RBDTrashPurge call
	qosErr               error

	snapRmErr   error
	snapRmCalls []string // "pool/name/kind/source" per RBDSnapshotRemove call
	// snapRmNamespaces is the namespace of each RBDSnapshotRemove call.
	snapRmNamespaces []string

	mu        sync.Mutex
	connected bool
	// sentCmds records every decoded command payload, so a test can pin
	// the READ path's prefixes and argument keys against the mon's real
	// signatures (Ceph silently ignores an unknown key and returns rc 0).
	sentCmds []map[string]any
	// sentVia records, per entry of sentCmds, where it went: always "mon",
	// since the client has no manager path.
	sentVia []string
}

// sentCommands returns the commands issued so far.
func (m *mockCephClient) sentCommands() []map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]map[string]any(nil), m.sentCmds...)
}

func (m *mockCephClient) record(via string, req map[string]any) {
	m.mu.Lock()
	m.sentCmds = append(m.sentCmds, req)
	m.sentVia = append(m.sentVia, via)
	m.mu.Unlock()
}

// sentCommandsVia returns, per command issued so far, where it went.
func (m *mockCephClient) sentCommandsVia() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.sentVia...)
}

func newMockCephClient(info CephConnInfo) *mockCephClient {
	return &mockCephClient{
		info:           info,
		monByPrefix:    make(map[string][]byte),
		monErrByPrefix: make(map[string]error),
	}
}

func (m *mockCephClient) withDefaultCollectResponses() *mockCephClient {
	poolDetail := `[{"pool_name":"rbd","application_metadata":{"rbd":{}}}]`
	for _, prefix := range []string{
		"status", "mon dump", "mgr dump", "osd dump", "fs dump",
		"osd crush dump", "osd crush rule dump", "mon metadata", "mgr metadata",
		"osd metadata", "mds metadata", "df", "health", "pg stat", "pg dump_stuck",
		"osd pool ls", "osd df", "device ls",
	} {
		m.monByPrefix[prefix] = []byte(`{}`)
	}
	m.monByPrefix["osd pool ls"] = []byte(poolDetail)
	m.monByPrefix["fsid"] = fsidReply(testFSID)
	m.monByPrefix["status"] = fsidReply(testFSID)
	m.monByPrefix["device ls"] = []byte(`[{"devid":"ata_x","daemons":["osd.0"],"location":[{"host":"n1","dev":"sdb"}]}]`)
	for _, prefix := range []string{"balancer status", "osd pool autoscale-status", "osd pool stats", "service dump"} {
		m.monByPrefix[prefix] = []byte(`{}`)
	}
	m.monByPrefix["fs volume ls"] = []byte(`[]`)
	m.monByPrefix["fs subvolumegroup ls"] = []byte(`[{"name":"csi"}]`)
	return m
}

func (m *mockCephClient) Connect(ctx context.Context) error {
	m.mu.Lock()
	m.connectCtx = ctx
	m.mu.Unlock()
	if m.connectErr != nil {
		return m.connectErr
	}
	m.mu.Lock()
	m.connected = true
	m.mu.Unlock()
	return nil
}

// connectDeadline reports the deadline the caller imposed on the last Connect.
func (m *mockCephClient) connectDeadline() (time.Time, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.connectCtx == nil {
		return time.Time{}, false
	}
	return m.connectCtx.Deadline()
}

func (m *mockCephClient) Close(ctx context.Context) error {
	m.mu.Lock()
	m.connected = false
	m.mu.Unlock()
	return m.closeErr
}

func (m *mockCephClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	if m.monErr != nil {
		return m.monErrBody, "", m.monErr
	}
	var req map[string]any
	if err := json.Unmarshal(args, &req); err != nil {
		return nil, "", err
	}
	m.record("mon", req)
	prefix, _ := req["prefix"].(string)
	if err, ok := m.monErrByPrefix[prefix]; ok {
		return m.monByPrefix[prefix], "", err
	}
	if out, ok := m.monByPrefix[prefix]; ok {
		return out, "", nil
	}
	return []byte(`{}`), "", nil
}

// ManagerCommand answers like MonCommand, from the same tables, but records
// that the command went to the manager: osd destroy and osd purge are sent
// this way (managerOnlyPrefixes).
func (m *mockCephClient) ManagerCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	if m.monErr != nil {
		return m.monErrBody, "", m.monErr
	}
	var req map[string]any
	if err := json.Unmarshal(args, &req); err != nil {
		return nil, "", err
	}
	m.record("mgr", req)
	prefix, _ := req["prefix"].(string)
	if err, ok := m.monErrByPrefix[prefix]; ok {
		return m.monByPrefix[prefix], "", err
	}
	if out, ok := m.monByPrefix[prefix]; ok {
		return out, "", nil
	}
	return []byte(`{}`), "", nil
}

func (m *mockCephClient) RBDPerfImageStats(_ context.Context, sortBy string) ([]byte, error) {
	m.record("mgr", map[string]any{"prefix": "rbd perf image stats", "sort_by": sortBy})
	return []byte(`{}`), nil
}

func (m *mockCephClient) RBDPoolInventory(context.Context, string) (*RBDPoolInventory, error) {
	return m.rbdInv, m.rbdInvErr
}

func (m *mockCephClient) RBDNamespaces(_ context.Context, pool string) ([]string, error) {
	if err := m.rbdNamespacesErr[pool]; err != nil {
		return nil, err
	}
	if names, ok := m.rbdNamespacesByPool[pool]; ok {
		return names, nil
	}
	return []string{""}, nil
}

// RBDMirrorNamespace makes every mock a mirroring reader whose namespaces are
// not mirrored; tests that need mirroring wrap it (rbd_mirroring_test.go).
func (m *mockCephClient) RBDMirrorNamespace(context.Context, string, string, int) (cephcontract.RBDMirrorNamespace, error) {
	return cephcontract.RBDMirrorNamespace{Mode: "disabled"}, nil
}

func (m *mockCephClient) RBDNamespaceStats(_ context.Context, pool, namespace string) (cephcontract.RBDNamespaceStats, error) {
	if err := m.rbdNamespaceStatsErr[pool+"/"+namespace]; err != nil {
		return cephcontract.RBDNamespaceStats{}, err
	}
	return m.rbdNamespaceStats[pool+"/"+namespace], nil
}

// snapsOf is the snapshot images of a pool namespace.
func (m *mockCephClient) snapsOf(pool, namespace string) []RBDSnapEntry {
	if snaps, ok := m.rbdSnapsByNamespace[pool+"/"+namespace]; ok {
		return snaps
	}
	return m.rbdSnaps
}

func (m *mockCephClient) RBDSnapshotImages(_ context.Context, pool, namespace string) ([]string, error) {
	if err := m.rbdSnapsNamespaceErr[pool+"/"+namespace]; err != nil {
		return nil, err
	}
	if m.rbdSnapsErr != nil {
		return nil, m.rbdSnapsErr
	}
	snaps := m.snapsOf(pool, namespace)
	names := make([]string, 0, len(snaps))
	for _, e := range snaps {
		names = append(names, e.Name)
	}
	return names, nil
}

func (m *mockCephClient) RBDSnapshotImage(_ context.Context, pool, namespace, image string) (RBDSnapEntry, error) {
	if err := m.rbdSnapReadErr[image]; err != nil {
		return RBDSnapEntry{}, err
	}
	for _, e := range m.snapsOf(pool, namespace) {
		if e.Name == image {
			e.Kind = cephcontract.RBDSnapKindClone
			return e, nil
		}
	}
	return RBDSnapEntry{}, errENOENT
}

func (m *mockCephClient) RBDTrashPurge(_ context.Context, pool, namespace string) (RBDTrashPurgeResult, error) {
	m.mu.Lock()
	m.trashCalls++
	m.trashCallArgs = append(m.trashCallArgs, pool+"/"+namespace)
	m.mu.Unlock()
	return RBDTrashPurgeResult{Purged: m.trashPurged, Failed: []RBDTrashPurgeItem{}, Skipped: []RBDTrashPurgeItem{}}, m.trashErr
}

func (m *mockCephClient) RBDQoSSet(context.Context, string, string, string) error {
	return m.qosErr
}

func (m *mockCephClient) RBDSnapshotRemove(ctx context.Context, pool, namespace, name, kind, source string) error {
	m.mu.Lock()
	m.snapRmCalls = append(m.snapRmCalls, pool+"/"+name+"/"+kind+"/"+source)
	m.snapRmNamespaces = append(m.snapRmNamespaces, namespace)
	m.mu.Unlock()
	return m.snapRmErr
}

func readyConnInfo(ns string) CephConnInfo {
	return CephConnInfo{
		Namespace:   ns,
		ClusterName: "rook-ceph",
		MonHosts:    []string{"10.0.0.1:6789"},
		Username:    "client.admin",
		SecretKey:   "AQABCD==",
	}
}

func mgrWithConnInfoDeps(deps *testDependencies, info CephConnInfo) *CephConnManager {
	m := newTestConnManager(deps, nil, nil)
	m.mu.Lock()
	m.conns[info.Namespace] = &info
	m.mu.Unlock()
	return m
}
