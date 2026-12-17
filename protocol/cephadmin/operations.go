// Package cephadmin holds the canonical allow-list of native Ceph administrative
// operations. It is the single source of truth shared across the stack:
//
//   - the API handler validates inbound admin commands against it
//     (api/internal/handlers/http/ceph),
//   - the in-cluster agent's executor (agent/internal/services/ceph) maps each op
//     to a Ceph command, and a drift-guard test asserts its set matches Operations,
//   - the UI's typed contract mirrors it as a string union (via the swagger enum)
//     so operation literals are checked at compile time.
//
// It lives under pkg/ (not internal/) precisely so the separate agent module can
// import it.
package cephadmin

import (
	"errors"
	"regexp"
	"strconv"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

const InvalidCrashRetentionMessage = "keep must be a positive whole number of days"

// CrashRetentionDays is the minimum age of reports removed by a prune.
func CrashRetentionDays(raw string) (int, error) {
	days, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || days < 1 {
		return 0, errors.New(InvalidCrashRetentionMessage)
	}
	return days, nil
}

// Operations is the allow-list of native Ceph admin operation ids. Keep it sorted
// and in sync with the agent executor (agent/internal/services/ceph/admin.go) —
// the agent's TestAdminOpsMatchCanonical guards against drift.
var Operations = []string{
	"balancer_off",
	"balancer_on",
	"cephfs_snap_rm",
	"cephx_inspect",
	"crash_archive",
	"crash_archive_all",
	"crash_info",
	"crash_ls",
	"crash_prune",
	"crash_rm",
	"mds_fail",
	"mgr_fail",
	"mgr_module_disable",
	"mgr_module_enable",
	"mon_remove",
	"node_maintenance_inspect",
	"osd_crush_remove_host",
	"osd_deep_scrub",
	"osd_destroy",
	"osd_down",
	"osd_in",
	"osd_ok_to_stop",
	"osd_out",
	"osd_purge",
	"osd_reweight",
	"osd_safe_to_destroy",
	"osd_scrub",
	"osd_set_flag",
	"osd_unset_flag",
	"pg_deep_scrub",
	"pg_repair",
	"pg_scrub",
	"pool_deep_scrub",
	"pool_scrub",
	"pool_set",
	"rbd_qos_set",
	"rbd_snap_rm",
	"rbd_trash_purge",
	"rgw_bucket_link",
	"rgw_bucket_list",
	"rgw_bucket_quota_set",
	"rgw_bucket_ratelimit_get",
	"rgw_bucket_ratelimit_set",
	"rgw_bucket_remove",
	"rgw_bucket_stats",
	"rgw_bucket_traffic",
	"rgw_key_create",
	"rgw_key_remove",
	"rgw_multisite_get",
	"rgw_subuser_create",
	"rgw_subuser_modify",
	"rgw_subuser_remove",
	"rgw_swift_key_create",
	"rgw_user_create",
	"rgw_user_info",
	"rgw_user_list",
	"rgw_user_modify",
	"rgw_user_quota_get",
	"rgw_user_quota_set",
	"rgw_user_remove",
}

var opSet = func() map[string]struct{} {
	m := make(map[string]struct{}, len(Operations))
	for _, op := range Operations {
		m[op] = struct{}{}
	}
	return m
}()

// gatedOps are recognised operations reserved from generic passthrough (kept in
// Operations) but which the generic admin passthrough must NOT expose: they are
// irreversible and only safe behind a dedicated endpoint that enforces its own
// dependency gate and type-to-confirm. cephfs_snap_rm / rbd_snap_rm
// permanently destroy Ceph-side snapshot data; they are only safe behind the
// orphaned-snapshot endpoint, which verifies the target has no
// VolumeSnapshotContent and demands type-to-confirm.
//
// node_maintenance_inspect is gated too: it reads the facts of one node's
// maintenance plan (docs/specs/node-maintenance.md) and is dispatched only by
// the node-maintenance route's agent command, never from the generic
// passthrough.
//
// osd_crush_remove_host is gated too: it removes the CRUSH host bucket a
// retirement left empty, and only the OSD lifecycle's purging phase sends it
// (docs/specs/osd-lifecycle.md D10).
//
// The rgw_ operations are gated too: they have dedicated routes (the
// native users routes, docs/specs/rgw-admin-operations.md, R2), which gate them
// by the store's admin operations state, the managed-user check and the typed
// confirmation.
var gatedOps = func() map[string]struct{} {
	m := map[string]struct{}{"cephfs_snap_rm": {}, "rbd_snap_rm": {}, nodemaint.InspectOperation: {}, "osd_crush_remove_host": {}}
	for _, op := range rgwadmin.Operations {
		m[op] = struct{}{}
	}
	return m
}()

// IsAllowed reports whether op is a recognised admin operation.
func IsAllowed(op string) bool {
	_, ok := opSet[op]
	return ok
}

// IsGated reports whether op is reserved for its dedicated endpoint and must be
// rejected on the generic admin passthrough.
func IsGated(op string) bool {
	_, ok := gatedOps[op]
	return ok
}

// readOnlyOps are queries, not administrative actions: they read cluster state
// and change nothing. The UI issues them on page load (the crash panel lists
// crashes every time Maintenance opens), so auditing them buries real
// administrative actions under noise and puts "Ceph command: crash ls" markers
// on the timeline for something nobody did. The agent's executor reads this
// list too (agent/internal/services/ceph/admin.go): a read-only operation is
// followed by no re-collect, and a timeout of it is no unknown outcome.
var readOnlyOps = map[string]struct{}{
	"cephx_inspect":            {},
	"crash_info":               {},
	"crash_ls":                 {},
	"osd_ok_to_stop":           {},
	"osd_safe_to_destroy":      {},
	"rgw_bucket_list":          {},
	"rgw_bucket_ratelimit_get": {},
	"rgw_bucket_stats":         {},
	"rgw_bucket_traffic":       {},
	"rgw_multisite_get":        {},
	"rgw_user_info":            {},
	"rgw_user_list":            {},
	"rgw_user_quota_get":       {},

	nodemaint.InspectOperation: {},
}

// IsReadOnly reports whether op only reads cluster state, and so is not worth an
// audit entry.
func IsReadOnly(op string) bool {
	_, ok := readOnlyOps[op]
	return ok
}

// IrreversibleGuardCapability is advertised by agents that bind irreversible
// operations to CephAdminCommandRequest.expected_fsid and check their
// preconditions immediately before executing. The API refuses to send an
// irreversible operation to an agent that does not advertise it.
const IrreversibleGuardCapability = "ceph-irreversible-guard-v1"

// irreversibleOps cannot be undone from Cefiro or from Ceph: each one destroys
// data, an identity or a daemon's membership. Every request for one must carry
// the FSID of the cluster the user reviewed (expected_fsid), and the agent
// verifies that FSID and the operation's precondition before executing. The
// justification per operation lives in docs/specs/ceph-admin-operations.md.
//
//   - osd_destroy, osd_purge: wipe the OSD's cephx key and (purge) its CRUSH and
//     OSD-map entries; the data on that OSD is no longer reachable.
//   - osd_crush_remove_host: removes a CRUSH host bucket; Ceph cannot restore its
//     ID or its place in the hierarchy.
//   - mon_remove: drops a monitor from the monmap; with too few left the cluster
//     loses quorum.
//   - rbd_snap_rm, cephfs_snap_rm: delete snapshot data.
//   - rbd_trash_purge: deletes every expired image in the trash of a pool's
//     RBD namespace (the default one unless an argument names another).
//   - crash_rm, crash_prune: delete crash reports, the only record of a daemon
//     crash once the daemon has restarted.
var irreversibleOps = map[string]struct{}{
	"cephfs_snap_rm":        {},
	"crash_prune":           {},
	"crash_rm":              {},
	"mon_remove":            {},
	"osd_crush_remove_host": {},
	"osd_destroy":           {},
	"osd_purge":             {},
	"rbd_snap_rm":           {},
	"rbd_trash_purge":       {},
}

// IsIrreversible reports whether op permanently destroys data, an identity or
// cluster membership. An unknown operation is not irreversible: it is not
// allowed at all (IsAllowed).
func IsIrreversible(op string) bool {
	_, ok := irreversibleOps[op]
	return ok
}

var fsidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// NormalizeFSID returns the canonical (lower-case, trimmed) form of a Ceph
// cluster FSID and whether it is a well-formed UUID. Both the API (when it
// binds a request) and the agent (when it compares with the live cluster) use
// it, so a case or whitespace difference is never read as another cluster and
// an empty or malformed value never matches anything.
func NormalizeFSID(fsid string) (string, bool) {
	normalized := strings.ToLower(strings.TrimSpace(fsid))
	if !fsidPattern.MatchString(normalized) {
		return "", false
	}
	return normalized, true
}

// RequiredPermission separates routine operations from configuration and destructive
// mutations. Unknown and dedicated-route operations never acquire a weaker permit.
func RequiredPermission(op string) string {
	switch op {
	case "crash_ls", "crash_info", "osd_ok_to_stop", "osd_safe_to_destroy", "rgw_bucket_stats", "rgw_bucket_traffic",
		"rgw_bucket_list", "rgw_bucket_ratelimit_get":
		return "view"
	case "osd_scrub", "osd_deep_scrub", "pg_scrub", "pg_deep_scrub",
		"pool_scrub", "pool_deep_scrub", "crash_archive", "crash_archive_all", "mds_fail", "mgr_fail":
		return "operate"
	default:
		return "edit"
	}
}

// ExecutorClass says which executor of the agent runs an operation.
type ExecutorClass string

const (
	// ExecutorRADOS runs through the cluster's monitor command interface.
	ExecutorRADOS ExecutorClass = "rados"
	// ExecutorHTTP runs through the store's RGW Admin Ops API (rgw_ operations).
	ExecutorHTTP ExecutorClass = "http"
)

// Executor answers the executor class of an operation: HTTP for the rgw_
// operations of rgwadmin.Operations, RADOS for every other name.
func Executor(op string) ExecutorClass {
	if rgwadmin.IsOperation(op) {
		return ExecutorHTTP
	}
	return ExecutorRADOS
}
