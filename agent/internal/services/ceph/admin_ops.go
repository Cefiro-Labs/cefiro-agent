// The allow-list of native Ceph administrative operations: each entry
// validates its arguments and builds the typed command (or native step) the
// executor in admin.go runs. Only known operations with validated, well-typed
// parameters are ever forwarded to Ceph; free-form command strings are never
// accepted.

package ceph

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"
)

const poolBooleanEnum = "enum:0|1"

// pgIDPattern matches a Ceph placement-group id, e.g. "1.0" or "12.3af".
var pgIDPattern = regexp.MustCompile(`^[0-9]+\.[0-9a-fA-F]+$`)

// cephNamePattern is the single-token charset accepted for pool, filesystem,
// daemon (`mgr fail` / `mon remove`) and Ceph-CSI object names.
var cephNamePattern = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

// crashIDPattern validates a Ceph crash id, e.g.
// "2024-01-02T03:04:05.678901Z_8e0a5c9d-1234-...". Ceph builds it from an ISO
// timestamp plus a uuid, so the charset is [word chars, dot, colon, hyphen].
// The bounded length blocks junk and path-traversal-ish input before it reaches Ceph.
var crashIDPattern = regexp.MustCompile(`^[\w.:-]{4,256}$`)

// allowedMgrModules is the set of MGR modules that can be toggled via the API.
// Always-on modules (crash, devicehealth, progress, etc.) are not included —
// disabling them requires direct cluster access and is not offered here.
var allowedMgrModules = map[string]bool{
	"dashboard":            true,
	"prometheus":           true,
	"balancer":             true,
	"pg_autoscaler":        true,
	"rgw":                  true,
	"restful":              true,
	"alerts":               true,
	"diskprediction_local": true,
	"iostat":               true,
}

// allowedPoolVars is the set of pool properties that `pool_set` may tune.
// Free-form var names are rejected to prevent enumeration of arbitrary Ceph
// configuration knobs through this endpoint.
var allowedPoolVars = map[string]string{
	// Placement-group management
	"pg_num":            "int",
	"pgp_num":           "int",
	"pg_autoscale_mode": "enum:on|off|warn",
	"target_size_ratio": "float",
	// Quota
	"quota_max_bytes":   "int",
	"quota_max_objects": "int",
	// Replication
	"size":     "int",
	"min_size": "int",
	// Primary (read) balancing — Squid+. 0–100; the cluster rejects it on older
	// versions, surfaced to the user as an error.
	"read_ratio": "int",
	// Safety flags — 0 clears the flag, 1 sets it
	"nodelete":     poolBooleanEnum,
	"nopgchange":   poolBooleanEnum,
	"nosizechange": poolBooleanEnum,
	"fast_read":    poolBooleanEnum,
	// hashpspool is deliberately absent: Ceph refuses it without
	// --yes-i-really-mean-it because flipping it remaps every PG of the pool.
	// Recovery tuning (0 = use the global cluster default)
	"recovery_priority": "int",
	// Scrub intervals in seconds (0 = use the global cluster default)
	"scrub_min_interval":  "float",
	"scrub_max_interval":  "float",
	"deep_scrub_interval": "float",
}

// allowedOSDFlags is the set of cluster-wide OSD flags we permit toggling.
// Intentionally excludes dangerous global flags (e.g. "full") that should not
// be set manually through this path.
var allowedOSDFlags = map[string]bool{
	"noout":        true,
	"noin":         true,
	"nodown":       true,
	"noup":         true,
	"nobackfill":   true,
	"norecover":    true,
	"norebalance":  true,
	"noscrub":      true,
	"nodeep-scrub": true,
	"pause":        true,
}

// adminOp describes a single allow-listed administrative operation. build()
// validates the caller-supplied args and returns the typed Ceph command map,
// which cephAdminCommand dispatches with MonCommand (also for a manager
// module's command: the monitor forwards it) or, for `osd destroy` and
// `osd purge` (managerOnlyPrefixes), with ManagerCommand; an op with exec
// dispatches itself.
type adminOp struct {
	// changesSnapshots marks the snapshot removals: once one may have reached
	// Ceph, the collector re-walks the snapshot inventory on its next collect.
	changesSnapshots bool
	// precondition, when set, must hold on the connection that runs the
	// operation, immediately before the operation's own command (after the
	// FSID binding of an irreversible operation). It reads the command build
	// produced, never the raw arguments, and every refusal is a
	// *NotStartedError. The catalog's "Agent guard" column lists them.
	precondition func(ctx context.Context, client CephReader, operation string, cmd map[string]any) error
	// bodyIsVerdict marks ops whose "no" is a legitimate answer carried in the
	// JSON body rather than a failure: `osd ok-to-stop` returns rc -16 (EBUSY)
	// together with {"ok_to_stop":false,…}. Surfacing that as an error would turn
	// "stopping this OSD would take PGs offline" — the single most useful thing a
	// preflight can say — into "the command failed". Only a body that actually
	// parses as JSON is treated this way, so a lost connection or a mon timeout
	// (no body, or a non-JSON one) still errors.
	bodyIsVerdict bool
	build         adminBuild
	// exec, when set, bypasses the mon command path and runs a client-level
	// operation directly (e.g. a librbd write). build is still used to validate
	// args before connecting. exec receives the map build already produced, so
	// it never re-parses or re-validates the raw args (build ran first and
	// errored out on bad input before exec can be reached).
	exec func(ctx context.Context, client CephAdminClient, cmd map[string]any) (string, error)
}

// adminBuild validates an operation's arguments and returns its Ceph command.
type adminBuild func(args map[string]string) (map[string]any, error)

// oneArg is the build of a command made of its prefix and one argument: parse
// validates the caller's arguments, and the value goes under field, the key
// the monitor declares for that prefix (role_or_gid, who…).
func oneArg[T any](prefix, field string, parse func(map[string]string) (T, error)) adminBuild {
	return func(a map[string]string) (map[string]any, error) {
		value, err := parse(a)
		if err != nil {
			return nil, err
		}
		return map[string]any{"prefix": prefix, field: value}, nil
	}
}

// fixedCommand is the build of a command that takes no argument; any argument
// the caller sends is ignored.
func fixedCommand(prefix string) adminBuild {
	return func(map[string]string) (map[string]any, error) {
		return map[string]any{"prefix": prefix}, nil
	}
}

// adminOps is the complete allow-list. Adding an operation here is the only way
// to expose new native Ceph actions to the API/UI. Whether an operation only
// reads is cephadmin.IsReadOnly, the list the API classifies by.
var adminOps = map[string]adminOp{
	"cephx_inspect": {build: func(a map[string]string) (map[string]any, error) {
		if len(a) != 0 {
			return nil, fmt.Errorf("cephx_inspect accepts no arguments")
		}
		return map[string]any{}, nil
	}, exec: inspectCephxKeys},
	// The facts of a node maintenance plan (docs/specs/node-maintenance.md):
	// health, the ok-to-stop verdicts, the OSD map, the CRUSH tree, the
	// placement groups, the monitors and the managers, in one connection.
	// Read-only and gated: only the node-maintenance command runs it.
	nodemaint.InspectOperation: {build: buildNodeMaintenanceInspect, exec: inspectNodeMaintenance},
	// Cluster-wide OSD flags (maintenance windows).
	"osd_set_flag":   {build: oneArg("osd set", "key", requireFlag)},
	"osd_unset_flag": {build: oneArg("osd unset", "key", requireFlag)},

	// OSD weighting and in/out membership.
	"osd_reweight": {build: func(a map[string]string) (map[string]any, error) {
		id, err := requireOSDID(a, "id")
		if err != nil {
			return nil, err
		}
		w, err := requireFloatInRange(a, "weight", 0.0, 1.0)
		if err != nil {
			return nil, err
		}
		return map[string]any{"prefix": "osd reweight", "id": id, "weight": w}, nil
	}},
	"osd_out": {build: oneArg("osd out", "ids", requireOSDIDs)},
	"osd_in":  {build: oneArg("osd in", "ids", requireOSDIDs)},

	// OSD preflight — read-only questions asked BEFORE the lifecycle ops below,
	// so the operator sees what stopping or removing this daemon costs instead of
	// a paragraph of static prose. Both answer in the payload, not the return
	// code, which is exactly why they need `bodyIsVerdict`:
	//
	//	osd ok-to-stop      rc -16 (EBUSY) + {"ok_to_stop":false,…} when unsafe
	//	osd safe-to-destroy rc 0            + {"safe_to_destroy":[],"active":[0]}
	//	                                    — rc 0 while the answer is "no"
	//
	// Arg names verified against the mon's own get_command_descriptions
	// (2026-08-10, Rook/RKE2): both take `ids` as a string array, like osd
	// in/out. `osd ok-to-stop` also accepts an optional `max`, unused here.
	"osd_ok_to_stop":      {bodyIsVerdict: true, build: oneArg("osd ok-to-stop", "ids", requireOSDIDs)},
	"osd_safe_to_destroy": {bodyIsVerdict: true, build: oneArg("osd safe-to-destroy", "ids", requireOSDIDs)},

	// OSD lifecycle — taking a daemon down or removing a dead/replaced OSD.
	// These are destructive: `osd destroy` clears the OSD's data and auth but
	// keeps its id for reuse; `osd purge` additionally removes it from the
	// CRUSH map and the OSD map. Both are manager commands. The monitor does
	// not forward them: on Ceph 20.2.5 it answers -22 (EINVAL) for either, so
	// cephAdminCommand sends them to the manager (managerOnlyPrefixes). The
	// manager re-runs safe-to-destroy atomically when it executes them unless
	// `force` or its synonym `yes_i_really_mean_it` is set. The agent never
	// sends either: a destroy the monitor queued while no manager was active
	// must still be refused if the OSD stopped being safe in the meantime. The
	// agent's precondition (osdSafeToDestroy) stays the first check.
	"osd_down":    {build: oneArg("osd down", "ids", requireOSDIDs)},
	"osd_destroy": {precondition: osdSafeToDestroy, build: oneArg("osd destroy", "id", osdIDArg("id"))},
	"osd_purge":   {precondition: osdSafeToDestroy, build: oneArg("osd purge", "id", osdIDArg("id"))},

	// The CRUSH host bucket a retirement left empty (docs/specs/osd-lifecycle.md D10),
	// removed as Rook's purge job does it, but only after the dump shows it empty:
	// `osd crush rm <name>` goes to the monitor, which refuses a bucket that still
	// holds an item or that a rule takes (ENOTEMPTY, EBUSY), the last guard.
	"osd_crush_remove_host": {precondition: crushHostBucketEmpty, build: oneArg("osd crush rm", "name", hostBucketArg)},

	// MGR failover — `ceph mgr fail <who>` demotes the named manager so a
	// standby is promoted. Served by the monitor itself (MgrMonitor), not
	// forwarded to a manager.
	"mgr_fail": {build: oneArg("mgr fail", "who", nameArg("who", "daemon"))},

	// MDS failover — `ceph mds fail <role_or_gid>` fails the named metadata server
	// so a standby takes over its rank (warm hand-off via standby-replay when
	// present). Routed through the monitor (MDSMonitor), so it is a MonCommand.
	//
	// The arg is `role_or_gid`, NOT `who` (unlike `mgr fail`, `osd scrub` and
	// `osd deep-scrub`, which really do take `who` — verified against the mon's
	// own get_command_descriptions). Ceph ignores the unknown key, defaults
	// role_or_gid to "", fails to find an MDS named "" — and still returns rc 0,
	// so every layer above reported success while the failover never happened.
	"mds_fail": {build: oneArg("mds fail", "role_or_gid", nameArg("who", "daemon"))},

	// MON removal — `ceph mon remove <name>` drops a monitor from the monmap.
	// Rook normally manages mon membership; this is for recovering a mon that
	// is stuck out of quorum and won't be reconciled automatically.
	"mon_remove": {precondition: monRemovalKeepsQuorum, build: oneArg("mon remove", "name", nameArg("name", "daemon"))},

	// Scrub / repair at the OSD and PG level.
	"osd_scrub":      {build: oneArg("osd scrub", "who", requireOSDWho)},
	"osd_deep_scrub": {build: oneArg("osd deep-scrub", "who", requireOSDWho)},
	"pg_scrub":       {precondition: pgActive, build: oneArg("pg scrub", "pgid", requirePGID)},
	"pg_deep_scrub":  {precondition: pgActive, build: oneArg("pg deep-scrub", "pgid", requirePGID)},
	"pg_repair":      {precondition: pgActive, build: oneArg("pg repair", "pgid", requirePGID)},

	// Balancer module (mgr command, forwarded by the monitor).
	"balancer_on":  {build: fixedCommand("balancer on")},
	"balancer_off": {build: fixedCommand("balancer off")},

	// Pool tuning — `ceph osd pool set <pool> <var> <val>`.
	// Only allow-listed vars are accepted; each is validated for its expected type.
	"pool_set": {build: func(a map[string]string) (map[string]any, error) {
		pool, err := requirePoolName(a)
		if err != nil {
			return nil, err
		}
		varName := strings.TrimSpace(a["var"])
		if varName == "" {
			return nil, fmt.Errorf("missing %q", "var")
		}
		varType, ok := allowedPoolVars[varName]
		if !ok {
			return nil, fmt.Errorf("pool variable %q is not permitted", varName)
		}
		val := strings.TrimSpace(a["val"])
		if val == "" {
			return nil, fmt.Errorf("missing %q", "val")
		}
		// Type-check the value. A validator type this switch does not know
		// refuses the request: it never forwards an unchecked value.
		switch {
		case varType == "int":
			if _, intErr := requireNonNegativeInt(varName, val); intErr != nil {
				return nil, intErr
			}
		case varType == "float":
			if _, floatErr := requireFiniteFloat(varName, val, 0, math.MaxFloat64); floatErr != nil {
				return nil, fmt.Errorf("%q must be a non-negative number", varName)
			}
		case strings.HasPrefix(varType, "enum:"): // enum:on|off|warn style
			allowed := strings.Split(strings.TrimPrefix(varType, "enum:"), "|")
			if !slices.Contains(allowed, val) {
				return nil, fmt.Errorf("%q must be one of: %s", varName, strings.Join(allowed, ", "))
			}
		default:
			return nil, fmt.Errorf("pool variable %q has no validator", varName)
		}
		// Quotas are not variables of `osd pool set`: the monitor has its own
		// command for them.
		if field, isQuota := strings.CutPrefix(varName, "quota_"); isQuota {
			return map[string]any{"prefix": "osd pool set-quota", "pool": pool, "field": field, "val": val}, nil
		}
		return map[string]any{"prefix": "osd pool set", "pool": pool, "var": varName, "val": val}, nil
	}},

	// MGR module enable/disable — these are monitor commands (MgrMonitor), not
	// mgr daemon commands, so they must go via MonCommand.
	"mgr_module_enable":  {build: oneArg("mgr module enable", "module", requireMgrModule)},
	"mgr_module_disable": {build: oneArg("mgr module disable", "module", requireMgrModule)},

	// Pool scrub — `ceph osd pool scrub <pool>`. The pool list goes in `who`, sent
	// as an array (the mon declares it as a vector, type=CephPoolname,n=N).
	//
	// The key is `who`, NOT `pool`: sending `pool` makes the mon ignore the key and
	// reject the call with "must specify one or more pool names" (-EINVAL) — the
	// very error an earlier fix read as a *type* problem, which is how the array
	// landed while the wrong key stayed. Verified against the mon's own
	// get_command_descriptions, and `who` + array returns rc 0 on a live cluster.
	"pool_scrub": {build: oneArg("osd pool scrub", "who", requirePoolList)},

	// Pool deep-scrub — `ceph osd pool deep-scrub <pool>`. Same `who`-vector rule
	// as pool_scrub; reads every object and verifies checksums (heavier).
	"pool_deep_scrub": {build: oneArg("osd pool deep-scrub", "who", requirePoolList)},

	// Crash module (mgr commands, forwarded by the monitor). The RECENT_CRASH
	// health warning stays raised until each crash is archived — archiving
	// acknowledges it (the report is kept in the crash store), it does not
	// delete anything. prune/rm delete reports.
	"crash_ls":          {build: fixedCommand("crash ls")},
	"crash_info":        {build: oneArg("crash info", "id", requireCrashID)},
	"crash_archive":     {build: oneArg("crash archive", "id", requireCrashID)},
	"crash_archive_all": {build: fixedCommand("crash archive-all")},
	// `ceph crash prune <keep>` removes reports older than <keep> days.
	"crash_prune": {build: func(a map[string]string) (map[string]any, error) {
		keep, err := cephadmin.CrashRetentionDays(a["keep"])
		if err != nil {
			return nil, err
		}
		return map[string]any{"prefix": "crash prune", "keep": keep}, nil
	}},
	"crash_rm": {build: oneArg("crash rm", "id", requireCrashID)},

	// RBD trash purge — librbd op (not a mon command). Permanently removes
	// user-trashed images whose deferment window has expired. build validates the
	// pool and optional namespace args (absent or empty is the default
	// namespace; the purge never reaches the pool's other namespaces); exec
	// performs the librbd purge and always reports
	// {"purged":N,"failed":[...],"skipped":[...]} once the trash was read.
	"rbd_trash_purge": {
		build: func(a map[string]string) (map[string]any, error) {
			pool, err := requirePoolName(a)
			if err != nil {
				return nil, err
			}
			namespace, err := optionalRBDNamespace(a)
			if err != nil {
				return nil, err
			}
			cmd := map[string]any{"pool": pool}
			if namespace != "" {
				cmd["namespace"] = namespace
			}
			return cmd, nil
		},
		exec: func(ctx context.Context, client CephAdminClient, cmd map[string]any) (string, error) {
			result, err := client.RBDTrashPurge(ctx, cmd["pool"].(string), cmdNamespace(cmd))
			if err != nil {
				return "", err
			}
			out, err := json.Marshal(result)
			return string(out), err
		},
	},

	// RBD pool-level QoS — librbd op. Sets an allow-listed conf_rbd_qos_* limit
	// (0 clears it). build validates pool/key/val; exec writes the metadata.
	"rbd_qos_set": {
		build: func(a map[string]string) (map[string]any, error) {
			pool, err := requirePoolName(a)
			if err != nil {
				return nil, err
			}
			key := strings.TrimSpace(a["key"])
			if !cephcontract.IsRBDQoSKey(key) {
				return nil, fmt.Errorf("qos key %q is not permitted", key)
			}
			val := strings.TrimSpace(a["val"])
			if _, intErr := requireNonNegativeInt("val", val); intErr != nil {
				return nil, intErr
			}
			return map[string]any{"pool": pool, "key": key, "val": val}, nil
		},
		exec: func(ctx context.Context, client CephAdminClient, cmd map[string]any) (string, error) {
			key, val := cmd["key"].(string), cmd["val"].(string)
			if err := client.RBDQoSSet(ctx, cmd["pool"].(string), key, val); err != nil {
				return "", err
			}
			return fmt.Sprintf(`{"key":%q,"val":%q}`, key, val), nil
		},
	},

	// CSI snapshot removal — destructive cleanup of a Ceph-side snapshot that
	// lost (or never had) its VolumeSnapshotContent. Both ops are gated API-side
	// behind the dedicated orphaned-snapshot endpoint, never the generic
	// passthrough. Name/source prefixes are enforced so only Ceph-CSI-created
	// objects can ever be targeted.
	"rbd_snap_rm": {
		changesSnapshots: true,
		build: func(a map[string]string) (map[string]any, error) {
			pool, err := requirePoolName(a)
			if err != nil {
				return nil, err
			}
			name, err := requireCSIObjectName(a, "name", cephcontract.CSISnapPrefix)
			if err != nil {
				return nil, err
			}
			kind := strings.TrimSpace(a["kind"])
			if kind != cephcontract.RBDSnapKindClone && kind != cephcontract.RBDSnapKindDirect {
				return nil, fmt.Errorf("%q must be %q or %q", "kind", cephcontract.RBDSnapKindClone, cephcontract.RBDSnapKindDirect)
			}
			// The source volume image: required for a direct snap (it lives on that
			// image), best-effort for a clone (a flattened clone has no parent).
			source := strings.TrimSpace(a["source"])
			if kind == cephcontract.RBDSnapKindDirect || source != "" {
				if _, err := requireCSIObjectName(a, "source", cephcontract.CSIVolPrefix); err != nil {
					return nil, err
				}
			}
			namespace, err := optionalRBDNamespace(a)
			if err != nil {
				return nil, err
			}
			cmd := map[string]any{"pool": pool, "name": name, "kind": kind, "source": source}
			if namespace != "" {
				cmd["namespace"] = namespace
			}
			return cmd, nil
		},
		exec: func(ctx context.Context, client CephAdminClient, cmd map[string]any) (string, error) {
			name := cmd["name"].(string)
			if err := client.RBDSnapshotRemove(ctx, cmd["pool"].(string), cmdNamespace(cmd), name,
				cmd["kind"].(string), cmd["source"].(string)); err != nil {
				return "", err
			}
			return fmt.Sprintf(`{"removed":%q}`, name), nil
		},
	},
	// Arg names mirror the read path in snapshot_inventory.go (`fs subvolume
	// snapshot ls` — vol_name/sub_name/snap_name/group_name). exec finds the
	// subvolume group on the cluster (Ceph-CSI's group is configurable) and
	// sets group_name; force makes the rm idempotent when the row went stale.
	"cephfs_snap_rm": {changesSnapshots: true, exec: removeCephFSSnapshot, build: func(a map[string]string) (map[string]any, error) {
		fs, err := requireName(a, "filesystem", "filesystem")
		if err != nil {
			return nil, err
		}
		subvol, err := requireCSIObjectName(a, "subvolume", cephcontract.CSIVolPrefix)
		if err != nil {
			return nil, err
		}
		name, err := requireCSIObjectName(a, "name", cephcontract.CSISnapPrefix)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"prefix": "fs subvolume snapshot rm", "vol_name": fs, "sub_name": subvol,
			"snap_name": name, "force": true,
		}, nil
	}},
}

// --- argument validation helpers ---

func requireFlag(a map[string]string) (string, error) {
	flag := strings.TrimSpace(a["flag"])
	if flag == "" {
		return "", fmt.Errorf("missing %q", "flag")
	}
	if !allowedOSDFlags[flag] {
		return "", fmt.Errorf("flag %q is not permitted", flag)
	}
	return flag, nil
}

func requireOSDID(a map[string]string, key string) (int, error) {
	raw := strings.TrimSpace(a[key])
	if raw == "" {
		return 0, fmt.Errorf("missing %q", key)
	}
	// Accept both "3" and "osd.3" forms.
	raw = strings.TrimPrefix(raw, "osd.")
	id, err := strconv.Atoi(raw)
	if err != nil || id < 0 {
		return 0, fmt.Errorf("%q must be a non-negative OSD id", key)
	}
	return id, nil
}

// osdIDArg is requireOSDID of one key, as a parse function for oneArg.
func osdIDArg(key string) func(map[string]string) (int, error) {
	return func(a map[string]string) (int, error) { return requireOSDID(a, key) }
}

// requireOSDIDs parses a comma-separated list of OSD ids into the string-array
// form Ceph's "osd in/out" commands expect (e.g. ["0","3"]).
func requireOSDIDs(a map[string]string) ([]string, error) {
	raw := strings.TrimSpace(a["ids"])
	if raw == "" {
		// Fall back to a single "id" for convenience.
		if id, err := requireOSDID(a, "id"); err == nil {
			return []string{strconv.Itoa(id)}, nil
		}
		return nil, fmt.Errorf("missing %q", "ids")
	}
	parts := strings.Split(raw, ",")
	ids := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(p), "osd."))
		if p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("invalid OSD id %q", p)
		}
		ids = append(ids, strconv.Itoa(n))
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("no valid OSD ids provided")
	}
	return ids, nil
}

// requireOSDWho accepts a single OSD id or the "*" wildcard used by `osd scrub`.
func requireOSDWho(a map[string]string) (string, error) {
	who := strings.TrimSpace(a["who"])
	if who == "*" {
		return "*", nil
	}
	id, err := requireOSDID(a, "who")
	if err != nil {
		return "", err
	}
	return strconv.Itoa(id), nil
}

func requirePGID(a map[string]string) (string, error) {
	pgid := strings.TrimSpace(a["pgid"])
	if pgid == "" {
		return "", fmt.Errorf("missing %q", "pgid")
	}
	if !pgIDPattern.MatchString(pgid) {
		return "", fmt.Errorf("%q is not a valid placement-group id", pgid)
	}
	return pgid, nil
}

func requireCrashID(a map[string]string) (string, error) {
	id := strings.TrimSpace(a["id"])
	if id == "" {
		return "", fmt.Errorf("missing %q", "id")
	}
	if !crashIDPattern.MatchString(id) {
		return "", fmt.Errorf("%q is not a valid crash id", id)
	}
	return id, nil
}

func requireMgrModule(a map[string]string) (string, error) {
	mod := strings.TrimSpace(a["module"])
	if mod == "" {
		return "", fmt.Errorf("missing %q", "module")
	}
	if !allowedMgrModules[mod] {
		return "", fmt.Errorf("mgr module %q is not permitted", mod)
	}
	return mod, nil
}

// requireName validates a single-token Ceph name argument (a pool, filesystem
// or daemon name); what names the kind in the refusal.
func requireName(a map[string]string, key, what string) (string, error) {
	name := strings.TrimSpace(a[key])
	if name == "" {
		return "", fmt.Errorf("missing %q", key)
	}
	if !cephNamePattern.MatchString(name) {
		return "", fmt.Errorf("%s name %q contains invalid characters", what, name)
	}
	return name, nil
}

// hostBucketArg is the name of the CRUSH host bucket osd_crush_remove_host
// removes: a Ceph name, and never an OSD ("osd.N" is an item, not a bucket).
func hostBucketArg(a map[string]string) (string, error) {
	name, err := requireName(a, "name", "bucket")
	if err != nil {
		return "", err
	}
	if strings.HasPrefix(name, "osd.") {
		return "", fmt.Errorf("bucket name %q is an OSD, not a host bucket", name)
	}
	return name, nil
}

// nameArg is requireName of one key, as a parse function for oneArg.
func nameArg(key, what string) func(map[string]string) (string, error) {
	return func(a map[string]string) (string, error) { return requireName(a, key, what) }
}

// optionalRBDNamespace is the RBD namespace an operation runs in: absent or
// empty is the pool's default namespace (""). A name has the charset of any
// Ceph name, which also keeps "/" out of it.
func optionalRBDNamespace(a map[string]string) (string, error) {
	namespace := strings.TrimSpace(a["namespace"])
	if namespace != "" && !cephNamePattern.MatchString(namespace) {
		return "", fmt.Errorf("namespace %q contains invalid characters", namespace)
	}
	return namespace, nil
}

// cmdNamespace is the RBD namespace of a built command, "" (the default one)
// when it carries none.
func cmdNamespace(cmd map[string]any) string {
	namespace, _ := cmd["namespace"].(string)
	return namespace
}

func requirePoolName(a map[string]string) (string, error) {
	return requireName(a, "pool", "pool")
}

// requirePoolList is one pool name as the vector `osd pool scrub` and
// `osd pool deep-scrub` declare for `who` (type=CephPoolname,n=N).
func requirePoolList(a map[string]string) ([]string, error) {
	pool, err := requirePoolName(a)
	if err != nil {
		return nil, err
	}
	return []string{pool}, nil
}

// requireCSIObjectName validates a Ceph-CSI object name argument: charset-safe
// and carrying the given CSI prefix. The prefix requirement scopes the
// destructive snapshot ops to Ceph-CSI-created objects only — arbitrary images,
// snapshots or subvolumes can never be targeted through them.
func requireCSIObjectName(a map[string]string, key, prefix string) (string, error) {
	name := strings.TrimSpace(a[key])
	if name == "" {
		return "", fmt.Errorf("missing %q", key)
	}
	if !isCSIObjectName(name, prefix) {
		return "", fmt.Errorf("%q must be a %s* object name", key, prefix)
	}
	return name, nil
}

// isCSIObjectName is the scope of the snapshot removals: a charset-safe name
// carrying the given Ceph-CSI prefix. The snapshot inventory lists only what
// is inside it, so it never offers a removal the builders refuse.
func isCSIObjectName(name, prefix string) bool {
	return strings.HasPrefix(name, prefix) && cephNamePattern.MatchString(name)
}

// requireNonNegativeInt parses a base-10 integer that is not negative.
func requireNonNegativeInt(name, raw string) (int64, error) {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%q must be a non-negative integer", name)
	}
	return n, nil
}

// requireFiniteFloat parses a number in [min, max]. ParseFloat accepts "NaN"
// and "Inf": every comparison with NaN is false, so without the NaN guard it
// would slip past the range check and reach Ceph; Inf is out of any finite
// range.
func requireFiniteFloat(name, raw string, min, max float64) (float64, error) {
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) {
		return 0, fmt.Errorf("%q must be a number", name)
	}
	if v < min || v > max {
		return 0, fmt.Errorf("%q must be between %g and %g", name, min, max)
	}
	return v, nil
}

func requireFloatInRange(a map[string]string, key string, min, max float64) (float64, error) {
	raw := strings.TrimSpace(a[key])
	if raw == "" {
		return 0, fmt.Errorf("missing %q", key)
	}
	return requireFiniteFloat(key, raw, min, max)
}
