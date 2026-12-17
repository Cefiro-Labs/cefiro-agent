package ceph

import (
	"context"
	"encoding/json"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// managerOnlyPrefixes are the commands only the active manager accepts. A
// monitor forwards most of a manager module's commands, but on Ceph 20.2.5
// (lab trial 2026-12-10, Talos, Rook v1.21.4) it answers `osd destroy` and
// `osd purge` with -22 (EINVAL) while the manager runs the same JSON, so they
// never go through MonCommand. The native client's ManagerCommand carries
// exactly these (docs/specs/ceph-admin-operations.md criterion 30).
var managerOnlyPrefixes = cephcontract.ManagerCommandPrefixes

// encodeCephCommand sets format=json and encodes cmd. A command that cannot be
// encoded never reaches Ceph, so that failure carries not-started evidence;
// the builders and the reads only put strings, ints, finite floats, bools and
// string slices in a command.
func encodeCephCommand(cmd map[string]any) ([]byte, string, error) {
	cmd["format"] = "json"
	payload, err := json.Marshal(cmd)
	if err != nil {
		return nil, "", cephcontract.NotStarted("encoding the Ceph command: %w", err)
	}
	prefix, _ := cmd["prefix"].(string)
	return payload, prefix, nil
}

// cephCommand sends one JSON command to a monitor with MonCommand. A monitor
// forwards a manager module's command to the active manager
// (docs/specs/ceph-admin-operations.md criterion 30), except the
// manager-only prefixes: only the admin path sends those (cephAdminCommand),
// so a read port refuses them as not started and nothing reaches Ceph.
func cephCommand(ctx context.Context, client CephReader, cmd map[string]any) ([]byte, string, error) {
	payload, prefix, err := encodeCephCommand(cmd)
	if err != nil {
		return nil, "", err
	}
	if managerOnlyPrefixes[prefix] {
		return nil, "", cephcontract.NotStarted("%q is a manager command that only the admin client sends; nothing was executed", prefix)
	}
	return client.MonCommand(ctx, payload)
}

// cephAdminCommand is cephCommand for the admin client: a manager-only prefix
// goes to the manager with ManagerCommand, everything else to a monitor.
func cephAdminCommand(ctx context.Context, client CephAdminClient, cmd map[string]any) ([]byte, string, error) {
	payload, prefix, err := encodeCephCommand(cmd)
	if err != nil {
		return nil, "", err
	}
	if managerOnlyPrefixes[prefix] {
		return client.ManagerCommand(ctx, payload)
	}
	return client.MonCommand(ctx, payload)
}
