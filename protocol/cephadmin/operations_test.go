package cephadmin

import (
	"sort"
	"strings"
	"testing"
)

func TestIsAllowed(t *testing.T) {
	for _, op := range Operations {
		if !IsAllowed(op) {
			t.Errorf("IsAllowed(%q) = false, want true", op)
		}
	}
	// pool_rm is not an operation at all: Ceph's pool delete cannot bind a
	// reviewed pool identity, and no API has sent it since b0d9283b.
	for _, op := range []string{"", "nope", "OSD_OUT", "osd_out ", "pool_rm"} {
		if IsAllowed(op) {
			t.Errorf("IsAllowed(%q) = true, want false", op)
		}
	}
}

func TestIsGated(t *testing.T) {
	// Gated ops stay allow-listed so the agent still executes them when their
	// dedicated endpoint dispatches them.
	for op := range gatedOps {
		if !IsAllowed(op) {
			t.Errorf("gated op %q must stay in Operations for the agent to execute it", op)
		}
		if !IsGated(op) {
			t.Errorf("IsGated(%q) = false, want true", op)
		}
	}
	// The twenty-two rgw_ operations are gated: they have dedicated routes.
	rgw := 0
	for _, op := range Operations {
		if strings.HasPrefix(op, "rgw_") {
			rgw++
			if !IsGated(op) {
				t.Errorf("IsGated(%q) = false, want true", op)
			}
		}
	}
	if rgw != 22 {
		t.Errorf("Operations holds %d rgw_ operations, want 22", rgw)
	}
	for _, op := range []string{"osd_out", "pool_scrub", "pool_set", ""} {
		if IsGated(op) {
			t.Errorf("IsGated(%q) = true, want false", op)
		}
	}
}

func TestOperationsSortedAndUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, op := range Operations {
		if seen[op] {
			t.Errorf("duplicate operation %q", op)
		}
		seen[op] = true
	}
	if !sort.StringsAreSorted(Operations) {
		t.Error("Operations must stay sorted (keeps drift-guard diffs clean)")
	}
}

// docs/specs/node-maintenance.md: the inspection is a read, a RADOS operation
// at edit, and gated, so the generic admin passthrough refuses it.
func TestNodeMaintenanceInspectIsAGatedEditRead(t *testing.T) {
	const op = "node_maintenance_inspect"
	if !IsAllowed(op) || !IsReadOnly(op) || !IsGated(op) {
		t.Errorf("%s: allowed=%v read-only=%v gated=%v, want all true", op, IsAllowed(op), IsReadOnly(op), IsGated(op))
	}
	if got := RequiredPermission(op); got != "edit" {
		t.Errorf("RequiredPermission(%s) = %q, want edit", op, got)
	}
	if got := Executor(op); got != ExecutorRADOS {
		t.Errorf("Executor(%s) = %q, want rados", op, got)
	}
	if IsIrreversible(op) {
		t.Errorf("%s must not be irreversible", op)
	}
}
