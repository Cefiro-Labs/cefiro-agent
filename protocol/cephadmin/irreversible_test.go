package cephadmin

import (
	"strings"
	"testing"
)

// The classification is reviewed per operation in
// docs/specs/ceph-admin-operations.md; pin it so a change is deliberate.
func TestIrreversibleOperationsArePinned(t *testing.T) {
	want := map[string]bool{
		"cephfs_snap_rm": true, "crash_prune": true, "crash_rm": true,
		"mon_remove": true, "osd_crush_remove_host": true, "osd_destroy": true, "osd_purge": true,
		"rbd_snap_rm": true, "rbd_trash_purge": true,
	}
	for _, op := range Operations {
		if IsIrreversible(op) != want[op] {
			t.Errorf("IsIrreversible(%q) = %v, want %v", op, IsIrreversible(op), want[op])
		}
	}
	for op := range irreversibleOps {
		if !IsAllowed(op) {
			t.Errorf("irreversible op %q is not in Operations", op)
		}
	}
}

// For every operation: irreversible implies not read-only, implies the edit
// permit. A destructive operation can never be reached with view or operate.
func TestIrreversibleImpliesMutatingAndEdit(t *testing.T) {
	for _, op := range Operations {
		checkIrreversibleInvariant(t, op)
	}
}

func FuzzIrreversibleImpliesMutatingAndEdit(f *testing.F) {
	for _, op := range Operations {
		f.Add(op)
	}
	f.Add("")
	f.Add("OSD_DESTROY")
	f.Fuzz(checkIrreversibleInvariant)
}

func checkIrreversibleInvariant(t *testing.T, op string) {
	if !IsIrreversible(op) {
		return
	}
	if !IsAllowed(op) {
		t.Fatalf("irreversible op %q is not allowed", op)
	}
	if IsReadOnly(op) {
		t.Fatalf("irreversible op %q is classified read-only", op)
	}
	if got := RequiredPermission(op); got != "edit" {
		t.Fatalf("irreversible op %q requires %q, want edit", op, got)
	}
}

func TestNormalizeFSID(t *testing.T) {
	for _, tc := range []struct {
		in, want string
		ok       bool
	}{
		{"8e0a5c9d-1234-4abc-9def-0123456789ab", "8e0a5c9d-1234-4abc-9def-0123456789ab", true},
		{"  8E0A5C9D-1234-4ABC-9DEF-0123456789AB\n", "8e0a5c9d-1234-4abc-9def-0123456789ab", true},
		{"", "", false},
		{"not-a-uuid", "", false},
		{"8e0a5c9d12344abc9def0123456789ab", "", false},
		{"8e0a5c9d-1234-4abc-9def-0123456789ab-", "", false},
	} {
		got, ok := NormalizeFSID(tc.in)
		if got != tc.want || ok != tc.ok {
			t.Errorf("NormalizeFSID(%q) = %q,%v; want %q,%v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

// A normalized FSID is always a canonical lower-case UUID, and only an input
// that differs from it by case and surrounding space normalizes to it.
func FuzzNormalizeFSID(f *testing.F) {
	f.Add("8e0a5c9d-1234-4abc-9def-0123456789ab")
	f.Add(" 8E0A5C9D-1234-4ABC-9DEF-0123456789AB ")
	f.Add("")
	f.Fuzz(func(t *testing.T, in string) {
		got, ok := NormalizeFSID(in)
		if !ok {
			if got != "" {
				t.Fatalf("rejected FSID %q returned %q", in, got)
			}
			return
		}
		if len(got) != 36 || got != strings.ToLower(got) || strings.TrimSpace(got) != got {
			t.Fatalf("NormalizeFSID(%q) = %q is not canonical", in, got)
		}
		if !strings.EqualFold(strings.TrimSpace(in), got) {
			t.Fatalf("NormalizeFSID(%q) = %q changed more than case and space", in, got)
		}
	})
}
