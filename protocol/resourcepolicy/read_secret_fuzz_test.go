package resourcepolicy

import (
	"strings"
	"testing"
)

// FuzzAdminOpsSecretRuleAdmitsOnlyTheDerivedName: criterion 8. The oracle is
// independent of the implementation: prefix, suffix, the exact store twice and
// namespace equality.
func FuzzAdminOpsSecretRuleAdmitsOnlyTheDerivedName(f *testing.F) {
	f.Add("cefiro-storage-agent", "cefiro-storage-agent-credentials", "my-store", "cefiro-storage-agent")
	f.Add("cefiro-storage-agent", "rook-ceph-mon", "my-store", "cefiro-storage-agent")
	f.Add("cefiro-storage-agent", "rook-ceph-object-user-other-other-cefiro-admin", "my-store", "cefiro-storage-agent")
	f.Add("cefiro-storage-agent", "rook-ceph-object-user-my-store-other-cefiro-admin", "my-store", "cefiro-storage-agent")
	f.Add("cefiro-storage-agent", "rook-ceph-object-user-my-store-my-store-cefiro-admin", "my-store", "cefiro-storage-agent")
	f.Add("cefiro-storage-agent", "rook-ceph-object-user-my-store-my-store-cefiro-admin", "my-store", "")
	f.Add("", "rook-ceph-object-user-my-store-my-store-cefiro-admin", "my-store", "")
	f.Add("rook-ceph", "rook-ceph-object-user-my-store-my-store-cefiro-admin", "my-store", "cefiro-storage-agent")
	f.Fuzz(func(t *testing.T, namespace, name, store, agentNS string) {
		want := agentNS != "" && namespace == agentNS &&
			validLabelOracle(store) &&
			strings.HasPrefix(name, "rook-ceph-object-user-") && strings.HasSuffix(name, "-cefiro-admin") &&
			name == "rook-ceph-object-user-"+store+"-"+store+"-cefiro-admin"
		if got := CanReadAdminOpsSecret(namespace, name, store, agentNS); got != want {
			t.Fatalf("CanReadAdminOpsSecret(%q,%q,%q,%q)=%v, want %v", namespace, name, store, agentNS, got, want)
		}
	})
}

func validLabelOracle(s string) bool {
	if len(s) < 1 || len(s) > 63 {
		return false
	}
	for i, r := range s {
		edge := i == 0 || i == len(s)-1
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
		case r == '-' && !edge:
		default:
			return false
		}
	}
	return true
}

func TestCanReadStillAdmitsNoSecretKind(t *testing.T) {
	if CanRead("", "v1", "Secret") {
		t.Fatal("CanRead admits Secret")
	}
}

func TestUsableAdminOpsNamespace(t *testing.T) {
	for _, tc := range []struct {
		agent, store string
		want         bool
	}{
		{"cefiro-storage-agent", "rook-ceph", true},
		{"cefiro-storage-agent", "cefiro-storage-agent", false},
		{"", "rook-ceph", false},
		{"*", "rook-ceph", false},
		{"kube-system", "rook-ceph", false},
		{"kube-public", "rook-ceph", false},
		{"kube-node-lease", "rook-ceph", false},
		{"Cefiro_Agent", "rook-ceph", false},
	} {
		if got := UsableAdminOpsNamespace(tc.agent, tc.store); got != tc.want {
			t.Errorf("UsableAdminOpsNamespace(%q,%q)=%v", tc.agent, tc.store, got)
		}
	}
}
