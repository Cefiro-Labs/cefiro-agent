package csiownership

import "testing"

func TestAuxiliaryOwnershipRejectsSameNamesInOtherAPIGroups(t *testing.T) {
	for _, tc := range []struct {
		group, kind string
		allowed     bool
	}{
		{"", "ServiceAccount", true},
		{"rbac.authorization.k8s.io", "Role", true},
		{"rbac.authorization.k8s.io", "RoleBinding", true},
		{"rbac.authorization.k8s.io", "ClusterRole", true},
		{"rbac.authorization.k8s.io", "ClusterRoleBinding", true},
		{"", "Secret", false},
		{"", "ConfigMap", false},
		{"", "Role", false},
		{"rbac.authorization.k8s.io", "ServiceAccount", false},
		{"rbac.authorization.k8s.io", "Unknown", false},
		{"example.test", "ClusterRole", false},
		{"example.test", "ServiceAccount", false},
		{"storage.k8s.io", "CSIDriver", false},
		{"apps", "Deployment", false},
		{"", "", false},
	} {
		t.Run(tc.group+"/"+tc.kind, func(t *testing.T) {
			if got := IsAuxiliary(tc.group, tc.kind); got != tc.allowed {
				t.Fatalf("auxiliary ownership for %q %q = %v, want %v", tc.group, tc.kind, got, tc.allowed)
			}
		})
	}
}
