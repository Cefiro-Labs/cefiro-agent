// Package csiownership defines the explicit ownership metadata shared by the
// create-only agent command and CSI cleanup. Names alone never prove ownership.
package csiownership

const (
	InstallationLabel = "cefiro.io/csi-installation"
	DriverUIDLabel    = "cefiro.io/csi-driver-uid"
	OwnerAnnotation   = "cefiro.io/csi-driver-owner"
)

type Owner struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
}

func IsAuxiliary(group, kind string) bool {
	if group == "" {
		return kind == "ServiceAccount"
	}
	if group != "rbac.authorization.k8s.io" {
		return false
	}
	switch kind {
	case "Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding":
		return true
	}
	return false
}
