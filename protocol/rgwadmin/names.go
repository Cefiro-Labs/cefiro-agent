package rgwadmin

import (
	"encoding/json"
	"strings"
)

// GuardedAdminCapsPatch binds one of the fixed merge patches to the selected inventory revision.
func GuardedAdminCapsPatch(body, uid, version string) string {
	var patch map[string]json.RawMessage
	if err := json.Unmarshal([]byte(body), &patch); err != nil {
		return ""
	}
	patch["metadata"], _ = json.Marshal(map[string]string{"uid": uid, "resourceVersion": version})
	encoded, _ := json.Marshal(patch)
	return string(encoded)
}

// AdminUserSuffix ends the name of the admin operations user of a store.
const AdminUserSuffix = "-cefiro-admin"

// AdminUserLabel marks the admin operations user (value "true").
const AdminUserLabel = "cefiro.io/admin-operations"

// AdoptedUserAnnotation marks a CephObjectStoreUser written by the adopt wizard from a native gateway user
// (docs/specs/object-storage.md, criterion 328); the plan of a create carrying it says the user is taken over.
const AdoptedUserAnnotation = "cefiro.io/adopted-native-user"

// AdoptedMultisiteAnnotation marks a CephObjectRealm, CephObjectZoneGroup or CephObjectZone written by an
// adopt wizard from a native gateway object (docs/specs/object-storage.md, criterion 345); Rook ignores it.
const AdoptedMultisiteAnnotation = "cefiro.io/adopted-native-multisite"

// AdminUserCapsPatch is the v5 desired spec for the zone read grant (criterion 343).
// Direct updates bind this spec and the v6 and v7 specs to the selected user's
// UID and resourceVersion with GuardedAdminCapsPatch.
const AdminUserCapsPatch = `{"spec":{"capabilities":{"zone":"read"}}}`

// AdminUserCapsPatchV6 is the desired spec for the v6 grants. It
// adds the buckets read and usage read capabilities next to the zone read one (docs/specs/object-storage.md, D117
// and D118).
const AdminUserCapsPatchV6 = `{"spec":{"capabilities":{"buckets":"read","usage":"read","zone":"read"}}}`

// AdminUserCapsPatchV7 is the desired spec for the v7 grants. It
// gives it the bucket writes and the rate limits next to the reads of AdminUserCapsPatchV6
// (docs/specs/object-buckets.md, criteria 25 and 26).
const AdminUserCapsPatchV7 = `{"spec":{"capabilities":{"buckets":"read, write","ratelimit":"read, write","usage":"read","zone":"read"}}}`

// AdminOperationsAnnotation marks a store whose admin operations were enabled;
// its value is "<namespace>/<name>" of the admin user.
const AdminOperationsAnnotation = "cefiro.io/admin-operations-user"

const adminSecretPrefix = "rook-ceph-object-user-"

// AdminUserName is the CephObjectStoreUser (and RGW user) of a store.
func AdminUserName(store string) string { return store + AdminUserSuffix }

// AdminSecretName is the Secret Rook writes for the admin user of a store
// (rook-ceph-object-user-<store>-<user>).
func AdminSecretName(store string) string {
	return adminSecretPrefix + store + "-" + AdminUserName(store)
}

// Manager says who owns a native user.
type Manager string

const (
	ManagerNone          Manager = ""
	ManagerRookUser      Manager = "rook_user"
	ManagerClaimOwner    Manager = "claim_owner"
	ManagerRookAdmin     Manager = "rook_admin"
	ManagerRookDashboard Manager = "rook_dashboard"
	ManagerCefiroAdmin   Manager = "cefiro_admin"
)

// Names Rook creates for itself.
const (
	RookAdminUser     = "rgw-admin-ops-user"
	RookDashboardUser = "dashboard-admin"
	ClaimUserPrefix   = "obc-"
)

// ManagedByName classifies a user by its name alone. rook_user needs the
// CephObjectStoreUser list, and claim_owner beyond the obc- prefix also the
// ObjectBuckets of the store; the caller adds those.
func ManagedByName(uid string) Manager {
	switch {
	case strings.HasPrefix(uid, ClaimUserPrefix):
		return ManagerClaimOwner
	case uid == RookAdminUser:
		return ManagerRookAdmin
	case uid == RookDashboardUser:
		return ManagerRookDashboard
	case strings.HasSuffix(uid, AdminUserSuffix):
		return ManagerCefiroAdmin
	}
	return ManagerNone
}
