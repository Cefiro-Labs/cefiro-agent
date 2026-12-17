package rgwadmin_test

import (
	"sort"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRGWCatalogIsTheCanonicalSubset: criterion 1.
func TestRGWCatalogIsTheCanonicalSubset(t *testing.T) {
	require.Len(t, rgwadmin.Operations, 22)
	require.True(t, sort.StringsAreSorted(rgwadmin.Operations))

	var subset []string
	for _, op := range cephadmin.Operations {
		if strings.HasPrefix(op, "rgw_") {
			subset = append(subset, op)
		}
	}
	assert.Equal(t, rgwadmin.Operations, subset, "rgwadmin.Operations is exactly the rgw_ subset")

	for _, op := range cephadmin.Operations {
		want := cephadmin.ExecutorRADOS
		if strings.HasPrefix(op, "rgw_") {
			want = cephadmin.ExecutorHTTP
		}
		assert.Equal(t, want, cephadmin.Executor(op), op)
	}

	reads := map[string]bool{rgwadmin.OpUserList: true, rgwadmin.OpUserInfo: true, rgwadmin.OpUserQuotaGet: true, rgwadmin.OpMultisiteGet: true, rgwadmin.OpBucketStats: true, rgwadmin.OpBucketTraffic: true,
		rgwadmin.OpBucketList: true, rgwadmin.OpBucketRateLimitGet: true}
	for _, op := range rgwadmin.Operations {
		assert.True(t, cephadmin.IsAllowed(op), op)
		assert.True(t, cephadmin.IsGated(op), "%s is gated from the generic route", op)
		assert.Equal(t, reads[op], cephadmin.IsReadOnly(op), op)
		assert.Equal(t, reads[op], rgwadmin.IsReadOnly(op), op)
		want := "edit"
		if op == rgwadmin.OpBucketStats || op == rgwadmin.OpBucketTraffic || op == rgwadmin.OpBucketList || op == rgwadmin.OpBucketRateLimitGet {
			want = "view" // sizes and counts carry no key ids
		}
		assert.Equal(t, want, cephadmin.RequiredPermission(op), op)
	}

	// R8: no operation changes capabilities or flags.
	for _, op := range []string{"rgw_caps_add", "rgw_caps_remove"} {
		assert.False(t, cephadmin.IsAllowed(op), op)
		assert.False(t, rgwadmin.IsOperation(op), op)
	}
}

func TestStatusRoundTripsEveryCode(t *testing.T) {
	for _, c := range rgwadmin.AllCodes() {
		got, ok := rgwadmin.CodeOf(rgwadmin.Status(c))
		assert.True(t, ok, c)
		assert.Equal(t, c, got)
		assert.NotEmpty(t, rgwadmin.Text(c, true), c)
		assert.NotEmpty(t, rgwadmin.Text(c, false), c)
	}
	_, ok := rgwadmin.CodeOf("rgw:nonsense")
	assert.False(t, ok)
	_, ok = rgwadmin.CodeOf("ok")
	assert.False(t, ok)
	// Only the last four are uncertain.
	assert.True(t, rgwadmin.NotStarted(rgwadmin.CodeNoSuchBucket))
	assert.Equal(t, "The bucket was not found in the store's gateway", rgwadmin.Text(rgwadmin.CodeNoSuchBucket, false))
	assert.Contains(t, rgwadmin.Text(rgwadmin.CodeAdminRefused, false), "buckets read")
	assert.Contains(t, rgwadmin.Text(rgwadmin.CodeAdminRefused, false), "usage read")
	for _, c := range []rgwadmin.Code{rgwadmin.CodeTimeout, rgwadmin.CodeGatewayError, rgwadmin.CodeInvalidResponse, rgwadmin.CodeKeyUnidentified} {
		assert.False(t, rgwadmin.NotStarted(c), c)
	}
	assert.True(t, rgwadmin.NotStarted(rgwadmin.CodeUserOwnsBuckets))
}

func TestAdminUserCapsPatchBodies(t *testing.T) {
	assert.JSONEq(t, `{"spec":{"capabilities":{"zone":"read"}}}`, rgwadmin.AdminUserCapsPatch)
	assert.JSONEq(t, `{"spec":{"capabilities":{"zone":"read","buckets":"read","usage":"read"}}}`, rgwadmin.AdminUserCapsPatchV6)
}

func TestAdminNamesAndManagers(t *testing.T) {
	assert.Equal(t, "rook-ceph-object-user-s-s-cefiro-admin", rgwadmin.AdminSecretName("s"))
	assert.Equal(t, rgwadmin.ManagerClaimOwner, rgwadmin.ManagedByName("obc-ns-claim-uid"))
	assert.Equal(t, rgwadmin.ManagerRookAdmin, rgwadmin.ManagedByName("rgw-admin-ops-user"))
	assert.Equal(t, rgwadmin.ManagerRookDashboard, rgwadmin.ManagedByName("dashboard-admin"))
	assert.Equal(t, rgwadmin.ManagerCefiroAdmin, rgwadmin.ManagedByName("s-cefiro-admin"))
	assert.Equal(t, rgwadmin.ManagerNone, rgwadmin.ManagedByName("alice"))
}
