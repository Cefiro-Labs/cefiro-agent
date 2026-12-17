package rgwadmin

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

func storeUserCR(ns, name, store, cluster string) unstructured.Unstructured {
	spec := map[string]any{"store": store}
	if cluster != "" {
		spec["clusterNamespace"] = cluster
	}
	return obj("ceph.rook.io/v1", "CephObjectStoreUser", ns, name, spec)
}

func objectBucket(cephUser, store, storeNS string) unstructured.Unstructured {
	return obj("objectbucket.io/v1alpha1", "ObjectBucket", "", "obc-"+cephUser, map[string]any{
		"additionalState": map[string]any{"cephUser": cephUser, "objectStoreName": store, "objectStoreNamespace": storeNS}})
}

var mutations = []string{api.OpUserCreate, api.OpUserModify, api.OpUserRemove, api.OpKeyCreate, api.OpKeyRemove,
	api.OpSubuserCreate, api.OpSubuserModify, api.OpSubuserRemove, api.OpSwiftKeyCreate, api.OpUserQuotaSet}

// TestRGWMutationsRefuseUsersRookOrCefiroManage: criterion 22.
func TestRGWMutationsRefuseUsersRookOrCefiroManage(t *testing.T) {
	setup := func(e *env) {
		e.kube.objects["CephObjectStoreUser"] = append(e.kube.objects["CephObjectStoreUser"],
			storeUserCR("rook-ceph", "rook-owned", testStore, ""),
			storeUserCR("apps", "app-owned", testStore, testStoreNS),
			storeUserCR("rook-ceph", "other-store-user", "other", ""),
			storeUserCR("apps", "other-cluster-user", testStore, "other-cluster"))
		e.kube.objects["ObjectBucket"] = []unstructured.Unstructured{
			objectBucket("claim-owner", testStore, testStoreNS),
			objectBucket("other-claim-owner", "other", testStoreNS),
		}
		for _, id := range []string{"obc-ns-claim-uid", "rgw-admin-ops-user", "dashboard-admin", "my-store-cefiro-admin", "x-cefiro-admin",
			"rook-owned", "app-owned", "claim-owner", "other-store-user", "other-cluster-user", "other-claim-owner", "free"} {
			e.rgw.add(&fakeUser{ID: id, Display: id})
		}
	}
	managed := []string{"obc-ns-claim-uid", "rgw-admin-ops-user", "dashboard-admin", "my-store-cefiro-admin", "x-cefiro-admin", "rook-owned", "app-owned", "claim-owner"}
	free := []string{"other-store-user", "other-cluster-user", "other-claim-owner", "free"}

	for _, op := range mutations {
		for _, uid := range managed {
			t.Run(op+"/"+uid, func(t *testing.T) {
				e := newEnv(t)
				setup(e)
				_, _, err := e.exec1(op, uid)
				wantCode(t, err, api.CodeManagedUser)
				assert.True(t, err.(*Error).MutationNotStarted())
				assert.Empty(t, e.rgw.seen(), "nothing reached the gateway")
			})
		}
	}
	t.Run("users of other stores and clusters are not managed", func(t *testing.T) {
		for _, uid := range free {
			e := newEnv(t)
			setup(e)
			_, err := e.run(api.OpUserModify, "uid", uid, "suspended", "true")
			assert.NoError(t, err, uid)
		}
	})
	t.Run("the three reads are not refused", func(t *testing.T) {
		e := newEnv(t)
		setup(e)
		for _, op := range []string{api.OpUserInfo, api.OpUserQuotaGet} {
			_, _, err := e.exec1(op, "obc-ns-claim-uid")
			assert.NoError(t, err, op)
		}
		_, err := e.run(api.OpUserList)
		assert.NoError(t, err)
	})
	t.Run("a live list that cannot be read fails closed", func(t *testing.T) {
		for _, kind := range []string{"CephObjectStoreUser", "ObjectBucket"} {
			e := newEnv(t)
			setup(e)
			e.kube.listErr[kind] = errors.New("forbidden")
			_, err := e.run(api.OpUserModify, "uid", "free", "suspended", "true")
			wantCode(t, err, api.CodeManagedUnchecked)
			assert.True(t, err.(*Error).MutationNotStarted())
			assert.Empty(t, e.rgw.writes())
			// A read does not consult the managed lists (the admin user read is not one).
			if kind == "ObjectBucket" {
				_, err = e.run(api.OpUserInfo, "uid", "free")
				require.NoError(t, err)
			}
		}
	})
}
