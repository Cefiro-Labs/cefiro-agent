package rgwadmin

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// TestEveryRGWOperationHasOneExecutor: criterion 2 (the agent half). The
// executor's catalog is exactly the HTTP class of the canonical list, and a name
// it does not know is refused as not started before anything is read.
func TestEveryRGWOperationHasOneExecutor(t *testing.T) {
	for _, op := range api.Operations {
		_, ok := operations[op]
		assert.True(t, ok, op)
	}
	assert.Len(t, operations, len(api.Operations))

	e := newEnv(t)
	for _, op := range []string{"rgw_caps_add", "osd_out", ""} {
		_, status, err := e.exec.Execute(context.Background(), testStoreNS, op, baseArgs("uid", "alice"))
		wantCode(t, err, api.CodeInvalidArguments)
		assert.Equal(t, "rgw:invalid_arguments", status)
		assert.True(t, err.(*Error).MutationNotStarted())
	}
	assert.Empty(t, e.rgw.seen())
	assert.Empty(t, e.kube.secretGets)
}

// TestRGWOperationsAreRefusedWhenAdminOpsAreOff: criterion 4 (the executor half).
func TestRGWOperationsAreRefusedWhenAdminOpsAreOff(t *testing.T) {
	counting := &countingKube{}
	e := newEnv(t, func(e *env, c *Config) { c.Enabled = false; c.Kube = counting })
	for _, op := range api.Operations {
		out, status, err := e.exec1(op, "alice")
		wantCode(t, err, api.CodeDisabled)
		assert.Equal(t, "rgw:disabled", status)
		assert.Empty(t, out)
		assert.True(t, err.(*Error).MutationNotStarted())
	}
	assert.Zero(t, counting.calls, "nothing was read")
	assert.Empty(t, e.rgw.seen())
	var nilExec *Executor
	_, _, err := nilExec.Execute(context.Background(), testStoreNS, api.OpUserList, baseArgs())
	wantCode(t, err, api.CodeDisabled)
}

type countingKube struct{ calls int }

func (c *countingKube) List(context.Context, schema.GroupVersionKind, string, string) ([]unstructured.Unstructured, error) {
	c.calls++
	return nil, nil
}
func (c *countingKube) GetSecret(context.Context, string, string) (map[string][]byte, error) {
	c.calls++
	return nil, nil
}

// TestRGWOperationsAreBoundToTheReviewedStore: criterion 11, and the store
// refusals of criterion 13 (no TLS, no endpoint) and external stores.
func TestRGWOperationsAreBoundToTheReviewedStore(t *testing.T) {
	cases := map[string]struct {
		store unstructured.Unstructured
		args  []string
		want  api.Code
	}{
		"recreated store":  {storeObject("11111111-2222-3333-4444-555555555555", int64(443), "https://x", nil), nil, api.CodeStoreChanged},
		"external store":   {storeObject(testStoreUID, int64(443), "https://x", map[string]any{"gateway": map[string]any{"securePort": int64(443), "externalRgwEndpoints": []any{map[string]any{"ip": "10.0.0.1"}}}}), nil, api.CodeStoreUnsupported},
		"no securePort":    {storeObject(testStoreUID, nil, "https://x", nil), nil, api.CodeNoTLS},
		"zero securePort":  {storeObject(testStoreUID, int64(0), "https://x", nil), nil, api.CodeNoTLS},
		"no secure endpnt": {storeObject(testStoreUID, int64(443), "", nil), nil, api.CodeNoEndpoint},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.kube.objects["CephObjectStore"] = []unstructured.Unstructured{tc.store}
			_, err := e.run(api.OpUserInfo, "uid", "alice")
			wantCode(t, err, tc.want)
			assert.True(t, err.(*Error).MutationNotStarted())
			assert.Empty(t, e.rgw.seen())
			assert.Empty(t, e.kube.secretGets, "the Secret is read only for a store that passed")
		})
	}
	t.Run("missing store", func(t *testing.T) {
		e := newEnv(t)
		e.kube.objects["CephObjectStore"] = nil
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		wantCode(t, err, api.CodeStoreNotFound)
		assert.Empty(t, e.rgw.seen())
	})
	t.Run("the matching store works", func(t *testing.T) {
		e := newEnv(t)
		res, err := e.run(api.OpUserInfo, "uid", "alice")
		require.NoError(t, err)
		assert.Equal(t, "alice", res.User.UserID)
	})
	t.Run("a UID of another store is the same refusal for a write", func(t *testing.T) {
		e := newEnv(t)
		_, err := e.run(api.OpUserRemove, "uid", "alice", "store_uid", "11111111-2222-3333-4444-555555555555")
		wantCode(t, err, api.CodeStoreChanged)
		assert.Empty(t, e.rgw.writes())
	})
}
