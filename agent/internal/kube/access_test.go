package kube

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestReadAccessNamesOnlyASingleNameSelector(t *testing.T) {
	cm := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
	require.Equal(t, []Access{{Verb: "list", Resource: "configmaps", Name: "x"}, {Verb: "watch", Resource: "configmaps", Name: "x"}},
		ReadAccess(cm, "metadata.name=x", false, "list", "watch"))
	for _, selector := range []string{"", "metadata.name=x,metadata.namespace=y", "metadata.name!=x", "metadata.namespace=x"} {
		require.Equal(t, "", ReadAccess(cm, selector, false, "list")[0].Name, selector)
	}
	snap := schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshotClass"}
	require.Equal(t, Access{Verb: "watch", Group: "snapshot.storage.k8s.io", Resource: "volumesnapshotclasses", Optional: true},
		ReadAccess(snap, "", true, "watch")[0])
}
