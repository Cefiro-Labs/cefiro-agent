package kube

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func bucketClaimObject() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "objectbucket.io/v1alpha1", "kind": "ObjectBucketClaim",
		"metadata": map[string]interface{}{"name": "b", "namespace": "ns"},
	}}
}

// A write to a kind whose CRD is confirmed absent is refused with the typed
// error before any request (object storage criterion 322).
func TestUnmappedConfirmedAbsentKindIsTyped(t *testing.T) {
	rm, _ := rmWithDiscoveryMiss(t, nil)
	obj := bucketClaimObject()

	t.Run("object interface", func(t *testing.T) {
		_, _, err := rm.resourceInterface(t.Context(), obj.GroupVersionKind(), "ns", scopeObject)
		var absent *KindNotInstalledError
		require.ErrorAs(t, err, &absent)
		assert.Equal(t, "objectbucket.io", absent.GVK.Group)
		assert.Equal(t, "ObjectBucketClaim", absent.GVK.Kind)
		var evidence interface{ MutationNotStarted() bool }
		require.ErrorAs(t, err, &evidence)
		assert.True(t, evidence.MutationNotStarted())
	})

	t.Run("manifest dry run", func(t *testing.T) {
		err := rm.dryRunObject(context.Background(), obj, nil, nil, manifestMode{})
		var absent *KindNotInstalledError
		require.ErrorAs(t, err, &absent)
		assert.Contains(t, err.Error(), "no CRD installed")
	})

	t.Run("listing stays untyped", func(t *testing.T) {
		_, err := rm.getCollectionInterface(t.Context(), obj.GroupVersionKind(), "ns")
		require.Error(t, err)
		var absent *KindNotInstalledError
		assert.False(t, errors.As(err, &absent))
	})
}

// An absence the CRD read does not confirm (the CRD exists) stays the untyped
// refusal, so a stale discovery never reads as "not installed".
func TestUnconfirmedAbsenceStaysUntyped(t *testing.T) {
	rm, _ := rmWithDiscoveryMiss(t, nil, cephClusterCRD())
	_, _, err := rm.resourceInterface(t.Context(), cephClusterGVK, "ns", scopeObject)
	require.Error(t, err)
	var absent *KindNotInstalledError
	assert.False(t, errors.As(err, &absent))
	var unmapped *unmappedKindError
	assert.True(t, errors.As(err, &unmapped))
}
