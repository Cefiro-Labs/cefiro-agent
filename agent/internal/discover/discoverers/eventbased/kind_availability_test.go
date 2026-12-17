package eventbased

import (
	"context"
	"errors"
	"sort"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func trailerOf(t *testing.T, sets []*core.ChangeSet) *core.ChangeSet {
	t.Helper()
	for _, cs := range sets {
		if cs.Metadata.IsFinalBatch {
			return cs
		}
	}
	require.Fail(t, "the scan emitted no trailer")
	return nil
}

// The trailer of a complete scan names every kind the scan confirmed absent,
// sorted by group then kind, without repeats (object storage criterion 317).
func TestFullScanTrailerReportsConfirmedAbsentKinds(t *testing.T) {
	_, sets, partial := runScanCollect(t, &confirmingRM{})
	require.False(t, partial)

	ka := trailerOf(t, sets).Metadata.KindAvailability
	require.NotNil(t, ka)
	require.NotEmpty(t, ka.ConfirmedAbsent)
	assert.Contains(t, ka.ConfirmedAbsent, core.GroupKind{Group: objectBucketAPIGroup, Kind: "ObjectBucketClaim"})
	assert.Contains(t, ka.ConfirmedAbsent, core.GroupKind{Group: rookCephAPIGroup, Kind: "CephObjectStore"})
	assert.True(t, sort.SliceIsSorted(ka.ConfirmedAbsent, func(i, j int) bool {
		a, b := ka.ConfirmedAbsent[i], ka.ConfirmedAbsent[j]
		if a.Group != b.Group {
			return a.Group < b.Group
		}
		return a.Kind < b.Kind
	}))
	seen := map[core.GroupKind]bool{}
	for _, gk := range ka.ConfirmedAbsent {
		assert.False(t, seen[gk], "%v is listed twice", gk)
		seen[gk] = true
	}
	for _, cs := range sets {
		if !cs.Metadata.IsFinalBatch {
			assert.Nil(t, cs.Metadata.KindAvailability, "a data batch never carries the report")
		}
	}
}

// A kind whose absence could not be confirmed makes the scan partial: no
// trailer, so no report at all.
func TestUnconfirmedAbsenceIsNeverReported(t *testing.T) {
	rm := &confirmingRM{confirmErr: errors.New("exists but not discoverable")}
	_, sets, partial := runScanCollect(t, rm)
	require.True(t, partial)
	for _, cs := range sets {
		assert.Nil(t, cs.Metadata.KindAvailability)
	}
}

// With nothing absent the message is still present, with an empty list.
func TestTrailerWithNothingAbsentCarriesAnEmptyMessage(t *testing.T) {
	_, sets, partial := runScanCollect(t, &fakeObserver{})
	require.False(t, partial)

	ka := trailerOf(t, sets).Metadata.KindAvailability
	require.NotNil(t, ka)
	assert.Empty(t, ka.ConfirmedAbsent)
	assert.Contains(t, ka.CollectionMembership, "ceph.rook.io/v1/CephBlockPool")
}

func TestCoverageRejectsFallbackAndMissingTypeMetadata(t *testing.T) {
	const apiVersion = "ceph.rook.io/v1"
	for _, ver := range []string{apiVersion, "ceph.rook.io/v1beta1", ""} {
		obj := unstructured.Unstructured{Object: map[string]any{"apiVersion": ver, "kind": "CephBlockPool", "metadata": map[string]any{"name": "data", "namespace": "rook"}}}
		_, sets, partial := runScanCollect(t, &fakeObserver{items: map[string][]unstructured.Unstructured{"CephBlockPool": {obj}}})
		require.False(t, partial)
		filter, known := trailerOf(t, sets).Metadata.KindAvailability.CollectionMembership[apiVersion+"/CephBlockPool"]
		require.Equal(t, ver == apiVersion, known)
		if known {
			require.False(t, agentwire.CollectionExcludesName(filter, "rook", "data"))
			require.True(t, agentwire.CollectionExcludesName(filter, "other", "data"))
		}
	}
}

type changingCoveragePage struct {
	fakeObserver
	version, apiVersion string
}

func (f *changingCoveragePage) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	page, err := f.fakeObserver.ListResources(ctx, gvk, opts)
	if err != nil || gvk.Kind != "CephBlockPool" {
		return page, err
	}
	if opts.Continue == "" {
		page.SetContinue("0")
		page.SetResourceVersion("10")
	} else {
		page.SetResourceVersion(f.version)
		page.SetAPIVersion(f.apiVersion)
	}
	return page, nil
}

func TestCollectionEvidenceRequiresConsistentPages(t *testing.T) {
	const version = "ceph.rook.io/v1"
	for _, tc := range []struct {
		rv, gv  string
		covered bool
	}{
		{"10", version, true}, {"11", version, false}, {"", version, false}, {"10", "ceph.rook.io/v2", false},
	} {
		_, sets, partial := runScanCollect(t, &changingCoveragePage{version: tc.rv, apiVersion: tc.gv})
		require.False(t, partial)
		_, ok := trailerOf(t, sets).Metadata.KindAvailability.CollectionMembership[version+"/CephBlockPool"]
		require.Equal(t, tc.covered, ok)
	}
}
