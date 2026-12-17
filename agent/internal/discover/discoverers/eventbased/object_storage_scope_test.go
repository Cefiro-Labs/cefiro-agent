package eventbased

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// absentObjectBucketRM reports the objectbucket.io kinds as unknown to
// discovery, as cached discovery does for a CRD that is not installed, and
// confirms the absence.
type absentObjectBucketRM struct {
	fakeObserver
	confirmed []string
}

func (a *absentObjectBucketRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Group == objectBucketAPIGroup {
		return nil, &kube.CRDNotFoundError{GVK: gvk, Err: errors.New("no match")}
	}
	return &unstructured.UnstructuredList{}, nil
}

func (a *absentObjectBucketRM) ConfirmKindAbsent(_ context.Context, gvk schema.GroupVersionKind) error {
	a.confirmed = append(a.confirmed, gvk.Group+"/"+gvk.Kind)
	return nil
}

// object-storage decision D11 and agent-data-scope criterion 8: a cluster
// without the lib-bucket-provisioner CRDs (no ObjectBucketClaim or ObjectBucket
// kind at all) is a complete scan, not a partial one, once each absence is
// confirmed: stale cleanup must still run for every other kind.
func TestFullScan_AbsentObjectBucketCRDsKeepTheTrailer(t *testing.T) {
	rm := &absentObjectBucketRM{}
	_, sets, partial := runScanCollect(t, rm)

	assert.True(t, hasTrailer(sets))
	assert.False(t, partial)
	assert.ElementsMatch(t, []string{"objectbucket.io/ObjectBucketClaim", "objectbucket.io/ObjectBucket"}, rm.confirmed)
}

func bucketEventObjects() []unstructured.Unstructured {
	event := func(name, claim string) unstructured.Unstructured {
		return unstructured.Unstructured{Object: map[string]interface{}{
			"kind":     "Event",
			"metadata": map[string]interface{}{"name": name, "namespace": "app", "resourceVersion": "1"},
			"involvedObject": map[string]interface{}{
				"kind": "ObjectBucketClaim", "name": claim, "apiVersion": "objectbucket.io/v1alpha1", "namespace": "app",
			},
		}}
	}
	return []unstructured.Unstructured{event("photos-event", "photos"), event("backups-event", "backups"), event("unclassed-event", "classless")}
}

// agent-data-scope criteria 4 and 8: a bucket claim whose StorageClass has a
// Rook bucket provisioner (the plain name or a prefixed one) ships its Events
// from a namespace the agent does not track; a claim of another provisioner,
// or of no class, ships none, though the claims themselves are reported whole.
func TestScanEvents_BucketClaimEventsFollowTheBucketProvisioner(t *testing.T) {
	claim := func(name string, class string) unstructured.Unstructured {
		spec := map[string]interface{}{}
		if class != "" {
			spec["storageClassName"] = class
		}
		return goldenObject("ObjectBucketClaim", "app", name, "1", map[string]interface{}{"spec": spec})
	}
	for _, provisioner := range []string{"ceph.rook.io/bucket", "rook-ceph.ceph.rook.io/bucket", "team.ceph.rook.io/bucket"} {
		t.Run(provisioner, func(t *testing.T) {
			rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
				"CephCluster": {goldenObject("CephCluster", "rook-ceph", "prod", "1", nil)},
				"StorageClass": {
					goldenObject("StorageClass", "", "ceph-bucket", "1", map[string]interface{}{"provisioner": provisioner}),
					goldenObject("StorageClass", "", "minio-bucket", "1", map[string]interface{}{"provisioner": "min.io/bucket"}),
				},
				"ObjectBucketClaim": {claim("photos", "ceph-bucket"), claim("backups", "minio-bucket"), claim("classless", "")},
				"Event":             bucketEventObjects(),
			}}
			d, sets, _ := runScanCollect(t, rm)

			claims := 0
			for _, cs := range sets {
				for _, c := range append(slices.Clone(cs.Added), cs.Updated...) {
					if c.Identifier.Kind == "ObjectBucketClaim" {
						claims++
					}
				}
			}
			require.Equal(t, 3, claims, "claims are reported whole, whatever their provisioner")

			d.scanEvents(context.Background())
			got := involved(drain(d))
			require.True(t, got["app/ObjectBucketClaim/photos"], "the Rook bucket claim's Events ship")
			require.False(t, got["app/ObjectBucketClaim/backups"], "a claim of another provisioner ships no Events")
			require.False(t, got["app/ObjectBucketClaim/classless"], "a claim with no class ships no Events")
			require.NotContains(t, d.TrackedScope().Claims, "app", "a bucket claim adds no namespace to the log or read scopes")
		})
	}
}

// agent-data-scope criterion 24 on the watch path: a bucket reports without
// spec.authentication whichever path ships it, and the cached object that the
// informer shares is not changed.
func TestEnrichDataDropsObjectBucketAuthenticationWithoutMutatingTheSource(t *testing.T) {
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	spec := map[string]interface{}{"authentication": map[string]interface{}{"accessKeys": map[string]interface{}{"secretAccessKey": "x"}}, "storageClassName": "c"}
	source := map[string]interface{}{"apiVersion": "objectbucket.io/v1alpha1", "kind": "ObjectBucket", "metadata": map[string]interface{}{"name": "b"}, "spec": spec}

	data := d.enrichData(source, nil)

	require.NotContains(t, data["spec"], "authentication")
	require.Equal(t, "c", data["spec"].(map[string]interface{})["storageClassName"])
	require.Contains(t, spec, "authentication", "the shared object keeps its field")
}
