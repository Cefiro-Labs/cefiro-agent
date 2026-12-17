package main

import (
	"context"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/scheme"
)

// docs/specs/object-storage.md decision D23: the fake dynamic client behind
// the lifecycle tests serves a list for every kind the full scan lists. A fake
// client panics on a list of a kind it was not told, so a scanned kind added
// without it would take down discovery in every test that starts one.
func TestFakeListKindsServeEveryScannedKind(t *testing.T) {
	client := fake.NewSimpleDynamicClientWithCustomListKinds(scheme.Scheme, fakeCustomListKinds(t))
	scanned := eventbased.ScannedKinds()
	require.NotEmpty(t, scanned)
	for _, gvk := range scanned {
		t.Run(gvk.Kind, func(t *testing.T) {
			gvr, _ := meta.UnsafeGuessKindToResource(gvk)
			require.NotPanics(t, func() {
				list, err := client.Resource(gvr).List(context.Background(), metav1.ListOptions{})
				require.NoError(t, err)
				require.Empty(t, list.Items)
			})
		})
	}
}
