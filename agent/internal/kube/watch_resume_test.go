package kube

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	k8stesting "k8s.io/client-go/testing"
)

// A resumed watch opens at the caller's resourceVersion (no "now" probe) and
// asks for bookmarks; a StartFromNow watch reports the version it resolved, so
// the caller can resume a later watch from it even if this one stays quiet.
func TestWatchResources_ResumesFromResourceVersionWithBookmarks(t *testing.T) {
	podGVK := schema.GroupVersionKind{Version: "v1", Kind: "Pod"}

	t.Run("resume", func(t *testing.T) {
		rm, dynamicClient := newTestResourceManager(t, nil)
		var got metav1.ListOptions
		lists := 0
		dynamicClient.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			lists++
			return true, &unstructured.UnstructuredList{}, nil
		})
		dynamicClient.PrependWatchReactor("pods", func(a k8stesting.Action) (bool, watch.Interface, error) {
			got = a.(k8stesting.WatchActionImpl).GetListOptions()
			return true, watch.NewFake(), nil
		})
		w, err := rm.WatchResources(context.Background(), podGVK, ListOptions{Namespace: "ns", ResourceVersion: "42", StartFromNow: true, AllowWatchBookmarks: true})
		require.NoError(t, err)
		assert.Equal(t, "42", got.ResourceVersion)
		assert.True(t, got.AllowWatchBookmarks)
		assert.Zero(t, lists, "a resumed watch needs no probe list")
		assert.Equal(t, "42", WatchStartResourceVersion(w))
	})

	t.Run("start from now", func(t *testing.T) {
		rm, dynamicClient := newTestResourceManager(t, nil)
		var got metav1.ListOptions
		dynamicClient.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			l := &unstructured.UnstructuredList{}
			l.SetResourceVersion("77")
			return true, l, nil
		})
		dynamicClient.PrependWatchReactor("pods", func(a k8stesting.Action) (bool, watch.Interface, error) {
			got = a.(k8stesting.WatchActionImpl).GetListOptions()
			return true, watch.NewFake(), nil
		})
		w, err := rm.WatchResources(context.Background(), podGVK, ListOptions{Namespace: "ns", StartFromNow: true})
		require.NoError(t, err)
		assert.Equal(t, "77", got.ResourceVersion)
		assert.Equal(t, "77", WatchStartResourceVersion(w))
	})

	t.Run("foreign watch", func(t *testing.T) {
		assert.Empty(t, WatchStartResourceVersion(watch.NewFake()))
	})
}
