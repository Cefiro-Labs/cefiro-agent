package kube

import (
	"encoding/json"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	kt "k8s.io/client-go/testing"
)

// installApplyFixture supplies persistence for orchestration unit tests. It is
// deliberately NOT an SSA ownership simulator; HTTP contract tests validate
// the wire request and cluster integration validates Kubernetes field ownership.
func installApplyFixture(client *fake.FakeDynamicClient) {
	client.PrependReactor("patch", "*", func(action kt.Action) (bool, runtime.Object, error) {
		patch := action.(kt.PatchAction)
		if patch.GetPatchType() != types.ApplyPatchType {
			return false, nil, nil
		}
		desired := &unstructured.Unstructured{}
		if err := json.Unmarshal(patch.GetPatch(), &desired.Object); err != nil {
			return true, nil, err
		}
		tracker := client.Tracker()
		live, err := tracker.Get(action.GetResource(), action.GetNamespace(), patch.GetName())
		exists := err == nil
		if err != nil && !k8serrors.IsNotFound(err) {
			return true, nil, err
		}
		if exists {
			liveMap, err := runtime.DefaultUnstructuredConverter.ToUnstructured(live)
			if err != nil {
				return true, nil, err
			}
			fixtureMerge(liveMap, desired.Object)
			desired.Object = liveMap
		}
		if len(action.(kt.PatchActionImpl).GetPatchOptions().DryRun) > 0 {
			return true, desired, nil
		}
		if exists {
			err = tracker.Update(action.GetResource(), desired, action.GetNamespace())
		} else {
			err = tracker.Create(action.GetResource(), desired, action.GetNamespace())
		}
		return true, desired, err
	})
}
func fixtureMerge(dst, src map[string]interface{}) {
	for k, v := range src {
		if nested, ok := v.(map[string]interface{}); ok {
			if old, ok := dst[k].(map[string]interface{}); ok {
				fixtureMerge(old, nested)
				continue
			}
		}
		dst[k] = v
	}
}
