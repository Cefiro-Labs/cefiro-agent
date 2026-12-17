package commandstream

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type monitorGuardSpy struct {
	*effectSpy
	t         *testing.T
	mon, name string
	facts     nodemaint.CephFacts
	readErr   error
}

func (s *monitorGuardSpy) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	s.t.Helper()
	require.Equal(s.t, "rook-ceph", opts.Namespace)
	require.Equal(s.t, "metadata.name="+s.name, opts.FieldSelector)
	obj := unstructured.Unstructured{}
	obj.SetName(s.name)
	obj.SetNamespace(opts.Namespace)
	obj.SetKind(gvk.Kind)
	obj.SetUID("the-uid")
	obj.SetResourceVersion("37")
	obj.SetLabels(map[string]string{"app": "rook-ceph-mon", "mon": s.mon})
	return &unstructured.UnstructuredList{Items: []unstructured.Unstructured{obj}}, nil
}

func (s *monitorGuardSpy) ExecuteBoundAdminCommand(_ context.Context, namespace, op string, args map[string]string, _ string) (string, string, error) {
	s.t.Helper()
	require.Equal(s.t, "rook-ceph", namespace)
	require.Equal(s.t, nodemaint.InspectOperation, op)
	var request nodemaint.InspectRequest
	require.NoError(s.t, json.Unmarshal([]byte(args["request"]), &request))
	require.Equal(s.t, []string{s.mon}, request.Mons)
	b, err := json.Marshal(s.facts)
	require.NoError(s.t, err)
	return string(b), "", s.readErr
}

func TestMonitorDisruptionGuard(t *testing.T) {
	for _, tc := range []struct {
		name, target    string
		members, quorum []string
		readErr         error
		allowed         bool
	}{
		{"sole monitor", "a", []string{"a"}, []string{"a"}, nil, false},
		{"essential in odd quorum", "a", []string{"a", "b", "c"}, []string{"a", "b"}, nil, false},
		{"out of quorum recovery", "c", []string{"a", "b", "c"}, []string{"a", "b"}, nil, true},
		{"odd quorum with margin", "a", []string{"a", "b", "c"}, []string{"a", "b", "c"}, nil, true},
		{"even quorum without margin", "a", []string{"a", "b", "c", "d"}, []string{"a", "b", "c"}, nil, false},
		{"even quorum with margin", "a", []string{"a", "b", "c", "d"}, []string{"a", "b", "c", "d"}, nil, true},
		{"quorum unavailable", "a", nil, nil, errors.New("unavailable"), false},
		{"duplicate quorum names", "a", []string{"a", "b", "c"}, []string{"a", "b", "b"}, nil, false},
		{"unidentified monitor", "", []string{"a", "b", "c"}, []string{"a", "b", "c"}, nil, false},
	} {
		for _, shape := range []struct{ kind, version, label string }{{"Pod", "v1", "pod-v1"}, {"Pod", "", "pod-preferred-version"}, {"Deployment", "v1", "deployment-v1"}} {
			t.Run(tc.name+"/"+shape.label, func(t *testing.T) {
				kind := shape.kind
				name := "rook-ceph-mon-" + tc.target
				var cmd *v1.Command
				if kind == "Pod" {
					name += "-123-pod"
					cmd = &v1.Command{Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{Kind: kind, ApiVersion: shape.version, Namespace: "rook-ceph", Name: name}}}
				} else {
					cmd = &v1.Command{Payload: &v1.Command_RestartResourceRequest{RestartResourceRequest: &v1.RestartResourceRequest{Kind: kind, Group: "apps", ApiVersion: "v1", Namespace: "rook-ceph", Name: name}}}
				}
				spy := &monitorGuardSpy{effectSpy: &effectSpy{}, t: t, name: name, mon: tc.target, readErr: tc.readErr, facts: nodemaint.CephFacts{MonMap: tc.members, Quorum: tc.quorum, MonOkToStop: &nodemaint.Verdict{OK: true}}}
				d := scopedSpyDispatcher(spy.effectSpy)
				d.resourceManager, d.cephAdmin = spy, spy
				result := d.dispatch(context.Background(), cmd)
				var writes []spyCall
				for _, c := range spy.snapshot() {
					if c.write {
						writes = append(writes, c)
					}
				}
				if !tc.allowed {
					require.True(t, result.GetMutationNotStarted())
					require.Empty(t, writes)
					return
				}
				require.False(t, result.GetMutationNotStarted())
				require.Len(t, writes, 1)
				if kind == "Pod" {
					require.Contains(t, writes[0].args, (schema.GroupVersionKind{Version: "v1", Kind: "Pod"}).String())
				}
				require.Contains(t, writes[0].args, "the-uid")
				require.Contains(t, writes[0].args, "37")
			})
		}
	}
}
