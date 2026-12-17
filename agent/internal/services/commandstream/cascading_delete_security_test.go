package commandstream

import (
	"context"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type cascadingDeleteRecorder struct {
	kube.CommandResourceManager
	deletes int
}

func (r *cascadingDeleteRecorder) DeleteResource(context.Context, schema.GroupVersionKind, string, string) error {
	r.deletes++
	return nil
}
func (r *cascadingDeleteRecorder) ResourceExists(context.Context, schema.GroupVersionKind, string, string) (bool, error) {
	return false, nil
}

// This recording port checks the real command dispatcher, without Kubernetes.
func TestGenericDeleteCascadingResourceAdmission(t *testing.T) {
	for _, tc := range []struct {
		group, kind string
		allowed     bool
	}{
		{"", "Namespace", false},
		{"apiextensions.k8s.io", "CustomResourceDefinition", false},
		{"", "ConfigMap", true},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			recorder := &cascadingDeleteRecorder{}
			dispatcher := withoutPolicyGate(NewCommandDispatcher(slog.Default(), recorder, nil, nil, newRunContext(context.Background())))
			result := dispatcher.dispatch(context.Background(), &v1.Command{Id: "local-test", Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{Group: tc.group, ApiVersion: "v1", Kind: tc.kind, Name: "test"}}})
			if tc.allowed {
				require.Equal(t, 1, recorder.deletes)
				require.Empty(t, result.GetDeleteResourceResponse().GetError())
			} else {
				require.Zero(t, recorder.deletes)
				require.NotNil(t, result.GetErrorResponse())
				require.True(t, result.GetMutationNotStarted())
			}
		})
	}
}
