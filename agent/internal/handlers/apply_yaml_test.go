package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestHandleApplyYAML(t *testing.T) {
	cmdID := uuid.New().String()
	yamlContent := `
apiVersion: v1
kind: ConfigMap
metadata:
  name: my-test-cm
  namespace: default
data:
  key: value
`

	req := &pb.ApplyYamlRequest{Yaml: yamlContent}

	t.Run("should apply manifest and return per-object summary on success", func(t *testing.T) {
		// Arrange
		mockRM := new(MockResourceManager)

		applied := []kube.AppliedResource{
			{Version: "v1", Kind: "ConfigMap", Namespace: "default", Name: "my-test-cm", Operation: "applied"},
		}
		mockRM.On("ApplyManifest", mock.Anything, []byte(yamlContent)).Return(applied, nil).Once()

		// Act
		result := HandleApplyYAML(context.Background(), cmdID, mockRM, req)

		// Assert
		require.NotNil(t, result)
		assert.Equal(t, cmdID, result.CommandId)

		responsePayload := result.GetApplyYamlResponse()
		require.NotNil(t, responsePayload)
		assert.Empty(t, responsePayload.Error)

		var summary map[string]interface{}
		require.NoError(t, json.Unmarshal([]byte(responsePayload.JsonOutput), &summary))
		assert.Equal(t, float64(1), summary["applied"])
		assert.Equal(t, float64(0), summary["failed"])

		mockRM.AssertExpectations(t)
	})

	t.Run("should report failure when every document fails to apply", func(t *testing.T) {
		// Arrange
		mockRM := new(MockResourceManager)
		applied := []kube.AppliedResource{
			{Version: "v1", Kind: "ConfigMap", Name: "my-test-cm", Error: "boom"},
		}
		mockRM.On("ApplyManifest", mock.Anything, []byte(yamlContent)).Return(applied, nil).Once()

		// Act
		result := HandleApplyYAML(context.Background(), cmdID, mockRM, req)

		// Assert
		require.NotNil(t, result)
		responsePayload := result.GetApplyYamlResponse()
		require.NotNil(t, responsePayload)
		assert.Contains(t, responsePayload.Error, "failed to apply")

		mockRM.AssertExpectations(t)
	})

	t.Run("nil request returns validation error", func(t *testing.T) {
		result := HandleApplyYAML(context.Background(), cmdID, nil, nil)
		assert.True(t, result.MutationNotStarted)
		assert.Contains(t, result.GetErrorResponse().GetError(), "empty manifest")
	})

	t.Run("empty yaml returns validation error", func(t *testing.T) {
		result := HandleApplyYAML(context.Background(), cmdID, nil, &pb.ApplyYamlRequest{})
		assert.True(t, result.MutationNotStarted)
		assert.Contains(t, result.GetErrorResponse().GetError(), "empty manifest")
	})

	t.Run("partial failure reports mixed summary", func(t *testing.T) {
		mockRM := new(MockResourceManager)
		applied := []kube.AppliedResource{
			{Version: "v1", Kind: "ConfigMap", Name: "good", Operation: "applied"},
			{Version: "v1", Kind: "ConfigMap", Name: "bad", Error: "boom"},
		}
		mockRM.On("ApplyManifest", mock.Anything, []byte(yamlContent)).Return(applied, nil).Once()

		result := HandleApplyYAML(context.Background(), cmdID, mockRM, req)
		resp := result.GetApplyYamlResponse()
		require.NotNil(t, resp)
		assert.Contains(t, resp.GetError(), "1 of 2 documents failed")
		assert.NotEmpty(t, resp.GetJsonOutput())
		mockRM.AssertExpectations(t)
	})

	t.Run("created but unowned documents are not counted as failed writes", func(t *testing.T) {
		// A replaced auxiliary of a complete CSI bundle (criterion 6).
		mockRM := new(MockResourceManager)
		applied := []kube.AppliedResource{
			{Group: "csi.ceph.io", Version: "v1", Kind: "Driver", Name: "drv", Operation: "applied"},
			{Version: "v1", Kind: "ServiceAccount", Name: "sa", Error: "created CSI resource ownership could not be established", Unowned: true},
		}
		mockRM.On("ApplyManifest", mock.Anything, []byte(yamlContent)).Return(applied, nil).Once()

		resp := HandleApplyYAML(context.Background(), cmdID, mockRM, req).GetApplyYamlResponse()
		require.NotNil(t, resp)
		assert.Equal(t, "1 of 2 documents created without established ownership (first error: ServiceAccount/sa: created CSI resource ownership could not be established)", resp.GetError())
		mockRM.AssertExpectations(t)
	})

	t.Run("should return an error if manifest is structurally empty", func(t *testing.T) {
		// Arrange
		mockRM := new(MockResourceManager)
		expectedError := errors.New("manifest contained no valid Kubernetes documents")
		mockRM.On("ApplyManifest", mock.Anything, []byte(yamlContent)).Return([]kube.AppliedResource{}, expectedError).Once()

		// Act
		result := HandleApplyYAML(context.Background(), cmdID, mockRM, req)

		// Assert
		require.NotNil(t, result)
		responsePayload := result.GetApplyYamlResponse()
		require.NotNil(t, responsePayload)
		assert.Equal(t, expectedError.Error(), responsePayload.Error)
		assert.Empty(t, responsePayload.JsonOutput)

		mockRM.AssertExpectations(t)
	})
}

// docs/specs/kubernetes-writes.md, criterion 52: an editor apply runs only
// under the editor's field manager; it never falls back to applying as
// Cefiro's features.
func TestHandleEditorApplyYAMLNeverFallsBackToFeatureApply(t *testing.T) {
	req := &pb.ApplyYamlRequest{Yaml: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n  namespace: apps\n"}
	rm := new(MockResourceManager)
	applied := []kube.AppliedResource{{Version: "v1", Kind: "ConfigMap", Name: "c", Operation: "applied"}}
	rm.On("ApplyEditorManifest", mock.Anything, []byte(req.Yaml)).Return(applied, nil).Once()
	result := HandleEditorApplyYAML(context.Background(), "editor", rm, req)
	require.Empty(t, result.GetApplyYamlResponse().GetError())
	rm.AssertExpectations(t)
	rm.AssertNotCalled(t, "ApplyManifest", mock.Anything, mock.Anything)
}
