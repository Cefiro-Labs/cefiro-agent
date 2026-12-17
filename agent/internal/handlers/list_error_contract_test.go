package handlers

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourceerrors"
	"context"
	"errors"
	"fmt"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"testing"
)

func TestListErrorContractDistinguishesUnavailableFromQueryFailure(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshot"}
	refused := apierrors.NewForbidden(schema.GroupResource{Group: gvk.Group, Resource: "volumesnapshots"}, "", errors.New("RBAC"))
	for _, tt := range []struct {
		name      string
		err       error
		missing   bool
		forbidden pb.ResourceQueryError_Code
	}{
		{"missing kind", &kube.CRDNotFoundError{GVK: gvk, Err: errors.New("not served")}, true, pb.ResourceQueryError_RESOURCE_KIND_UNAVAILABLE},
		{"discovery failed", errors.New("upstream discovery error containing no matches for kind"), false, pb.ResourceQueryError_QUERY_FAILED},
		{"forbidden text from elsewhere", errors.New("forbidden"), false, pb.ResourceQueryError_QUERY_FAILED},
		// docs/specs/agent-commands.md, criterion 38: the RBAC refusal is its
		// own verdict, wrapped or not, and names the kind requested.
		{"forbidden by RBAC", refused, false, pb.ResourceQueryError_RESOURCE_ACCESS_FORBIDDEN},
		{"forbidden by RBAC, wrapped", fmt.Errorf("list: %w", refused), false, pb.ResourceQueryError_RESOURCE_ACCESS_FORBIDDEN},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rm := new(MockResourceManager)
			rm.On("ListResources", mock.Anything, gvk, mock.Anything).Return(nil, tt.err)
			result := HandleListResources(context.Background(), "id", rm, &pb.ListResourcesRequest{Group: gvk.Group, ApiVersion: gvk.Version, Kind: gvk.Kind}, readsIn()).GetListResourcesResponse()
			require.NotNil(t, result.ErrorDetail)
			require.Equal(t, gvk.Group, result.ErrorDetail.Group)
			require.Equal(t, gvk.Version, result.ErrorDetail.Version)
			require.Equal(t, gvk.Kind, result.ErrorDetail.Kind)
			require.Equal(t, tt.missing, resourceerrors.IsKindUnavailable(resourceerrors.FromListResponse(result)))
			require.Equal(t, tt.forbidden, result.ErrorDetail.Code)
		})
	}
}
