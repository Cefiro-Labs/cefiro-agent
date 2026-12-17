package rgwadmin

import (
	"context"
	"errors"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
)

// absentLister answers every list with the kind's CRD being unknown, and confirms the absence or not.
type absentLister struct{ confirmed bool }

func (a absentLister) ListResources(_ context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (*unstructured.UnstructuredList, error) {
	return nil, &kube.CRDNotFoundError{GVK: gvk, Err: errors.New("no matches for kind")}
}

func (a absentLister) ConfirmKindAbsent(context.Context, schema.GroupVersionKind) error {
	if a.confirmed {
		return nil
	}
	return errors.New("the CRD exists")
}
