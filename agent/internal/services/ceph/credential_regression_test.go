package ceph

import (
	"context"
	"io"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
	"log/slog"
	"testing"
)

func TestDeletedSecretInvalidatesPreviouslyValidCredentials(t *testing.T) {
	deps := newTestDependencies()

	m := newTestConnManager(deps, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	m.addCephClusterPresence("rook", "uid")
	m.updateCreds(context.Background(), "rook", "client.admin", "old")
	w := watch.NewRaceFreeFake()
	w.Delete(&unstructured.Unstructured{Object: map[string]interface{}{"metadata": map[string]interface{}{"namespace": "rook", "name": "rook-ceph-mon"}}})
	w.Stop()
	m.runSecretEvents(context.Background(), "rook", w)
	info, _ := m.GetConnInfo("rook")
	if info.SecretKey != "" || info.Username != "" {
		t.Fatal("deleted credentials remain usable")
	}
}
