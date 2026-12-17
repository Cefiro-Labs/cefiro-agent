package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// failingCensusRM is censusRM with one census read broken: the listing of
// failKind fails, or (noCluster) the CephCluster listing lacks ns-a's.
type failingCensusRM struct {
	*censusRM
	failKind  string
	noCluster bool
}

func (r failingCensusRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind == r.failKind {
		return nil, errors.New(strings.ToLower(gvk.Kind) + "s is forbidden")
	}
	list, err := r.censusRM.ListResources(ctx, gvk, opts)
	if err == nil && r.noCluster && gvk.Kind == "CephCluster" {
		list.Items = slices.DeleteFunc(list.Items, func(u unstructured.Unstructured) bool { return u.GetNamespace() == "ns-a" })
	}
	return list, err
}

// stalledPGStat answers like osdDumpSequence, but the manager never answers
// `pg stat`: the read waits out the collect budget.
type stalledPGStat struct{ *osdDumpSequence }

func (c stalledPGStat) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	var req map[string]any
	_ = json.Unmarshal(args, &req)
	if req["prefix"] == "pg stat" {
		<-ctx.Done()
		return nil, "", ctx.Err()
	}
	return c.osdDumpSequence.MonCommand(ctx, args)
}

// Capacity census criterion 8 (docs/specs/capacity-census.md): a collect that
// cannot build or verify its storage census publishes the rest of its
// snapshot without one, and counts one ceph/census_unavailable drop (not a
// census_osd_set_changed one). A census that is built counts nothing, nor
// does one a collect skips because its budget ran out.
func TestStorageCensusFailureIsCounted(t *testing.T) {
	dump := osdDumpJSON(100, uuid.NewString(), map[int]string{0: uuid.NewString(), 1: uuid.NewString()})
	unavailable := metrics.DropCounter(metrics.DropCeph, "census_unavailable")
	changed := metrics.DropCounter(metrics.DropCeph, "census_osd_set_changed")
	for _, tc := range []struct {
		name    string
		rm      kube.ResourceObserver
		statErr error
		built   bool
	}{
		{"the OSD pod listing fails", failingCensusRM{censusRM: &censusRM{}, failKind: "Pod"}, nil, false},
		{"the Node listing fails", failingCensusRM{censusRM: &censusRM{}, failKind: "Node"}, nil, false},
		{"the cluster census cannot be built", failingCensusRM{censusRM: &censusRM{}, failKind: "Namespace"}, nil, false},
		{"the namespace has no CephCluster", failingCensusRM{censusRM: &censusRM{}, noCluster: true}, nil, false},
		{"the verification read fails", &censusRM{}, errors.New("mon command timed out"), false},
		{"a census that is built", &censusRM{}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collector, client := censusHarnessWith(t, tc.rm, dump)
			client.mu.Lock()
			client.statErr = tc.statErr
			client.mu.Unlock()
			beforeUnavailable, beforeChanged := testutil.ToFloat64(unavailable), testutil.ToFloat64(changed)

			snap, err := collector.Collect(context.Background(), "ns-a")
			require.NoError(t, err)
			require.NotNil(t, snap.OSDs, "the rest of the snapshot is published")
			require.Equal(t, beforeChanged, testutil.ToFloat64(changed))
			if tc.built {
				require.NotNil(t, snap.CapacityInventory)
				require.Equal(t, beforeUnavailable, testutil.ToFloat64(unavailable))
				return
			}
			require.Nil(t, snap.CapacityInventory)
			require.Equal(t, beforeUnavailable+1, testutil.ToFloat64(unavailable), "one census_unavailable drop")
		})
	}

	t.Run("the collect budget runs out", func(t *testing.T) {
		collector, client := censusHarnessWith(t, &censusRM{}, dump)
		collector.timeout = 200 * time.Millisecond
		wiringOf(mgrOf(collector)).deps.clientFactory = func(CephConnInfo) CephClient { return stalledPGStat{client} }
		beforeUnavailable, beforeChanged := testutil.ToFloat64(unavailable), testutil.ToFloat64(changed)

		snap, err := collector.Collect(context.Background(), "ns-a")
		require.NoError(t, err)
		require.Contains(t, snap.MissingRequired, "pg_stat", "the budget ran out at pg stat")
		require.NotNil(t, snap.OSDs)
		require.Nil(t, snap.CapacityInventory, "no census once the budget is spent")
		require.Equal(t, beforeUnavailable, testutil.ToFloat64(unavailable), "a skipped census is not counted")
		require.Equal(t, beforeChanged, testutil.ToFloat64(changed))
	})
}
