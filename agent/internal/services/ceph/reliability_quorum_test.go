package ceph

import (
	"context"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestCollectedMonMapCarriesQuorumFromSameObservation(t *testing.T) {
	info := readyConnInfo("rook-ceph")
	client := newMockCephClient(info).withDefaultCollectResponses()
	client.monByPrefix["mon dump"] = []byte(`{"epoch":11,"fsid":"current","quorum":[1],"mons":[{"name":"a","rank":0},{"name":"b","rank":1}]}`)
	// The leadership read cannot override the membership obtained from mon dump.
	client.monByPrefix["quorum_status"] = []byte(`{"monmap":{"epoch":11,"fsid":"current"},"quorum":[0],"quorum_leader_name":"a"}`)
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return client }
	collector := collectorFor(mgrWithConnInfoDeps(deps, info), nil, time.Second)
	defer collector.CloseConnections(context.Background())
	snap, err := collector.Collect(context.Background(), info.Namespace)
	require.NoError(t, err)
	require.JSONEq(t, `{"epoch":11,"fsid":"current","quorum":[1],"mons":[{"name":"a","rank":0},{"name":"b","rank":1}]}`, string(snap.MONs))
}
