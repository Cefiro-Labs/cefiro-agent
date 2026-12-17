package ceph

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// peeringMock is a Ceph client that also makes mirror peers.
type peeringMock struct {
	*mockCephClient
	token   string
	removed []string
}

func (p *peeringMock) RBDMirrorEnabled(context.Context, string) (bool, error) { return true, nil }
func (p *peeringMock) RBDMirrorBootstrapToken(context.Context, string) (string, error) {
	return p.token, nil
}
func (p *peeringMock) RBDMirrorSiteName(context.Context) (string, error) { return testFSID, nil }
func (p *peeringMock) RBDMirrorPeers(context.Context, string) ([]cephcontract.MirrorPeer, error) {
	return []cephcontract.MirrorPeer{{UUID: "u1", SiteName: "s", ClientName: "client.rbd-mirror-peer"}}, nil
}
func (p *peeringMock) RBDMirrorPeerRemove(_ context.Context, _, uuid string) error {
	p.removed = append(p.removed, uuid)
	return nil
}

// The executor's session reads the live FSID the way the admin guard does, runs
// the peering calls on the one connection and closes it (mirroring criteria 23, 30).
func TestMirrorPeeringSessionReadsTheLiveFSIDAndRunsThePeeringCalls(t *testing.T) {
	mock := newMockCephClient(readyConnInfo("rook-ceph"))
	mock.monByPrefix["fsid"] = fsidReply(testFSID)
	client := &peeringMock{mockCephClient: mock, token: "tok"}
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return client }
	mgr := mgrWithConnInfoDeps(deps, readyConnInfo("rook-ceph"))

	session, err := adminFor(mgr).OpenMirrorPeering(context.Background(), "rook-ceph")
	require.NoError(t, err)
	fsid, err := session.FSID(context.Background())
	require.NoError(t, err)
	require.Equal(t, testFSID, fsid)
	token, err := session.BootstrapToken(context.Background(), "pool")
	require.NoError(t, err)
	require.Equal(t, []byte("tok"), token)
	peers, err := session.Peers(context.Background(), "pool")
	require.NoError(t, err)
	require.Len(t, peers, 1)
	require.NoError(t, session.RemovePeer(context.Background(), "pool", "u1"))
	require.Equal(t, []string{"u1"}, client.removed)
	require.NoError(t, session.Close(context.Background()))
}

func TestMirrorPeeringSessionRefusesAsNotStartedWhenItCannotBeOpened(t *testing.T) {
	// A client that cannot make mirror peers, a namespace without material and an empty namespace.
	mgr := managerFor(newMockCephClient(readyConnInfo("rook-ceph")))
	_, err := adminFor(mgr).OpenMirrorPeering(context.Background(), "rook-ceph")
	requireNotStarted(t, err)
	_, err = adminFor(mgr).OpenMirrorPeering(context.Background(), "unknown")
	requireNotStarted(t, err)
	_, err = adminFor(mgr).OpenMirrorPeering(context.Background(), "")
	requireNotStarted(t, err)
}
