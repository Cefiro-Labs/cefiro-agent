package cephx

import (
	"encoding/json"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func validEvidence() MountMaintenance {
	return MountMaintenance{Protocol: 1, ClusterUID: "cluster", Generation: 2, OperationID: "operation", Verified: true, Phase: "complete", Blockers: []string{}, Nodes: []MountNode{{Name: "node", UID: "node-uid", BootID: "boot", Phase: "verified", UnmountedAt: "2026-09-14T00:00:00Z", CredentialsVerifiedAt: "2026-09-14T00:01:00Z"}}}
}

// Mount maintenance spec criterion 24: one row per clause of ProvesRenewal.
func TestMountEvidenceCannotBeReusedForAnotherBootOrGeneration(t *testing.T) {
	valid := validEvidence()
	require.True(t, valid.ProvesRenewal("cluster", 2))
	require.False(t, valid.ProvesRenewal("replacement", 2))
	require.False(t, valid.ProvesRenewal("cluster", 3))
	for name, change := range map[string]func(*MountMaintenance){
		"protocol":                           func(m *MountMaintenance) { m.Protocol = 2 },
		"not verified":                       func(m *MountMaintenance) { m.Verified = false },
		"not complete":                       func(m *MountMaintenance) { m.Phase = "renewing" },
		"no operation":                       func(m *MountMaintenance) { m.OperationID = "" },
		"node without a name":                func(m *MountMaintenance) { m.Nodes[0].Name = "" },
		"node without a UID":                 func(m *MountMaintenance) { m.Nodes[0].UID = "" },
		"node without a boot ID":             func(m *MountMaintenance) { m.Nodes[0].BootID = "" },
		"unparsable release":                 func(m *MountMaintenance) { m.Nodes[0].UnmountedAt = "unknown" },
		"unparsable credential check":        func(m *MountMaintenance) { m.Nodes[0].CredentialsVerifiedAt = "unknown" },
		"credentials checked before release": func(m *MountMaintenance) { m.Nodes[0].CredentialsVerifiedAt = "2026-09-13T23:59:59Z" },
		"node not verified":                  func(m *MountMaintenance) { m.Nodes[0].Phase = "waiting_ready" },
		"duplicate node":                     func(m *MountMaintenance) { m.Nodes = append(m.Nodes, m.Nodes[0]) },
		"blockers":                           func(m *MountMaintenance) { m.Blockers = []string{"incomplete"} },
		"no nodes":                           func(m *MountMaintenance) { m.Nodes = nil },
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := json.Marshal(valid)
			require.NoError(t, err)
			var m MountMaintenance
			require.NoError(t, json.Unmarshal(raw, &m))
			change(&m)
			require.False(t, m.ProvesRenewal("cluster", 2))
		})
	}
	same := validEvidence()
	same.Nodes[0].CredentialsVerifiedAt = same.Nodes[0].UnmountedAt
	require.True(t, same.ProvesRenewal("cluster", 2), "credentials checked at the release instant are not earlier")
}

// Mount maintenance spec criterion 24 as a property: whenever ProvesRenewal
// accepts evidence, every clause the spec lists holds. The seeds break one
// clause each, so dropping any clause from ProvesRenewal fails a seed.
func FuzzProvesRenewal(f *testing.F) {
	seed := func(change func(*MountMaintenance)) []byte {
		m := validEvidence()
		change(&m)
		raw, _ := json.Marshal(m)
		return raw
	}
	f.Add(seed(func(*MountMaintenance) {}))
	f.Add(seed(func(m *MountMaintenance) { m.Protocol = 2 }))
	f.Add(seed(func(m *MountMaintenance) { m.Verified = false }))
	f.Add(seed(func(m *MountMaintenance) { m.Phase = "renewing" }))
	f.Add(seed(func(m *MountMaintenance) { m.ClusterUID = "replacement" }))
	f.Add(seed(func(m *MountMaintenance) { m.Generation = 3 }))
	f.Add(seed(func(m *MountMaintenance) { m.OperationID = "" }))
	f.Add(seed(func(m *MountMaintenance) { m.Blockers = []string{"blocked"} }))
	f.Add(seed(func(m *MountMaintenance) { m.Nodes = []MountNode{} }))
	f.Add(seed(func(m *MountMaintenance) { m.Nodes[0].Name = "" }))
	f.Add(seed(func(m *MountMaintenance) { m.Nodes[0].UID = "" }))
	f.Add(seed(func(m *MountMaintenance) { m.Nodes[0].BootID = "" }))
	f.Add(seed(func(m *MountMaintenance) { m.Nodes[0].Phase = "waiting_ready" }))
	f.Add(seed(func(m *MountMaintenance) { m.Nodes = append(m.Nodes, m.Nodes[0]) }))
	f.Add(seed(func(m *MountMaintenance) { m.Nodes[0].UnmountedAt = "" }))
	f.Add(seed(func(m *MountMaintenance) { m.Nodes[0].CredentialsVerifiedAt = "" }))
	f.Add(seed(func(m *MountMaintenance) { m.Nodes[0].CredentialsVerifiedAt = "2026-09-13T23:59:59Z" }))
	f.Add(seed(func(m *MountMaintenance) {
		m.Nodes = append(m.Nodes, MountNode{Name: "node-b", UID: "node-b-uid", BootID: "boot-b", Phase: "verified", UnmountedAt: "2026-09-14T00:02:00Z", CredentialsVerifiedAt: "2026-09-14T00:03:00Z"})
	}))
	f.Fuzz(func(t *testing.T, raw []byte) {
		var m MountMaintenance
		if json.Unmarshal(raw, &m) != nil || !m.ProvesRenewal("cluster", 2) {
			return
		}
		require.Equal(t, 1, m.Protocol)
		require.True(t, m.Verified)
		require.Equal(t, "complete", m.Phase)
		require.Equal(t, "cluster", m.ClusterUID)
		require.EqualValues(t, 2, m.Generation)
		require.NotEmpty(t, m.OperationID)
		require.Empty(t, m.Blockers)
		require.NotEmpty(t, m.Nodes)
		uids := map[string]bool{}
		for _, n := range m.Nodes {
			require.NotEmpty(t, n.Name)
			require.NotEmpty(t, n.UID)
			require.NotEmpty(t, n.BootID)
			require.Equal(t, "verified", n.Phase)
			require.False(t, uids[n.UID], "node UIDs are distinct")
			uids[n.UID] = true
			released, err := time.Parse(time.RFC3339, n.UnmountedAt)
			require.NoError(t, err)
			checked, err := time.Parse(time.RFC3339, n.CredentialsVerifiedAt)
			require.NoError(t, err)
			require.False(t, checked.Before(released), "credentials are verified no earlier than the release")
		}
	})
}
