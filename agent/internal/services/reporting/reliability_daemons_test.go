package reporting

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"

	"github.com/stretchr/testify/require"
)

func TestIncompleteDaemonObservationsAreNotPublished(t *testing.T) {
	for _, tc := range []struct{ resource, payload string }{
		{"mon_dump", `{"mons":[{"name":"a","rank":0}]}`},
		{"mon_dump", `{"mons":[{"name":"a"}],"quorum":[0]}`},
		{"mon_dump", `{"mons":[{"name":"a","rank":0}],"quorum":[3]}`},
		{"mgr_dump", `{"active_name":"a","standbys":[]}`},
		{"mgr_dump", `{"active_name":"a","available":null,"standbys":[]}`},
	} {
		t.Run(tc.resource+tc.payload, func(t *testing.T) {
			cs, err := testConverters().BuildChangeSetFromRadosChange(CephResourceChange{Resource: tc.resource, Namespace: "rook", Payload: []byte(tc.payload)})
			require.Error(t, err)
			require.Nil(t, cs)
		})
	}
}

// Criteria 6 and 46 of docs/specs/agent-kinds-and-outbox.md: a daemon dump
// travels as one change of its own kind, with no change per daemon, and the
// agent sends it exactly when agentwire.ValidateDaemonDump, the validator the
// API's dump processors read it with, accepts the document sent. Nothing of a
// refused dump is sent. The cases are the corpus the API's
// FuzzAgentNeverSendsADumpTheAPIRefuses seeds from, with the dumps the agent
// used to send and the API refused.
func TestInvalidDaemonDumpStillRefused(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "protocol", "agentwire", "testdata", "daemon_dumps.json"))
	require.NoError(t, err)
	var corpus []struct {
		Resource, Payload, Why string
		Accepted               bool
	}
	require.NoError(t, json.Unmarshal(raw, &corpus))
	require.NotEmpty(t, corpus)
	for _, tc := range corpus {
		spec, ok := agentwire.LookupRadosResource(tc.Resource)
		require.True(t, ok, tc.Resource)
		exact, err := resourcewire.EncodeExact([]byte(tc.Payload))
		require.NoError(t, err)
		dump, err := resourcewire.Decode(exact)
		require.NoError(t, err)
		require.Equal(t, tc.Accepted, agentwire.ValidateDaemonDump(spec.Kind, dump) == nil, "corpus: %s %s", tc.Resource, tc.Why)
		for _, changeType := range []string{core.ChangeTypeUpdated} {
			cs, err := testConverters().BuildChangeSetFromRadosChange(CephResourceChange{
				Resource: tc.Resource, Namespace: "rook-ceph", Payload: []byte(tc.Payload), Digest: "d", ChangeType: changeType,
			})
			if !tc.Accepted {
				require.Error(t, err, "%s %s", tc.Resource, tc.Why)
				require.Nil(t, cs, "nothing of a refused dump is sent: %s", tc.Why)
				continue
			}
			require.NoError(t, err, "%s %s", tc.Resource, tc.Why)
			changes := append(cs.GetAdded(), cs.GetUpdated()...)
			require.Len(t, changes, 1, "%s carries no change per daemon", tc.Resource)
			require.Equal(t, spec.Kind, changes[0].GetIdentifier().GetKind())
			require.Equal(t, int32(1), cs.GetMetadata().GetTotalChanges())
			require.Equal(t, string(exact), string(changes[0].GetRawJson()))
		}
	}
}
