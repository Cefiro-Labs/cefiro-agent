package commandpolicy

import (
	"testing"
	"unicode/utf8"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
)

func digestCommand(id, yaml, noise string, number int64) *v1.Command {
	return &v1.Command{
		Id:                      id,
		Payload:                 &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: yaml}},
		Traceparent:             noise,
		ResultDeliveryId:        noise,
		ResultDeadlineUnixMilli: number,
		ResultRetryBudgetMillis: number,
		ManagementMode:          noise,
		PolicyRevision:          number,
		ResourceManagementModes: map[string]string{noise: noise},
		ManagementResourceType:  noise,
	}
}

// Criteria 6 and 34 of docs/specs/agent-mutation-lifecycle.md: one request
// identity for the mutation and capacity reservations. Delivery, trace and
// policy metadata never change it; the command ID and the payload always do.
func FuzzRequestDigestIgnoresDeliveryAndPolicyFields(f *testing.F) {
	f.Add("op", "kind: CephCluster", "a", "b", int64(1), int64(2), "op", "kind: CephCluster")
	f.Add("op", "kind: CephCluster", "", "trace", int64(0), int64(1<<40), "op", "kind: CephCluster")
	f.Add("op", "kind: CephCluster", "a", "a", int64(1), int64(1), "op2", "kind: CephCluster")
	f.Add("op", "kind: CephCluster", "a", "a", int64(1), int64(1), "op", "kind: CephBlockPool")
	f.Fuzz(func(t *testing.T, id, yaml, noiseA, noiseB string, numberA, numberB int64, id2, yaml2 string) {
		for _, s := range []string{id, yaml, noiseA, noiseB, id2, yaml2} {
			if !utf8.ValidString(s) {
				t.Skip("proto3 strings must be valid UTF-8; such commands are never reserved")
			}
		}
		a, err := RequestDigest(digestCommand(id, yaml, noiseA, numberA))
		require.NoError(t, err)
		b, err := RequestDigest(digestCommand(id, yaml, noiseB, numberB))
		require.NoError(t, err)
		require.Equal(t, a, b, "delivery, trace or policy metadata changed the request identity")

		c, err := RequestDigest(digestCommand(id2, yaml2, noiseA, numberA))
		require.NoError(t, err)
		require.Equal(t, id == id2 && yaml == yaml2, a == c, "the digest must change exactly when the ID or payload changes")
	})
}
