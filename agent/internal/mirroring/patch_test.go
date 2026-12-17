package mirroring

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"github.com/stretchr/testify/require"
)

// allowedWrite is every path a pairing's pool patch may write: the peer Secret
// names and Cefiro's annotation for one source, and nothing else.
func allowedWrite(path, sourceFSID string) bool {
	annotation := annotationsPath + "/" + pointer(mirroring.PeerAnnotation(sourceFSID))
	switch {
	case path == "/spec/mirroring", path == "/spec/mirroring/peers", path == secretNamesPath, path == annotationsPath, path == annotation:
		return true
	case strings.HasPrefix(path, secretNamesPath+"/"):
		return true
	}
	return false
}

func checkPatch(t *testing.T, raw []byte, sourceFSID string) {
	t.Helper()
	var ops []patchOp
	require.NoError(t, json.Unmarshal(raw, &ops))
	require.GreaterOrEqual(t, len(ops), 2)
	require.Equal(t, patchOp{Op: "test", Path: "/metadata/uid", Value: ops[0].Value}, ops[0])
	require.Equal(t, "/metadata/resourceVersion", ops[1].Path)
	for _, op := range ops[2:] {
		require.Contains(t, []string{"add", "remove"}, op.Op)
		require.Truef(t, allowedWrite(op.Path, sourceFSID), "a pairing patch wrote %s", op.Path)
	}
}

func FuzzPairingPatchesChangeOnlyThePeerFields(f *testing.F) {
	f.Add(true, true, true, true, 2, "uid", "1")
	f.Add(false, false, false, false, 0, "u/~", "x")
	f.Add(true, false, false, true, 0, "", "")
	f.Fuzz(func(t *testing.T, hasMirroring, hasPeers, hasNames, hasAnnotations bool, nNames int, uid, rv string) {
		p := poolState{UID: uid, ResourceVersion: rv, HasMirroring: hasMirroring, HasPeers: hasPeers, HasSecretNames: hasNames, HasAnnotations: hasAnnotations}
		name := mirroring.SecretName(srcFSID, poolName)
		for i := 0; i < nNames%5; i++ {
			p.SecretNames = append(p.SecretNames, name, "rook-own")
		}
		if hasAnnotations {
			p.Annotations = map[string]string{mirroring.PeerAnnotation(srcFSID): "v", "a/b~c": "d"}
		}
		add, err := addPeerPatch(p, name, srcFSID, "secret-uid")
		require.NoError(t, err)
		checkPatch(t, add, srcFSID)
		// The two patches remove sends, the name first and the annotation last (criterion 30).
		for _, patch := range []func() ([]byte, error){
			func() ([]byte, error) { return removeSecretNamePatch(p, name) },
			func() ([]byte, error) { return removeAnnotationPatch(p, srcFSID) },
		} {
			remove, err := patch()
			require.NoError(t, err)
			if remove != nil {
				checkPatch(t, remove, srcFSID)
			}
		}
	})
}

func TestPointerEscapesSlashAndTilde(t *testing.T) {
	require.Equal(t, "mirroring.cefiro.io~1peer-x", pointer("mirroring.cefiro.io/peer-x"))
	require.Equal(t, "a~0b", pointer("a~b"))
}
