package agentwire

import (
	"bytes"
	"github.com/stretchr/testify/require"
	"strconv"
	"testing"
)

func TestCollectionEvidenceNeverExcludesAnObservedName(t *testing.T) {
	var filter []byte
	for i := range 1024 {
		filter = AddCollectionName(filter, "rook", strconv.Itoa(i))
	}
	for i := range 1024 {
		require.False(t, CollectionExcludesName(filter, "rook", strconv.Itoa(i)))
	}
	filter = AddCollectionName(filter, "", "unknown-namespace")
	require.False(t, CollectionExcludesName(filter, "ns", "unknown-namespace"))
	require.False(t, CollectionExcludesName(bytes.Repeat([]byte{255}, CollectionFilterBytes), "ns", "absent"))
	require.False(t, CollectionExcludesName([]byte{1}, "ns", "anything"))
	require.True(t, CollectionExcludesName([]byte{}, "ns", "absent"))
	require.True(t, CollectionExcludesName(AddCollectionName(nil, "ns-a", "exists"), "ns-b", "exists"))
}
