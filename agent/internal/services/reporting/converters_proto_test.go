package reporting

import (
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestConvertToProtoChangeSet_Metadata pins that the discovery-owned metadata
// fields map through, and that the wire-level transport fields the discovery
// model no longer carries (SequenceNum, TotalBatches, MessageId) come out at
// their proto zero defaults — the same values they held when discovery copied
// them as zero. A set without a scan time goes out without ScanTime (nil, not
// the year-1 zero instant): the agent's poison and the API's scan accounting
// read nil as unattributed, while a zero instant would be one attributable
// scan (scan-cycle criteria 7, 8, 15).
func TestConvertToProtoChangeSet_Metadata(t *testing.T) {
	c := testConverters()
	cs, err := c.ConvertToProtoChangeSet(&core.ChangeSet{
		Metadata: core.ChangeMetadata{
			ScanType:     "full",
			TotalChanges: 3,
			IsFinalBatch: true,
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	m := cs.Metadata
	if m == nil {
		t.Fatal("metadata is nil")
	}
	if m.ScanType != "full" || m.TotalChanges != 3 || !m.IsFinalBatch {
		t.Errorf("mapped metadata = %+v, want ScanType=full TotalChanges=3 IsFinalBatch=true", m)
	}
	if m.SequenceNum != 0 || m.TotalBatches != 0 || m.MessageId != "" {
		t.Errorf("transport fields should be zero defaults, got SequenceNum=%d TotalBatches=%d MessageId=%q",
			m.SequenceNum, m.TotalBatches, m.MessageId)
	}
	if m.ScanTime != nil {
		t.Errorf("a set without a scan time must carry no ScanTime, got %v", m.ScanTime.AsTime())
	}

	start := time.Date(2026, 10, 6, 9, 0, 0, 0, time.UTC)
	stamped, err := c.ConvertToProtoChangeSet(&core.ChangeSet{Metadata: core.ChangeMetadata{ScanTime: start, ScanType: "full", TotalChanges: 1}})
	require.NoError(t, err)
	require.NotNil(t, stamped.Metadata.ScanTime)
	assert.True(t, stamped.Metadata.ScanTime.AsTime().Equal(start))
}

// TestConvertToProtoChangeSet_TrailerIsBound pins that a full-scan trailer
// declaring TotalBatches goes out with SequenceNum == TotalBatches and its
// ScanTime intact: the API counts only the batches of the scan the trailer
// names, so an unbound trailer could be credited with another scan's batches.
func TestConvertToProtoChangeSet_TrailerIsBound(t *testing.T) {
	c := testConverters()
	start := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	cs, err := c.ConvertToProtoChangeSet(&core.ChangeSet{
		Metadata: core.ChangeMetadata{ScanTime: start, ScanType: "full", IsFinalBatch: true, TotalBatches: 4},
	})
	require.NoError(t, err)
	assert.Equal(t, int32(4), cs.Metadata.SequenceNum)
	assert.Equal(t, int32(4), cs.Metadata.TotalBatches)
	assert.True(t, cs.Metadata.ScanTime.AsTime().Equal(start))
}

func TestConvertToProtoChangeSet_SkipsUnconvertibleResource(t *testing.T) {
	c := testConverters()
	cs, err := c.ConvertToProtoChangeSet(&core.ChangeSet{
		Updated: []core.ResourceChange{
			{
				Identifier: core.ResourceIdentifier{Kind: "Pod", Name: "good", Namespace: "default"},
				Data:       map[string]interface{}{"metadata": map[string]interface{}{"name": "good"}},
				ChangeType: core.ChangeTypeUpdated,
			},
			{
				Identifier: core.ResourceIdentifier{Kind: "Pod", Name: "bad", Namespace: "default"},
				Data:       "not-a-map",
				ChangeType: core.ChangeTypeUpdated,
			},
		},
		Metadata: core.ChangeMetadata{ScanType: "event", TotalChanges: 2},
	})
	require.NoError(t, err)
	require.Len(t, cs.Updated, 1)
	assert.Equal(t, "good", cs.Updated[0].Identifier.Name)
}

// A FULL-scan batch that lost only some resources still converts, but the caller
// must be told: the API counts this batch toward TotalBatches, the trailer then
// matches, stale-cleanup runs, and the skipped resource — alive in the cluster —
// is deleted for having a pre-cycle last_reported_at.
func TestConvertToProtoChangeSet_PartialSkipInFullScanBreaksCycle(t *testing.T) {
	c := testConverters()
	cs, err := c.ConvertToProtoChangeSet(&core.ChangeSet{
		Updated: []core.ResourceChange{
			{
				Identifier: core.ResourceIdentifier{Kind: "Pod", Name: "good", Namespace: "default"},
				Data:       map[string]interface{}{"metadata": map[string]interface{}{"name": "good"}},
				ChangeType: core.ChangeTypeUpdated,
			},
			{
				Identifier: core.ResourceIdentifier{Kind: "Pod", Name: "bad", Namespace: "default"},
				Data:       "not-a-map",
				ChangeType: core.ChangeTypeUpdated,
			},
		},
		Metadata: core.ChangeMetadata{ScanType: "full", TotalChanges: 2},
	})
	require.ErrorIs(t, err, ErrPartialConversion)
	require.Len(t, cs.Updated, 1, "the convertible resource must still ship")
	assert.Equal(t, "good", cs.Updated[0].Identifier.Name)
}

// A batch left with ZERO resources after skipping must be reported as such: the
// API never counts an empty batch toward the cycle's TotalBatches, so shipping
// it blocks this cycle's stale cleanup (the next trailer starts a new cycle).
func TestConvertToProtoChangeSet_AllUnconvertibleIsRejected(t *testing.T) {
	c := testConverters()
	cs, err := c.ConvertToProtoChangeSet(&core.ChangeSet{
		Updated: []core.ResourceChange{{
			Identifier: core.ResourceIdentifier{Kind: "Pod", Name: "bad", Namespace: "default"},
			Data:       "not-a-map",
			ChangeType: core.ChangeTypeUpdated,
		}},
		Metadata: core.ChangeMetadata{ScanType: "full", TotalChanges: 1},
	})
	require.ErrorIs(t, err, ErrEmptyAfterConversion)
	require.NotNil(t, cs, "metadata must come back so the caller can poison the cycle")
	assert.Equal(t, "full", cs.Metadata.ScanType)
}

// ...but a genuinely empty set (the full-scan completion trailer) is not an
// error: it carries no resources by design.
func TestConvertToProtoChangeSet_EmptySetIsNotAnError(t *testing.T) {
	c := testConverters()
	_, err := c.ConvertToProtoChangeSet(&core.ChangeSet{
		Metadata: core.ChangeMetadata{ScanType: "full", IsFinalBatch: true},
	})
	require.NoError(t, err)
}

func TestConvertToProtoResourceChange_StructpbError(t *testing.T) {
	c := testConverters()
	_, err := c.ConvertToProtoResourceChange(core.ResourceChange{
		Identifier: core.ResourceIdentifier{Kind: "Pod", Name: "p1"},
		Data: map[string]interface{}{
			"bad": make(chan int),
		},
	})
	require.Error(t, err)
}

func TestConvertToProtoResourceChange_InvalidDataType(t *testing.T) {
	c := testConverters()
	_, err := c.ConvertToProtoResourceChange(core.ResourceChange{
		Identifier: core.ResourceIdentifier{Kind: "Pod"},
		Data:       "not-a-map",
	})
	require.Error(t, err)
}

func TestChangeMetadataConversionCarriesKindAvailability(t *testing.T) {
	c := testConverters()
	got, err := c.ConvertToProtoChangeSet(&core.ChangeSet{Metadata: core.ChangeMetadata{
		ScanType: "full", IsFinalBatch: true, TotalBatches: 1,
		KindAvailability: &core.KindAvailability{ConfirmedAbsent: []core.GroupKind{{Group: "objectbucket.io", Kind: "ObjectBucketClaim"}}},
	}})
	require.NoError(t, err)
	require.NotNil(t, got.GetMetadata().GetKindAvailability())
	require.Len(t, got.GetMetadata().GetKindAvailability().GetConfirmedAbsent(), 1)
	assert.Equal(t, "ObjectBucketClaim", got.GetMetadata().GetKindAvailability().GetConfirmedAbsent()[0].GetKind())
	assert.Equal(t, "objectbucket.io", got.GetMetadata().GetKindAvailability().GetConfirmedAbsent()[0].GetGroup())

	empty, err := c.ConvertToProtoChangeSet(&core.ChangeSet{Metadata: core.ChangeMetadata{KindAvailability: &core.KindAvailability{}}})
	require.NoError(t, err)
	assert.NotNil(t, empty.GetMetadata().GetKindAvailability(), "an empty report is still a report")

	none, err := c.ConvertToProtoChangeSet(&core.ChangeSet{})
	require.NoError(t, err)
	assert.Nil(t, none.GetMetadata().GetKindAvailability())
}
