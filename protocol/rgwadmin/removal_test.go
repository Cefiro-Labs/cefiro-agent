package rgwadmin_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

func TestRemovalVerdict(t *testing.T) {
	before := &rgwadmin.BucketStats{Objects: 100, SizeActualBytes: 1000}
	same := func(answered bool, objects, size int64) *rgwadmin.RemovalRead {
		return &rgwadmin.RemovalRead{Answered: answered, Present: true, SameInstance: true, Objects: objects, SizeActualBytes: size}
	}
	tests := []struct {
		name   string
		before *rgwadmin.BucketStats
		after  *rgwadmin.RemovalRead
		want   string
	}{
		{"no settle read", before, nil, rgwadmin.RemovalUnknown},
		{"bucket gone", before, &rgwadmin.RemovalRead{Answered: false}, rgwadmin.RemovalRemoved},
		{"bucket gone after an error", before, &rgwadmin.RemovalRead{Answered: true}, rgwadmin.RemovalRemoved},
		{"another instance under the name", before, &rgwadmin.RemovalRead{Present: true, SameInstance: false, Objects: 100, SizeActualBytes: 1000}, rgwadmin.RemovalRemoved},
		{"unanswered with fewer objects", before, same(false, 40, 1000), rgwadmin.RemovalPurging},
		{"unanswered with fewer bytes", before, same(false, 100, 10), rgwadmin.RemovalPurging},
		{"unanswered with as many", before, same(false, 100, 1000), rgwadmin.RemovalUnknown},
		{"answered with fewer", before, same(true, 40, 1000), rgwadmin.RemovalStopped},
		{"answered with as many", before, same(true, 100, 1000), rgwadmin.RemovalKept},
		{"unanswered with no guard figures", nil, same(false, 1, 1), rgwadmin.RemovalUnknown},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, rgwadmin.RemovalVerdict(tc.before, tc.after))
		})
	}
}

func FuzzRemovalVerdictNeverSaysRemovedWhileTheSameBucketRemains(f *testing.F) {
	f.Add(true, true, int64(1), int64(1), int64(2), int64(2))
	f.Fuzz(func(t *testing.T, answered, same bool, bo, bs, ao, as int64) {
		after := &rgwadmin.RemovalRead{Answered: answered, Present: true, SameInstance: same, Objects: ao, SizeActualBytes: as}
		got := rgwadmin.RemovalVerdict(&rgwadmin.BucketStats{Objects: bo, SizeActualBytes: bs}, after)
		if same {
			assert.NotEqual(t, rgwadmin.RemovalRemoved, got)
		}
	})
}
