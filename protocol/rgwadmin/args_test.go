package rgwadmin_test

import (
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"

	"github.com/stretchr/testify/assert"
)

// TestBucketArgumentForm: the bucket argument is a strict S3 bucket name (criterion 40).
func TestBucketArgumentForm(t *testing.T) {
	const uid = "0b4e3a52-7c1d-4f0e-9a43-5d2f8a1b6c77"
	check := func(bucket string) error {
		return rgwadmin.Validate(rgwadmin.OpBucketStats, map[string]string{
			rgwadmin.ArgStore: "my-store", rgwadmin.ArgStoreUID: uid, rgwadmin.ArgBucket: bucket})
	}
	for _, ok := range []string{"abc", "my-bucket", "my.bucket-1", "a1b", "0bucket0", strings.Repeat("a", 63)} {
		assert.NoError(t, check(ok), ok)
	}
	for _, bad := range []string{"", "ab", strings.Repeat("a", 64), "My-Bucket", "my_bucket", "-bucket", "bucket-", ".bucket", "bucket.",
		"tenant/bucket", "tenant$bucket", "a:b", "my bucket", "bucket\n", "b\u00fccher", "bu/../ket"} {
		assert.ErrorIs(t, check(bad), rgwadmin.ErrInvalidArguments, "%q", bad)
	}
	// The argument is required, and no other operation declares it.
	assert.Error(t, rgwadmin.Validate(rgwadmin.OpBucketStats, map[string]string{rgwadmin.ArgStore: "my-store", rgwadmin.ArgStoreUID: uid}))
	assert.Error(t, rgwadmin.Validate(rgwadmin.OpBucketTraffic, map[string]string{rgwadmin.ArgStore: "my-store", rgwadmin.ArgStoreUID: uid}))
	assert.NoError(t, rgwadmin.Validate(rgwadmin.OpBucketTraffic, map[string]string{rgwadmin.ArgStore: "my-store", rgwadmin.ArgStoreUID: uid,
		rgwadmin.ArgBucket: "my-bucket"}))
	assert.Error(t, rgwadmin.Validate(rgwadmin.OpUserInfo, map[string]string{rgwadmin.ArgStore: "my-store", rgwadmin.ArgStoreUID: uid,
		rgwadmin.ArgUID: "alice", rgwadmin.ArgBucket: "my-bucket"}))
}
