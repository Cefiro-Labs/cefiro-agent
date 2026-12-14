// Package rgwadmin is the shared contract of the RGW admin operations: the
// catalog's operation names, the argument forms both the API and the agent
// validate, the result shapes the agent returns and the refusal codes it
// answers (docs/specs/rgw-admin-operations.md). It lives under pkg/ so that the
// separate agent module can import it.
package rgwadmin

// The twenty-two operations of the catalog. None changes a user's capabilities or
// its system or admin flag (spec decision R8). The six rgw_bucket_ operations other
// than the stats and traffic reads are docs/specs/object-buckets.md's.
const (
	OpBucketLink         = "rgw_bucket_link"
	OpBucketList         = "rgw_bucket_list"
	OpBucketQuotaSet     = "rgw_bucket_quota_set"
	OpBucketRateLimitGet = "rgw_bucket_ratelimit_get"
	OpBucketRateLimitSet = "rgw_bucket_ratelimit_set"
	OpBucketRemove       = "rgw_bucket_remove"
	OpBucketStats        = "rgw_bucket_stats"
	OpBucketTraffic      = "rgw_bucket_traffic"
	OpKeyCreate          = "rgw_key_create"
	OpKeyRemove          = "rgw_key_remove"
	OpMultisiteGet       = "rgw_multisite_get"
	OpSubuserCreate      = "rgw_subuser_create"
	OpSubuserModify      = "rgw_subuser_modify"
	OpSubuserRemove      = "rgw_subuser_remove"
	OpSwiftKeyCreate     = "rgw_swift_key_create"
	OpUserCreate         = "rgw_user_create"
	OpUserInfo           = "rgw_user_info"
	OpUserList           = "rgw_user_list"
	OpUserModify         = "rgw_user_modify"
	OpUserQuotaGet       = "rgw_user_quota_get"
	OpUserQuotaSet       = "rgw_user_quota_set"
	OpUserRemove         = "rgw_user_remove"
)

// Operations is sorted; it equals the rgw_ subset of cephadmin.Operations.
var Operations = []string{
	OpBucketLink, OpBucketList, OpBucketQuotaSet, OpBucketRateLimitGet, OpBucketRateLimitSet, OpBucketRemove,
	OpBucketStats, OpBucketTraffic, OpKeyCreate, OpKeyRemove, OpMultisiteGet, OpSubuserCreate, OpSubuserModify, OpSubuserRemove,
	OpSwiftKeyCreate, OpUserCreate, OpUserInfo, OpUserList, OpUserModify,
	OpUserQuotaGet, OpUserQuotaSet, OpUserRemove,
}

// IsOperation reports whether op is one of the catalog's operations.
func IsOperation(op string) bool {
	for _, o := range Operations {
		if o == op {
			return true
		}
	}
	return false
}

// IsReadOnly reports the eight operations that only read.
func IsReadOnly(op string) bool {
	return op == OpUserList || op == OpUserInfo || op == OpUserQuotaGet || op == OpMultisiteGet || op == OpBucketStats ||
		op == OpBucketTraffic || op == OpBucketList || op == OpBucketRateLimitGet
}

// IsBucketWrite reports the four writes of docs/specs/object-buckets.md: each reads the bucket first (the guard
// read) and is judged by the bucket's class, not by a user.
func IsBucketWrite(op string) bool {
	return op == OpBucketQuotaSet || op == OpBucketRateLimitSet || op == OpBucketLink || op == OpBucketRemove
}

// IsNativeOnly reports the bucket writes refused on every managed bucket (docs/specs/object-buckets.md, D3); a rate
// limit is refused only on Rook's and Cefiro's own buckets.
func IsNativeOnly(op string) bool {
	return op == OpBucketQuotaSet || op == OpBucketLink || op == OpBucketRemove
}

// IsCredentialOp reports the operations a user holding a capability is refused
// (criterion 37): they create or widen a credential.
func IsCredentialOp(op string) bool {
	switch op {
	case OpKeyCreate, OpSwiftKeyCreate, OpSubuserCreate, OpSubuserModify:
		return true
	}
	return false
}

// IsShowOnce reports the operations whose result may carry a secret.
func IsShowOnce(op string) bool {
	return op == OpUserCreate || op == OpKeyCreate || op == OpSwiftKeyCreate
}

// IsRemoval reports the removals.
func IsRemoval(op string) bool {
	return op == OpUserRemove || op == OpKeyRemove || op == OpSubuserRemove || op == OpBucketRemove
}

// NeedsConfirm reports the operations that need the typed confirmation: the removals and a bucket's change of owner
// (docs/specs/object-buckets.md, criteria 10 and 15).
func NeedsConfirm(op string) bool { return IsRemoval(op) || op == OpBucketLink }
