package rgwadmin

import "strings"

// Code is a refusal code of the spec's Refusals table.
type Code string

// The refusal codes.
const (
	CodeDisabled               Code = "disabled"
	CodeInvalidArguments       Code = "invalid_arguments"
	CodeStoreNotFound          Code = "store_not_found"
	CodeStoreChanged           Code = "store_changed"
	CodeStoreUnsupported       Code = "store_unsupported"
	CodeNoTLS                  Code = "no_tls"
	CodeNoEndpoint             Code = "no_endpoint"
	CodeAdminUserMismatch      Code = "admin_user_mismatch"
	CodeCredentialsUnavailable Code = "credentials_unavailable"
	CodeTLSUnverified          Code = "tls_unverified"
	CodeUnreachable            Code = "unreachable"
	CodeManagedUser            Code = "managed_user"
	CodeManagedUnchecked       Code = "managed_unchecked"
	CodePrivilegedUser         Code = "privileged_user"
	CodeCappedUser             Code = "capped_user"
	CodeNoSuchUser             Code = "no_such_user"
	CodeNoSuchBucket           Code = "no_such_bucket"
	CodeNoSuchKey              Code = "no_such_key"
	CodeNoSuchSubuser          Code = "no_such_subuser"
	CodeUserExists             Code = "user_exists"
	CodeEmailExists            Code = "email_exists"
	CodeKeyExists              Code = "key_exists"
	CodeSubuserExists          Code = "subuser_exists"
	CodeUserOwnsBuckets        Code = "user_owns_buckets"
	CodeInvalidRequest         Code = "invalid_request"
	CodeAdminRefused           Code = "admin_refused"
	CodeTimeout                Code = "timeout"
	CodeGatewayError           Code = "gateway_error"
	CodeInvalidResponse        Code = "invalid_response"
	CodeKeyUnidentified        Code = "key_unidentified"

	// The bucket refusals (docs/specs/object-buckets.md, criterion 27).
	CodeManagedBucket   Code = "managed_bucket"
	CodeBucketNotEmpty  Code = "bucket_not_empty"
	CodeBucketTooLarge  Code = "bucket_too_large"
	CodeBucketLocked    Code = "bucket_locked"
	CodeAlreadyOwner    Code = "already_owner"
	CodeQuotaBelowUsage Code = "quota_below_usage"
)

// PurgeBound is the most objects a removal purges in one call (docs/specs/object-buckets.md, D4).
const PurgeBound = 1_000

// PurgeBoundBytes is the most bytes (size_actual of the guard read) a removal purges in one call: a bound on how
// much one Cefiro action destroys, not on time (docs/specs/object-buckets.md, D4).
const PurgeBoundBytes int64 = 10 << 30

// StatusPrefix starts CephAdminCommandResponse.status of an rgw_ failure.
const StatusPrefix = "rgw:"

type codeInfo struct {
	notStarted bool
	text       string // the read text when readText is empty
	readText   string // set when reads and mutations differ
}

var codes = map[Code]codeInfo{
	CodeDisabled:               {true, "Admin operations are turned off on this agent (objectStorage.adminOps.enabled); nothing was sent", ""},
	CodeInvalidArguments:       {true, "Invalid arguments for this operation; nothing was sent", ""},
	CodeStoreNotFound:          {true, "Object store not found in the cluster; nothing was sent", ""},
	CodeStoreChanged:           {true, "The object store was recreated since Cefiro read it; reload the page. Nothing was sent", ""},
	CodeStoreUnsupported:       {true, "Admin operations do not support this store; nothing was sent", ""},
	CodeNoTLS:                  {true, "The object store serves no HTTPS, which admin operations need: the gateway's answers carry user keys. Nothing was sent", ""},
	CodeNoEndpoint:             {true, "The object store has not reported its HTTPS endpoint yet; nothing was sent", ""},
	CodeAdminUserMismatch:      {true, "The admin operations user does not belong to this store; disable and enable admin operations. Nothing was sent", ""},
	CodeCredentialsUnavailable: {true, "The admin operations credentials are not available yet; Rook writes them once the user is ready. Nothing was sent", ""},
	CodeTLSUnverified:          {true, "Could not verify the gateway's certificate; add its CA to objectStorage.adminOps.caBundle. Nothing was sent", ""},
	CodeUnreachable:            {true, "Could not connect to the gateway; nothing was sent", ""},
	CodeManagedUser:            {true, "Rook or Cefiro manages this user; nothing was changed", ""},
	CodeManagedUnchecked:       {true, "Could not check whether Rook manages this user; nothing was changed", ""},
	CodePrivilegedUser:         {true, "The gateway marks this user as a system or admin user: Cefiro does not change it. Nothing was changed", ""},
	CodeCappedUser:             {true, "This user holds admin capabilities: Cefiro creates no credential for it. Nothing was changed", ""},
	CodeNoSuchUser:             {true, "User not found in the store", ""},
	CodeNoSuchBucket:           {true, "The bucket was not found in the store's gateway", ""},
	CodeNoSuchKey:              {true, "Access key not found for this user", ""},
	CodeNoSuchSubuser:          {true, "Subuser not found for this user", ""},
	CodeUserExists:             {true, "A user with this ID already exists in the store", ""},
	CodeEmailExists:            {true, "Another user of the store has this email", ""},
	CodeKeyExists:              {true, "This access key already exists", ""},
	CodeSubuserExists:          {true, "This subuser already exists", ""},
	CodeUserOwnsBuckets:        {true, "The gateway refuses to remove a user that owns buckets: remove its buckets or give them to another user first. Nothing was removed", ""},
	CodeInvalidRequest:         {true, "The gateway refused the request as invalid; nothing was changed", ""},
	CodeAdminRefused:           {true, "The gateway refused the admin operations user; check its capabilities (users read and write, metadata read, and zone read for the multisite read, buckets read for a bucket's usage, usage read for its traffic, buckets write and ratelimit read and write for bucket management). Nothing was changed", ""},
	CodeTimeout: {false, "Outcome unknown: the gateway did not answer in time. Check the user before retrying",
		"The gateway did not answer in time; retry"},
	CodeGatewayError: {false, "Outcome unknown: the gateway failed the request. Check the user before retrying",
		"The gateway failed the read; retry"},
	CodeInvalidResponse: {false, "The gateway's answer could not be read; the change may have been made. Check the user",
		"The gateway's answer could not be read; retry"},
	CodeKeyUnidentified: {false, "A key was created but could not be told apart from the user's other keys, so it is not shown: remove the keys you do not recognise and create another", ""},

	CodeManagedBucket:   {true, "Rook, a COSI driver or Cefiro manages this bucket; nothing was changed", ""},
	CodeBucketNotEmpty:  {true, "The bucket holds objects: remove them, or remove the bucket with its objects", ""},
	CodeBucketTooLarge:  {true, "The bucket holds more than 1,000 objects or 10 GiB, too much for Cefiro to purge: empty it with an S3 client or radosgw-admin first", ""},
	CodeBucketLocked:    {true, "The bucket has object lock: Cefiro does not purge it", ""},
	CodeAlreadyOwner:    {true, "This user already owns the bucket", ""},
	CodeQuotaBelowUsage: {true, "This quota is below what the bucket already holds: the gateway will refuse every write to it. Confirm to set it anyway", ""},
}

// bucketUnknown are the texts of an unknown outcome of the two bucket writes that may have changed the bucket
// before they failed (docs/specs/object-buckets.md, criteria 13 and 17).
var bucketUnknown = map[string]string{
	OpBucketRemove: "Outcome unknown: some of the bucket's objects may have been removed. Read the bucket again after a few minutes: Cefiro settles the removal from that read",
	OpBucketLink:   "Outcome unknown: read the bucket's owner before retrying",
}

// TextFor is Text for one operation: an unknown outcome of a bucket write names the bucket, not a user, and a
// managed check that could not be made names the bucket.
func TextFor(op string, code Code, mutation bool) string {
	if mutation && !NotStarted(code) && code != CodeKeyUnidentified {
		if text, ok := bucketUnknown[op]; ok {
			return text
		}
		if IsBucketWrite(op) {
			return strings.Replace(Text(code, mutation), "Check the user", "Read the bucket", 1)
		}
	}
	if code == CodeManagedUnchecked && IsBucketWrite(op) {
		return "Could not check whether Rook, a COSI driver or Cefiro manages this bucket or user; nothing was changed"
	}
	return Text(code, mutation)
}

// Status is the CephAdminCommandResponse.status of a code.
func Status(code Code) string { return StatusPrefix + string(code) }

// CodeOf reads a code back from a status; false for any other status or an
// unknown code.
func CodeOf(status string) (Code, bool) {
	rest, ok := strings.CutPrefix(status, StatusPrefix)
	if !ok {
		return "", false
	}
	c := Code(rest)
	_, known := codes[c]
	return c, known
}

// NotStarted reports the codes whose refusal came before any change.
func NotStarted(code Code) bool { return codes[code].notStarted }

// Text is the fixed message of a code: the agent's error and the API's message.
// The mutation flag picks the variant of the last three codes' texts.
func Text(code Code, mutation bool) string {
	info, ok := codes[code]
	if !ok {
		return codes[CodeGatewayError].text
	}
	if !mutation && info.readText != "" {
		return info.readText
	}
	return info.text
}
