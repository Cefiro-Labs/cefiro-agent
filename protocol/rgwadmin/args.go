package rgwadmin

import (
	"errors"
	"strconv"
	"strings"
)

// Argument keys.
const (
	ArgStore       = "store"
	ArgStoreUID    = "store_uid"
	ArgUID         = "uid"
	ArgPrefix      = "prefix"
	ArgDisplayName = "display_name"
	ArgEmail       = "email"
	ArgMaxBuckets  = "max_buckets"
	ArgOpMask      = "op_mask"
	ArgSuspended   = "suspended"
	ArgGenerateKey = "generate_key"
	ArgAccessKey   = "access_key"
	ArgSubuser     = "subuser"
	ArgAccess      = "access"
	ArgScope       = "scope"
	ArgEnabled     = "enabled"
	ArgMaxSize     = "max_size"
	ArgMaxObjects  = "max_objects"
	ArgBucket      = "bucket"

	// The bucket arguments (docs/specs/object-buckets.md, criterion 2).
	ArgPurgeObjects      = "purge_objects"
	ArgConfirmBelowUsage = "confirm_below_usage"
	ArgMaxReadOps        = "max_read_ops"
	ArgMaxWriteOps       = "max_write_ops"
	ArgMaxReadBytes      = "max_read_bytes"
	ArgMaxWriteBytes     = "max_write_bytes"
)

// Bounds of the bucket arguments (docs/specs/object-buckets.md, criterion 2).
const (
	MaxRateLimitOps   = 1_000_000_000
	MaxRateLimitBytes = int64(1) << 62
)

// MaxValueBytes bounds every argument value.
const MaxValueBytes = 256

// ErrInvalidArguments is the one error Validate returns; its text names no value.
var ErrInvalidArguments = errors.New("invalid arguments")

type argSpec struct {
	required []string
	optional []string
	anyOf    []string // at least one of these (rgw_user_modify)
}

var specs = map[string]argSpec{
	OpUserList:       {optional: []string{ArgPrefix}},
	OpMultisiteGet:   {},
	OpBucketStats:    {required: []string{ArgBucket}},
	OpBucketTraffic:  {required: []string{ArgBucket}},
	OpUserInfo:       {required: []string{ArgUID}},
	OpUserQuotaGet:   {required: []string{ArgUID}},
	OpUserCreate:     {required: []string{ArgUID, ArgDisplayName}, optional: []string{ArgEmail, ArgMaxBuckets, ArgGenerateKey}},
	OpUserModify:     {required: []string{ArgUID}, anyOf: []string{ArgDisplayName, ArgEmail, ArgMaxBuckets, ArgOpMask, ArgSuspended}},
	OpUserRemove:     {required: []string{ArgUID}},
	OpKeyCreate:      {required: []string{ArgUID}},
	OpKeyRemove:      {required: []string{ArgUID, ArgAccessKey}},
	OpSubuserCreate:  {required: []string{ArgUID, ArgSubuser, ArgAccess}},
	OpSubuserModify:  {required: []string{ArgUID, ArgSubuser, ArgAccess}},
	OpSubuserRemove:  {required: []string{ArgUID, ArgSubuser}},
	OpSwiftKeyCreate: {required: []string{ArgUID, ArgSubuser}},
	OpUserQuotaSet:   {required: []string{ArgUID, ArgScope, ArgEnabled, ArgMaxSize, ArgMaxObjects}},

	OpBucketList:         {optional: []string{ArgPrefix}},
	OpBucketRateLimitGet: {required: []string{ArgBucket}},
	OpBucketQuotaSet:     {required: []string{ArgBucket, ArgEnabled, ArgMaxSize, ArgMaxObjects}, optional: []string{ArgConfirmBelowUsage}},
	OpBucketRateLimitSet: {required: []string{ArgBucket, ArgEnabled, ArgMaxReadOps, ArgMaxWriteOps, ArgMaxReadBytes, ArgMaxWriteBytes}},
	OpBucketLink:         {required: []string{ArgBucket, ArgUID}},
	OpBucketRemove:       {required: []string{ArgBucket, ArgPurgeObjects}},
}

// Validate reports nil only when args holds exactly the declared keys of op, in
// their forms (spec argument table); store and store_uid on every operation.
func Validate(op string, args map[string]string) error {
	spec, ok := specs[op]
	if !ok {
		return ErrInvalidArguments
	}
	allowed := map[string]bool{ArgStore: true, ArgStoreUID: true}
	required := append([]string{ArgStore, ArgStoreUID}, spec.required...)
	for _, k := range required {
		allowed[k] = true
		if _, has := args[k]; !has {
			return ErrInvalidArguments
		}
	}
	for _, k := range spec.optional {
		allowed[k] = true
	}
	hasAny := len(spec.anyOf) == 0
	for _, k := range spec.anyOf {
		allowed[k] = true
		if _, has := args[k]; has {
			hasAny = true
		}
	}
	if !hasAny {
		return ErrInvalidArguments
	}
	for k, v := range args {
		if !allowed[k] || !validArg(op, k, v) {
			return ErrInvalidArguments
		}
	}
	return nil
}

// validArg is validValue except for the bucket list's prefix, which is the start of a bucket name, not of a uid.
func validArg(op, key, v string) bool {
	if op == OpBucketList && key == ArgPrefix {
		return ValidBucketPrefix(v)
	}
	return validValue(key, v)
}

// ValidBucketPrefix reports the bucket list's prefix: empty, or at most 63 bytes of the bucket form's characters
// (lowercase ASCII letters, digits, '.' and '-').
func ValidBucketPrefix(p string) bool {
	if len(p) > 63 {
		return false
	}
	for i := 0; i < len(p); i++ {
		c := p[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '.' && c != '-' {
			return false
		}
	}
	return true
}

func validValue(key, v string) bool {
	if len(v) > MaxValueBytes {
		return false
	}
	switch key {
	case ArgStore:
		return validLabel(v)
	case ArgStoreUID:
		return validUUID(v)
	case ArgUID, ArgSubuser:
		return ValidUID(v)
	case ArgBucket:
		return ValidBucket(v)
	case ArgPrefix:
		return v == "" || ValidUID(v)
	case ArgDisplayName:
		return validDisplayName(v)
	case ArgEmail:
		return validEmail(v)
	case ArgMaxBuckets:
		return intInRange(v, 1, 100000)
	case ArgOpMask:
		return validOpMask(v)
	case ArgSuspended, ArgGenerateKey, ArgEnabled, ArgPurgeObjects, ArgConfirmBelowUsage:
		return v == "true" || v == "false"
	case ArgMaxReadOps, ArgMaxWriteOps:
		return intInRange(v, 0, MaxRateLimitOps)
	case ArgMaxReadBytes, ArgMaxWriteBytes:
		return intInRange(v, 0, MaxRateLimitBytes)
	case ArgAccess:
		return v == "read" || v == "write" || v == "readwrite" || v == "full"
	case ArgAccessKey:
		return validAccessKey(v)
	case ArgScope:
		return v == "user" || v == "bucket"
	case ArgMaxSize, ArgMaxObjects:
		return intInRange(v, -1, 1<<62)
	}
	return false
}

// ValidUID reports the uid form: 1 to 64 ASCII letters, digits, '-', '_' and
// '.', starting with a letter or a digit (no tenant '$', no ':').
func ValidUID(uid string) bool {
	if uid == "" || len(uid) > 64 || !isAlnum(uid[0]) {
		return false
	}
	for i := 0; i < len(uid); i++ {
		c := uid[i]
		if !isAlnum(c) && c != '-' && c != '_' && c != '.' {
			return false
		}
	}
	return true
}

// ValidBucket reports the bucket form: an S3 bucket name of 3 to 63 bytes of lowercase ASCII letters, digits, '.'
// and '-', starting and ending with a letter or a digit (no tenant '/', no '$', no ':').
func ValidBucket(b string) bool {
	if len(b) < 3 || len(b) > 63 {
		return false
	}
	for i := 0; i < len(b); i++ {
		c := b[i]
		lower := c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
		if !lower && ((c != '.' && c != '-') || i == 0 || i == len(b)-1) {
			return false
		}
	}
	return true
}

func isAlnum(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

func validLabel(v string) bool {
	if v == "" || len(v) > 63 || v[0] == '-' || v[len(v)-1] == '-' {
		return false
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}

func validUUID(v string) bool {
	if len(v) != 36 {
		return false
	}
	for i := 0; i < 36; i++ {
		c := v[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
				return false
			}
		}
	}
	return true
}

func hasControl(v string) bool {
	for _, r := range v {
		if r < 0x20 || r == 0x7f || r >= 0x80 && r < 0xa0 {
			return true
		}
	}
	return false
}

func validDisplayName(v string) bool {
	n := len([]rune(v))
	return n >= 1 && n <= 128 && !hasControl(v)
}

func validEmail(v string) bool {
	if v == "" {
		return true // an empty email is not sent
	}
	return len(v) <= 254 && strings.Count(v, "@") == 1 && !hasControl(v) && !strings.ContainsAny(v, " \t")
}

func validOpMask(v string) bool {
	if v == "*" {
		return true
	}
	seen := map[string]bool{}
	for _, p := range strings.Split(v, ", ") {
		if (p != "read" && p != "write" && p != "delete") || seen[p] {
			return false
		}
		seen[p] = true
	}
	return true
}

func validAccessKey(v string) bool {
	if len(v) < 16 || len(v) > 128 {
		return false
	}
	for i := 0; i < len(v); i++ {
		if !isAlnum(v[i]) {
			return false
		}
	}
	return true
}

func intInRange(v string, lo, hi int64) bool {
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < lo || n > hi {
		return false
	}
	return strconv.FormatInt(n, 10) == v
}

// ConfirmPhrase is what a removal or a change of owner must be confirmed with: the uid, the access key,
// "<uid>:<subuser>", or the bucket's name; "" for every other operation.
func ConfirmPhrase(op string, args map[string]string) string {
	switch op {
	case OpBucketRemove, OpBucketLink:
		return args[ArgBucket]
	case OpUserRemove:
		return args[ArgUID]
	case OpKeyRemove:
		return args[ArgAccessKey]
	case OpSubuserRemove:
		return args[ArgUID] + ":" + args[ArgSubuser]
	}
	return ""
}
