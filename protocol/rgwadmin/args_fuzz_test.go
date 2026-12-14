package rgwadmin

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"
)

// oracle is written independently of Validate, from the spec's argument table.
type oracleOp struct {
	required []string
	optional []string
	anyOf    []string
}

var oracleSpec = map[string]oracleOp{
	"rgw_user_list":        {optional: []string{"prefix"}},
	"rgw_bucket_stats":     {required: []string{"bucket"}},
	"rgw_bucket_traffic":   {required: []string{"bucket"}},
	"rgw_user_info":        {required: []string{"uid"}},
	"rgw_user_quota_get":   {required: []string{"uid"}},
	"rgw_user_create":      {required: []string{"uid", "display_name"}, optional: []string{"email", "max_buckets", "generate_key"}},
	"rgw_user_modify":      {required: []string{"uid"}, anyOf: []string{"display_name", "email", "max_buckets", "op_mask", "suspended"}},
	"rgw_user_remove":      {required: []string{"uid"}},
	"rgw_key_create":       {required: []string{"uid"}},
	"rgw_key_remove":       {required: []string{"uid", "access_key"}},
	"rgw_subuser_create":   {required: []string{"uid", "subuser", "access"}},
	"rgw_subuser_modify":   {required: []string{"uid", "subuser", "access"}},
	"rgw_subuser_remove":   {required: []string{"uid", "subuser"}},
	"rgw_swift_key_create": {required: []string{"uid", "subuser"}},
	"rgw_user_quota_set":   {required: []string{"uid", "scope", "enabled", "max_size", "max_objects"}},
	// docs/specs/object-buckets.md, criterion 2.
	"rgw_multisite_get":        {},
	"rgw_bucket_list":          {optional: []string{"prefix"}},
	"rgw_bucket_ratelimit_get": {required: []string{"bucket"}},
	"rgw_bucket_quota_set":     {required: []string{"bucket", "enabled", "max_size", "max_objects"}, optional: []string{"confirm_below_usage"}},
	"rgw_bucket_ratelimit_set": {required: []string{"bucket", "enabled", "max_read_ops", "max_write_ops", "max_read_bytes", "max_write_bytes"}},
	"rgw_bucket_link":          {required: []string{"bucket", "uid"}},
	"rgw_bucket_remove":        {required: []string{"bucket", "purge_objects"}},
}

const goodUUID = "0b4e3a52-7c1d-4f0e-9a43-5d2f8a1b6c77"

func control(v string) bool {
	for _, r := range v {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}

func okValue(key, v string) bool {
	if len(v) > 256 {
		return false
	}
	switch key {
	case "store":
		return len(v) >= 1 && len(v) <= 63 && strings.Trim(v, "abcdefghijklmnopqrstuvwxyz0123456789-") == "" && v[0] != '-' && v[len(v)-1] != '-'
	case "store_uid":
		return v == goodUUID
	case "bucket":
		if len(v) < 3 || len(v) > 63 || strings.Trim(v, "abcdefghijklmnopqrstuvwxyz0123456789.-") != "" {
			return false
		}
		return strings.Contains("abcdefghijklmnopqrstuvwxyz0123456789", v[:1]) && strings.Contains("abcdefghijklmnopqrstuvwxyz0123456789", v[len(v)-1:])
	case "uid", "subuser", "prefix":
		if v == "" {
			return key == "prefix"
		}
		if len(v) > 64 || strings.Trim(v, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.") != "" {
			return false
		}
		return strings.Contains("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789", v[:1])
	case "display_name":
		return v != "" && !control(v) && len([]rune(v)) <= 128
	case "email":
		return v == "" || len(v) <= 254 && strings.Count(v, "@") == 1 && !control(v) && !strings.ContainsAny(v, " ")
	case "max_buckets":
		n, err := strconv.Atoi(v)
		return err == nil && strconv.Itoa(n) == v && n >= 1 && n <= 100000
	case "op_mask":
		return v == "*" || v == "read" || v == "write" || v == "delete" || v == "read, write" || v == "read, delete" || v == "write, read" || v == "write, delete" || v == "delete, read" || v == "delete, write" ||
			v == "read, write, delete" || v == "read, delete, write" || v == "write, read, delete" || v == "write, delete, read" || v == "delete, read, write" || v == "delete, write, read"
	case "suspended", "generate_key", "enabled", "purge_objects", "confirm_below_usage":
		return v == "true" || v == "false"
	case "max_read_ops", "max_write_ops":
		n, err := strconv.ParseInt(v, 10, 64)
		return err == nil && strconv.FormatInt(n, 10) == v && n >= 0 && n <= 1_000_000_000
	case "max_read_bytes", "max_write_bytes":
		n, err := strconv.ParseInt(v, 10, 64)
		return err == nil && strconv.FormatInt(n, 10) == v && n >= 0 && n <= 1<<62
	case "access":
		return v == "read" || v == "write" || v == "readwrite" || v == "full"
	case "access_key":
		return len(v) >= 16 && len(v) <= 128 && strings.Trim(v, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789") == ""
	case "scope":
		return v == "user" || v == "bucket"
	case "max_size", "max_objects":
		n, err := strconv.ParseInt(v, 10, 64)
		return err == nil && strconv.FormatInt(n, 10) == v && n >= -1 && n <= 1<<62
	}
	return false
}

func oracleAdmits(op string, args map[string]string) bool {
	spec, ok := oracleSpec[op]
	if !ok {
		return false
	}
	allowed := map[string]bool{"store": true, "store_uid": true}
	need := append([]string{"store", "store_uid"}, spec.required...)
	for _, k := range need {
		allowed[k] = true
		if _, has := args[k]; !has {
			return false
		}
	}
	for _, k := range spec.optional {
		allowed[k] = true
	}
	any := len(spec.anyOf) == 0
	for _, k := range spec.anyOf {
		allowed[k] = true
		if _, has := args[k]; has {
			any = true
		}
	}
	if !any {
		return false
	}
	for k, v := range args {
		if !allowed[k] {
			return false
		}
		// The bucket list's prefix starts a bucket name, not a uid.
		if op == "rgw_bucket_list" && k == "prefix" {
			if len(v) > 63 || strings.Trim(v, "abcdefghijklmnopqrstuvwxyz0123456789.-") != "" {
				return false
			}
			continue
		}
		if !okValue(k, v) {
			return false
		}
	}
	return true
}

// FuzzRGWArgumentsAdmitOnlyDeclaredKeys: criterion 3. The fuzzer picks an
// operation, one extra key and up to three values.
func FuzzRGWArgumentsAdmitOnlyDeclaredKeys(f *testing.F) {
	f.Add("rgw_user_create", "extra", "x", "alice", "Alice")
	f.Add("rgw_user_quota_set", "max_size", "-2", "alice", "user")
	f.Add("rgw_user_info", "uid", "a$b", "a:b", "")
	f.Add("rgw_user_info", "uid", strings.Repeat("a", 257), "alice", "")
	f.Add("rgw_user_modify", "max_buckets", "0", "alice", "x")
	f.Add("rgw_user_modify", "max_buckets", "-1", "alice", "x")
	f.Add("rgw_caps_add", "uid", "alice", "alice", "x")
	// A key another operation declares, with a value in its form: still not
	// this operation's.
	f.Add("rgw_key_create", "email", "alice@example.com", "alice", "")
	f.Add("rgw_user_info", "max_size", "-1", "alice", "")
	f.Add("rgw_bucket_stats", "bucket", "my-bucket", "alice", "")
	f.Add("rgw_bucket_stats", "bucket", "tenant/my-bucket", "alice", "")
	f.Add("rgw_bucket_stats", "uid", "alice", "alice", "")
	f.Add("rgw_bucket_traffic", "bucket", "my-bucket", "alice", "")
	f.Add("rgw_bucket_traffic", "uid", "alice", "alice", "")
	f.Add("rgw_user_quota_set", "max_objects", "-2", "alice", "user")
	f.Add("rgw_bucket_list", "prefix", "logs-", "alice", "")
	f.Add("rgw_bucket_list", "prefix", "Logs_", "alice", "")
	f.Add("rgw_bucket_ratelimit_set", "max_read_ops", "1000000001", "alice", "")
	f.Add("rgw_bucket_remove", "purge_objects", "yes", "alice", "")
	f.Add("rgw_bucket_link", "uid", "alice", "alice", "")
	f.Add("rgw_multisite_get", "bucket", "my-bucket", "alice", "")
	ops := append([]string{"rgw_caps_add", "nope"}, Operations...)
	keys := []string{"bucket", "uid", "prefix", "display_name", "email", "max_buckets", "op_mask", "suspended", "generate_key", "access_key", "subuser", "access", "scope", "enabled", "max_size", "max_objects", "extra", "purge_data",
		"purge_objects", "confirm_below_usage", "max_read_ops", "max_write_ops", "max_read_bytes", "max_write_bytes"}
	f.Fuzz(func(t *testing.T, opName, key, val, uid, other string) {
		op := ops[len(opName)%len(ops)]
		if opName != "" {
			for _, o := range ops {
				if o == opName {
					op = o
				}
			}
		}
		// Start from a valid map of the operation, then perturb it.
		args := map[string]string{"store": "my-store", "store_uid": goodUUID, "uid": uid, "subuser": uid, "display_name": other,
			"access": "full", "scope": "user", "enabled": "true", "max_size": "-1", "max_objects": "-1",
			"access_key": "CEFIROFAKEACCESSKEY0", "bucket": "my-bucket", "purge_objects": "false",
			"max_read_ops": "0", "max_write_ops": "0", "max_read_bytes": "0", "max_write_bytes": "0"}
		spec := oracleSpec[op]
		for k := range args {
			keep := k == "store" || k == "store_uid"
			for _, r := range spec.required {
				keep = keep || r == k
			}
			if !keep {
				delete(args, k)
			}
		}
		if len(spec.anyOf) > 0 {
			args["suspended"] = "true"
		}
		// A key of the list is set as it is, so a seed names the key it means;
		// any other key of even length picks one of the list.
		switch {
		case slices.Contains(keys, key):
			args[key] = val
		case key != "" && len(key)%2 == 0:
			args[keys[len(key)%len(keys)]] = val
		default:
			args[key] = val
		}
		if got, want := Validate(op, args) == nil, oracleAdmits(op, args); got != want {
			t.Fatalf("Validate(%s) admitted=%v, oracle=%v", op, got, want)
		}
	})
}

func TestValidateAdmitsEachOperationsMinimalArgs(t *testing.T) {
	base := map[string]string{"store": "my-store", "store_uid": goodUUID}
	with := func(kv ...string) map[string]string {
		m := map[string]string{}
		for k, v := range base {
			m[k] = v
		}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return m
	}
	valid := map[string]map[string]string{
		OpUserList:       with(),
		OpUserInfo:       with("uid", "alice"),
		OpUserQuotaGet:   with("uid", "alice"),
		OpMultisiteGet:   with(),
		OpBucketStats:    with("bucket", "my-bucket"),
		OpBucketTraffic:  with("bucket", "my-bucket"),
		OpUserCreate:     with("uid", "alice", "display_name", "Alice"),
		OpUserModify:     with("uid", "alice", "suspended", "true"),
		OpUserRemove:     with("uid", "alice"),
		OpKeyCreate:      with("uid", "alice"),
		OpKeyRemove:      with("uid", "alice", "access_key", "CEFIROFAKEALICEKEY01"),
		OpSubuserCreate:  with("uid", "alice", "subuser", "swift", "access", "readwrite"),
		OpSubuserModify:  with("uid", "alice", "subuser", "swift", "access", "full"),
		OpSubuserRemove:  with("uid", "alice", "subuser", "swift"),
		OpSwiftKeyCreate: with("uid", "alice", "subuser", "swift"),
		OpUserQuotaSet:   with("uid", "alice", "scope", "bucket", "enabled", "true", "max_size", "-1", "max_objects", "10"),

		OpBucketList:         with("prefix", "logs-"),
		OpBucketRateLimitGet: with("bucket", "my-bucket"),
		OpBucketQuotaSet:     with("bucket", "my-bucket", "enabled", "true", "max_size", "1024", "max_objects", "-1"),
		OpBucketRateLimitSet: with("bucket", "my-bucket", "enabled", "true", "max_read_ops", "0", "max_write_ops", "100", "max_read_bytes", "0", "max_write_bytes", "4611686018427387904"),
		OpBucketLink:         with("bucket", "my-bucket", "uid", "alice"),
		OpBucketRemove:       with("bucket", "my-bucket", "purge_objects", "false"),
	}
	for _, op := range Operations {
		args, ok := valid[op]
		if !ok {
			t.Fatalf("no valid args for %s", op)
		}
		if err := Validate(op, args); err != nil {
			t.Errorf("%s: %v", op, err)
		}
		args["extra"] = "x"
		if Validate(op, args) == nil {
			t.Errorf("%s admits an undeclared key", op)
		}
	}
	for _, op := range []string{"rgw_caps_add", "rgw_caps_remove", ""} {
		if Validate(op, with("uid", "alice")) == nil {
			t.Errorf("%q must be unknown", op)
		}
	}
	for _, bad := range []string{"0", "-1", "100001", "01", "+5"} {
		if Validate(OpUserModify, with("uid", "alice", "max_buckets", bad)) == nil {
			t.Errorf("max_buckets %q admitted", bad)
		}
	}
	if Validate(OpUserQuotaSet, with("uid", "alice", "scope", "user", "enabled", "true", "max_size", "-2", "max_objects", "1")) == nil {
		t.Error("max_size -2 admitted")
	}
}

// The oracle judges every operation the fuzzer picks: one it lacks would read
// as refused and report Validate's admission as a false failure.
func TestOracleCoversEveryOperation(t *testing.T) {
	for _, op := range Operations {
		if _, ok := oracleSpec[op]; !ok {
			t.Errorf("oracleSpec lacks %s", op)
		}
	}
}
