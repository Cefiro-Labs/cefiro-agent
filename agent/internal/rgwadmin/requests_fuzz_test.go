package rgwadmin

import (
	"net/http"
	"net/url"
	"sort"
	"strings"
	"testing"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// declared is the set of query parameters each request of the Catalog may
// carry (the Admin Ops call column), written from the spec and independent of
// the executor.
func declared(r recorded) map[string]bool {
	set := func(keys ...string) map[string]bool {
		m := map[string]bool{"format": true}
		for _, k := range keys {
			m[k] = true
		}
		return m
	}
	q := r.Query
	switch {
	case r.Path == "/admin/realm":
		return set("list", "name")
	case r.Path == "/admin/realm/period":
		return set("realm_id")
	case r.Path == "/admin/metadata/user":
		return set()
	case r.Path == "/admin/metadata/bucket":
		return set("max-entries", "marker")
	case r.Path == "/admin/ratelimit":
		if r.Method == http.MethodPost {
			return set("ratelimit-scope", "bucket", "max-read-ops", "max-write-ops", "max-read-bytes", "max-write-bytes", "enabled")
		}
		return set("ratelimit-scope", "bucket")
	case r.Path == "/admin/bucket":
		switch {
		case r.Method == http.MethodPut && q.Has("quota"):
			return set("quota", "uid", "bucket", "enabled", "max-size", "max-objects")
		case r.Method == http.MethodPut:
			return set("bucket", "bucket-id", "uid")
		case r.Method == http.MethodDelete:
			return set("bucket", "purge-objects")
		}
		return set("bucket")
	case r.Path == "/admin/usage":
		return set("uid", "start", "end", "show-entries", "show-summary")
	case q.Has("quota"):
		if r.Method == http.MethodPut {
			return set("quota", "uid", "quota-type", "enabled", "max-size", "max-objects")
		}
		return set("quota", "uid", "quota-type")
	case q.Has("key"):
		switch r.Method {
		case http.MethodPut:
			return set("key", "uid", "key-type", "generate-key", "subuser")
		case http.MethodDelete:
			return set("key", "uid", "access-key", "key-type")
		}
	case r.Method == http.MethodGet:
		return set("uid")
	case q.Has("subuser"):
		if r.Method == http.MethodDelete {
			return set("uid", "subuser", "purge-keys")
		}
		return set("uid", "subuser", "access")
	case r.Method == http.MethodPut:
		return set("uid", "display-name", "email", "max-buckets", "generate-key")
	case r.Method == http.MethodPost:
		return set("uid", "display-name", "email", "max-buckets", "op-mask", "suspended")
	case r.Method == http.MethodDelete:
		return set("uid")
	}
	return set()
}

// bucketOps are the operations that read or write /admin/bucket.
var bucketOps = map[string]bool{api.OpBucketStats: true, api.OpBucketTraffic: true, api.OpBucketList: true, api.OpBucketQuotaSet: true,
	api.OpBucketRateLimitSet: true, api.OpBucketLink: true, api.OpBucketRemove: true}

// writesBucket: the one write of /admin/bucket each operation may send.
func writesBucket(op string, r recorded) bool {
	switch op {
	case api.OpBucketQuotaSet:
		return r.Method == http.MethodPut && r.Query.Has("quota")
	case api.OpBucketLink:
		return r.Method == http.MethodPut && !r.Query.Has("quota")
	case api.OpBucketRemove:
		return r.Method == http.MethodDelete
	}
	return false
}

var never = []string{"bypass-gc", "new-bucket-name", "tenant", "global", "max-list-ops", "max-delete-ops", "stats", "fix", "check-objects", "index", "purge-data", "secret-key", "secret", "generate-secret", "user-caps", "system", "admin", "gen-access-key", "access-key-id"}

func checkRequests(t testing.TB, op string, reqs []recorded) {
	for _, r := range reqs {
		onRealm := strings.HasPrefix(r.Path, "/admin/realm")
		if onRealm != (op == api.OpMultisiteGet) {
			t.Fatalf("%s: %s %s: only rgw_multisite_get reads the realm paths, and it reads nothing else", op, r.Method, r.Path)
		}
		if r.Path == "/admin/bucket" && !bucketOps[op] {
			t.Fatalf("%s: %s %s: only the bucket operations touch /admin/bucket", op, r.Method, r.Path)
		}
		if r.Path == "/admin/bucket" && r.Method != http.MethodGet && !writesBucket(op, r) {
			t.Fatalf("%s: %s %s: a write of /admin/bucket outside its operation", op, r.Method, r.Path)
		}
		if r.Path == "/admin/metadata/bucket" && (op != api.OpBucketList || r.Method != http.MethodGet) {
			t.Fatalf("%s: %s %s: only rgw_bucket_list reads the metadata list of buckets", op, r.Method, r.Path)
		}
		if op == api.OpBucketList && r.Path != "/admin/metadata/bucket" && (r.Path != "/admin/bucket" || r.Method != http.MethodGet) {
			t.Fatalf("%s: %s %s: rgw_bucket_list lists the names and reads buckets, nothing else", op, r.Method, r.Path)
		}
		if r.Path == "/admin/ratelimit" {
			if op != api.OpBucketRateLimitGet && op != api.OpBucketRateLimitSet {
				t.Fatalf("%s: %s %s: only the bucket rate limit operations reach /admin/ratelimit", op, r.Method, r.Path)
			}
			if r.Method == http.MethodPost && op != api.OpBucketRateLimitSet {
				t.Fatalf("%s: a rate limit POST outside rgw_bucket_ratelimit_set", op)
			}
			if r.Query.Get("ratelimit-scope") != "bucket" || !r.Query.Has("bucket") {
				t.Fatalf("%s: a rate limit request outside the bucket scope: %v", op, r.Query)
			}
		}
		if op == api.OpBucketRateLimitGet && (r.Path != "/admin/ratelimit" || r.Method != http.MethodGet) {
			t.Fatalf("%s: %s %s: rgw_bucket_ratelimit_get sends one GET of /admin/ratelimit", op, r.Method, r.Path)
		}
		if r.Method == http.MethodDelete && r.Path == "/admin/bucket" && (r.Query.Has("bypass-gc") || r.Query.Has("tenant")) {
			t.Fatalf("%s: a removal with bypass-gc or tenant", op)
		}
		if op == api.OpBucketStats && r.Path != "/admin/bucket" {
			t.Fatalf("%s: %s %s: rgw_bucket_stats reads /admin/bucket and nothing else", op, r.Method, r.Path)
		}
		if op == api.OpBucketTraffic && r.Path != "/admin/bucket" && r.Path != "/admin/usage" {
			t.Fatalf("%s: %s %s: rgw_bucket_traffic reads /admin/bucket and /admin/usage and nothing else", op, r.Method, r.Path)
		}
		if r.Path == "/admin/usage" && op != api.OpBucketTraffic {
			t.Fatalf("%s: %s %s: only rgw_bucket_traffic reads /admin/usage", op, r.Method, r.Path)
		}
		if r.Path == "/admin/usage" && (r.Method != http.MethodGet || r.Query.Has("remove-all")) {
			t.Fatalf("%s: %s %s: the usage log is only read, never trimmed", op, r.Method, r.Path)
		}
		if strings.HasPrefix(r.Path, "/admin/config") {
			t.Fatalf("%s: /admin/config answers the zone's system key", op)
		}
		allowed := declared(r)
		for k, vs := range r.Query {
			if !allowed[k] {
				t.Fatalf("%s: %s %s carries undeclared parameter %q", op, r.Method, r.Path, k)
			}
			for _, bad := range never {
				if k == bad {
					t.Fatalf("%s: forbidden parameter %q", op, k)
				}
			}
			if k == "generate-key" && op != api.OpUserCreate && (len(vs) != 1 || vs[0] != "true") {
				t.Fatalf("%s: generate-key=%v", op, vs)
			}
			if k == "access-key" && op != api.OpKeyRemove {
				t.Fatalf("%s: access-key outside rgw_key_remove", op)
			}
		}
		if r.Method == http.MethodDelete && r.Query.Has("subuser") && r.Query.Get("purge-keys") != "true" {
			t.Fatalf("%s: a subuser removal without purge-keys=true", op)
		}
		if r.Method == http.MethodPost && r.Path == "/admin/user" && !r.Query.Has("subuser") {
			for _, k := range []string{"access-key", "secret-key", "key-type", "generate-key", "user-caps"} {
				if r.Query.Has(k) {
					t.Fatalf("%s: modify built from a read user: %s", op, k)
				}
			}
		}
	}
}

// FuzzRGWRequestsCarryOnlyTheirDeclaredParameters: criterion 23. Any valid
// argument map of any operation, over a gateway double that records every
// request, produces requests with declared parameters only.
func FuzzRGWRequestsCarryOnlyTheirDeclaredParameters(f *testing.F) {
	f.Add(0, "alice", "Alice D", "a@b.c", "7", "full", "user", "true", "5")
	f.Add(6, "new.user", "N", "", "1", "read", "bucket", "false", "-1")
	f.Add(12, "bob", "B", "b@x", "100000", "readwrite", "user", "true", "4611686018427387904")
	// Plain `go test` runs only the seeds, so every operation is one: the proof
	// of criterion 23 must not depend on a -fuzz run.
	for i := range api.Operations {
		f.Add(i, "alice", "Alice D", "a@b.c", "7", "full", "user", "true", "5")
	}
	e := newEnvForFuzz(f)
	ops := api.Operations
	f.Fuzz(func(t *testing.T, opIdx int, uid, display, email, num, access, scope, flag, size string) {
		op := ops[((opIdx%len(ops))+len(ops))%len(ops)]
		args := argsFor(op, uid)
		perturb := map[string]string{api.ArgDisplayName: display, api.ArgEmail: email, api.ArgMaxBuckets: num, api.ArgAccess: access,
			api.ArgScope: scope, api.ArgPurgeObjects: flag, api.ArgConfirmBelowUsage: flag, api.ArgMaxReadOps: num, api.ArgMaxWriteOps: num, api.ArgMaxReadBytes: size, api.ArgMaxWriteBytes: size, api.ArgEnabled: flag, api.ArgSuspended: flag, api.ArgGenerateKey: flag, api.ArgMaxSize: size, api.ArgMaxObjects: num}
		for k, v := range perturb {
			if _, has := args[k]; has {
				args[k] = v
			}
		}
		if op == api.OpUserModify {
			args[api.ArgMaxBuckets] = num
			args[api.ArgEmail] = email
		}
		if op == api.OpUserCreate {
			args[api.ArgEmail] = email
			args[api.ArgMaxBuckets] = num
			args[api.ArgGenerateKey] = flag
		}
		e.reset()
		_, _, _ = e.exec.Execute(t.Context(), testStoreNS, op, args)
		reqs := e.rgw.seen()
		if api.Validate(op, args) != nil && len(reqs) != 0 {
			t.Fatalf("%s: invalid arguments reached the gateway", op)
		}
		checkRequests(t, op, reqs)
	})
}

// newEnvForFuzz builds the double once for a whole fuzz run.
func newEnvForFuzz(f *testing.F) *fuzzEnv {
	e := newEnv(f)
	return &fuzzEnv{env: e}
}

type fuzzEnv struct{ *env }

// reset puts the model back: the users the operations touch, no requests.
func (f *fuzzEnv) reset() {
	f.rgw.mu.Lock()
	defer f.rgw.mu.Unlock()
	f.rgw.requests = nil
	f.rgw.users = map[string]*fakeUser{}
	f.rgw.add(&fakeUser{ID: "alice", Display: "Alice", Keys: [][2]string{{"ALICEACCESSKEY0000001", canaryPrefix + "ALICE-1"}}, Subusers: map[string]string{"alice:swift": "read"}})
	f.rgw.add(&fakeUser{ID: "bob", Display: "Bob", Subusers: map[string]string{"bob:swift": "read"}})
	f.rgw.buckets = map[string]*fakeBucket{"photos": {Name: "photos", Owner: "alice", Main: &fakeUsage{Size: 10, SizeActual: 4096, Objects: 2}}}
	f.rgw.traffic = nil
}

func TestRequestsOracleRejectsAnUndeclaredParameter(t *testing.T) {
	bad := recorded{Method: http.MethodDelete, Path: "/admin/user", Query: url.Values{"uid": {"a"}, "purge-data": {"true"}, "format": {"json"}}}
	ft := &captureT{}
	func() {
		defer func() { _ = recover() }()
		checkRequests(ft, "rgw_user_remove", []recorded{bad})
	}()
	if !ft.failed {
		t.Fatal("the oracle admitted purge-data")
	}
	names := []string{}
	for k := range declared(bad) {
		names = append(names, k)
	}
	sort.Strings(names)
	if strings.Contains(strings.Join(names, ","), "purge") {
		t.Fatal("purge-data is declared")
	}
}

type captureT struct {
	testing.TB
	failed bool
}

func (c *captureT) Fatalf(string, ...any) { c.failed = true; panic("fatal") }
