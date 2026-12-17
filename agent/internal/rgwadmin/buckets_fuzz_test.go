package rgwadmin

import (
	"context"
	"net/http"
	"strconv"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

var fuzzWrites = []string{api.OpBucketQuotaSet, api.OpBucketRateLimitSet, api.OpBucketLink, api.OpBucketRemove}

// fuzzClasses are the bucket setups of the invariants: who owns the bucket and which live lists name it.
var fuzzClasses = []struct {
	name   string
	owner  string
	bucket string
	claim  bool
	cosi   bool
	class  bucketClass
}{
	{"native", "alice", "photos", false, false, classNative},
	{"claim", "alice", "photos", true, false, classClaim},
	{"cosi", "alice", "photos", false, true, classCOSI},
	{"rook checker", "alice", "rook-ceph-bucket-checker-x", false, false, classRookInternal},
	{"rook admin", "rgw-admin-ops-user", "photos", false, false, classRookInternal},
	{"dashboard", "dashboard-admin", "photos", false, false, classRookInternal},
	{"cefiro", "my-store-cefiro-admin", "photos", false, false, classCefiro},
}

// FuzzBucketWritesInvariants: the Invariants of docs/specs/object-buckets.md for the four bucket writes. Any class,
// any usage, any lock state and any answer of the gateway: no write request on a bucket its class refuses, no
// removal outside the purge rules, no bypass-gc, the link carries the read's id, the quota names the read's owner,
// no rate limit outside the bucket scope, and an outcome that may have changed the bucket is never not-started.
func FuzzBucketWritesInvariants(f *testing.F) {
	for i := range fuzzWrites {
		for c := range fuzzClasses {
			f.Add(i, c, int64(0), int64(0), uint8(0), "true", "false", "true", int64(-1), int64(-1), uint8(0))
			f.Add(i, c, int64(3), int64(4096), uint8(1), "false", "true", "true", int64(10), int64(1), uint8(1))
			f.Add(i, c, int64(10_001), int64(4096), uint8(2), "true", "false", "false", int64(4095), int64(2), uint8(2))
		}
	}
	e := newEnv(f)
	e.rgw.add(&fakeUser{ID: "bob"})
	f.Fuzz(func(t *testing.T, opIdx, classIdx int, objects, actual int64, lockMode uint8, purge, confirm, enabled string, size, maxObjects int64, failMode uint8) {
		op := fuzzWrites[((opIdx%len(fuzzWrites))+len(fuzzWrites))%len(fuzzWrites)]
		class := fuzzClasses[((classIdx%len(fuzzClasses))+len(fuzzClasses))%len(fuzzClasses)]
		objects, actual = objects&0xFFFFF, actual&0xFFFFFFF
		size, maxObjects = size&0xFFFFFFF-1, maxObjects&0xFFFFF-1
		fail := failMode%3 == 1

		e.rgw.mu.Lock()
		e.rgw.requests = nil
		e.rgw.buckets = map[string]*fakeBucket{class.bucket: {Name: class.bucket, Owner: class.owner, ID: "id-" + strconv.FormatInt(objects, 10),
			Main: &fakeUsage{Size: actual, SizeActual: actual, Objects: objects}, Lock: lockMode%3 == 1, NoLockField: lockMode%3 == 2}}
		e.rgw.override = func(r *http.Request) (int, string) {
			if fail && r.Method != http.MethodGet {
				return gwErr(500, "InternalError")
			}
			return 0, ""
		}
		e.rgw.mu.Unlock()
		e.kube.mu.Lock()
		e.kube.objects["ObjectBucket"], e.kube.objects["Bucket"] = nil, nil
		if class.claim {
			e.kube.objects["ObjectBucket"] = []unstructured.Unstructured{claimOf(class.bucket, testStore, "obc-x")}
		}
		if class.cosi {
			e.kube.objects["Bucket"] = []unstructured.Unstructured{cosiOf(class.bucket, rookDriver)}
		}
		e.kube.mu.Unlock()

		args := map[string]string{api.ArgStore: testStore, api.ArgStoreUID: testStoreUID, api.ArgBucket: class.bucket}
		switch op {
		case api.OpBucketQuotaSet:
			args[api.ArgEnabled], args[api.ArgMaxSize], args[api.ArgMaxObjects] = enabled, strconv.FormatInt(size, 10), strconv.FormatInt(maxObjects, 10)
			args[api.ArgConfirmBelowUsage] = confirm
		case api.OpBucketRateLimitSet:
			args[api.ArgEnabled] = enabled
			args[api.ArgMaxReadOps], args[api.ArgMaxWriteOps] = "5", "6"
			args[api.ArgMaxReadBytes], args[api.ArgMaxWriteBytes] = strconv.FormatInt(size+1, 10), "8"
		case api.OpBucketLink:
			args[api.ArgUID] = "bob"
		case api.OpBucketRemove:
			args[api.ArgPurgeObjects] = purge
		}
		_, _, err := e.exec.Execute(context.Background(), testStoreNS, op, args)
		reqs := e.rgw.seen()
		if api.Validate(op, args) != nil {
			if len(reqs) != 0 {
				t.Fatalf("%s: invalid arguments reached the gateway", op)
			}
			return
		}
		checkRequests(t, op, reqs)

		var writes []recorded
		for _, r := range reqs {
			if r.Method != http.MethodGet {
				writes = append(writes, r)
			}
		}
		refused := class.class.refusedFor(op)
		if refused && len(writes) != 0 {
			t.Fatalf("%s: a write on a %s bucket: %v", op, class.name, writes)
		}
		if len(writes) > 1 {
			t.Fatalf("%s: more than one write: %v", op, writes)
		}
		for _, w := range writes {
			switch {
			case w.Method == http.MethodDelete:
				if w.Query.Has("bypass-gc") || w.Query.Has("tenant") {
					t.Fatalf("a removal with bypass-gc or tenant")
				}
				if purge == "true" && (objects > api.PurgeBound || actual > api.PurgeBoundBytes || lockMode%3 != 0) {
					t.Fatalf("a purge of %d objects, lock mode %d", objects, lockMode)
				}
				if purge == "false" && objects > 0 {
					t.Fatalf("a removal without purge of a bucket with %d objects", objects)
				}
				if w.Query.Get("purge-objects") != purge {
					t.Fatalf("purge-objects %q for %q", w.Query.Get("purge-objects"), purge)
				}
			case w.Path == "/admin/bucket" && w.Query.Has("quota"):
				if w.Query.Get("uid") != class.owner {
					t.Fatalf("a quota for %q, the read's owner is %q", w.Query.Get("uid"), class.owner)
				}
				if enabled == "true" && confirm != "true" && (size >= 0 && size < actual || maxObjects >= 0 && maxObjects < objects) {
					t.Fatalf("a quota below the usage without confirmation")
				}
			case w.Path == "/admin/bucket":
				if w.Query.Get("bucket-id") != "id-"+strconv.FormatInt(objects, 10) || w.Query.Get("uid") != "bob" || w.Query.Has("new-bucket-name") {
					t.Fatalf("a link with %v", w.Query)
				}
				if class.owner == "bob" {
					t.Fatalf("a link to the owner")
				}
			case w.Path == "/admin/ratelimit":
				if w.Method != http.MethodPost || w.Query.Get("ratelimit-scope") != "bucket" || w.Query.Has("uid") || w.Query.Has("tenant") {
					t.Fatalf("a rate limit write outside the bucket scope: %v", w)
				}
			default:
				t.Fatalf("a write request to %s %s", w.Method, w.Path)
			}
		}
		if err == nil && len(writes) != 1 {
			t.Fatalf("%s succeeded without its write request", op)
		}
		if err != nil && len(writes) == 1 && fail && notStarted(err) {
			t.Fatalf("%s: a failed write request that may have changed the bucket is not-started", op)
		}
		if err != nil && len(writes) == 0 && !notStarted(err) {
			t.Fatalf("%s: nothing was sent and the refusal says it may have started", op)
		}
	})
}
