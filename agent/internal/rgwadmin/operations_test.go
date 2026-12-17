package rgwadmin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// TestRGWShowOnceReturnsOnlyTheNewKey: criterion 18.
func TestRGWShowOnceReturnsOnlyTheNewKey(t *testing.T) {
	t.Run("rgw_key_create returns the one key that was not there before", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.users["alice"].Keys = append(e.rgw.users["alice"].Keys, [2]string{"ALICESECONDKEY00002", canaryPrefix + "ALICE-2"})
		res, err := e.run(api.OpKeyCreate, "uid", "alice")
		require.NoError(t, err)
		require.NotNil(t, res.Secret)
		assert.Equal(t, "s3", res.Secret.Kind)
		assert.Equal(t, "alice", res.Secret.User)
		assert.True(t, len(res.Secret.AccessKey) > 0 && res.Secret.AccessKey != "ALICEACCESSKEY0000001" && res.Secret.AccessKey != "ALICESECONDKEY00002")
		assert.Contains(t, res.Secret.SecretKey, "NEW-")
		out, _, _ := e.exec1(api.OpKeyCreate, "alice")
		assert.NotContains(t, out, "ALICE-1", "an existing key's secret is not echoed")
		assert.NotContains(t, out, "ALICE-2")
	})
	t.Run("a keyring without a new key is key_unidentified, with no secret", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.Method == http.MethodPut && r.URL.Query().Has("key") {
				return 200, `[{"user":"alice","access_key":"ALICEACCESSKEY0000001","secret_key":"` + canaryPrefix + `ALICE-1"}]`
			}
			return 0, ""
		}
		out, _, err := e.exec1(api.OpKeyCreate, "alice")
		wantCode(t, err, api.CodeKeyUnidentified)
		assert.False(t, err.(*Error).MutationNotStarted(), "a key was created")
		assert.Empty(t, out)
	})
	t.Run("two new keys are key_unidentified", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.Method == http.MethodPut && r.URL.Query().Has("key") {
				return 200, `[{"user":"alice","access_key":"NEWONE00000000001","secret_key":"` + canaryPrefix + `1"},{"user":"alice","access_key":"NEWTWO00000000002","secret_key":"` + canaryPrefix + `2"}]`
			}
			return 0, ""
		}
		_, err := e.run(api.OpKeyCreate, "uid", "alice")
		wantCode(t, err, api.CodeKeyUnidentified)
	})
	t.Run("rgw_user_create returns the single key of the new user", func(t *testing.T) {
		e := newEnv(t)
		res, err := e.run(api.OpUserCreate, "uid", "carol", "display_name", "Carol")
		require.NoError(t, err)
		require.NotNil(t, res.Secret)
		assert.Equal(t, "carol", res.Secret.User)
		assert.Equal(t, res.User.Keys[0].AccessKey, res.Secret.AccessKey)
		assert.NotEmpty(t, res.Secret.SecretKey)
		for _, k := range res.User.Keys {
			assert.NotContains(t, fmt.Sprint(k), canaryPrefix)
		}
	})
	t.Run("rgw_user_create without a generated key has no secret", func(t *testing.T) {
		e := newEnv(t)
		res, err := e.run(api.OpUserCreate, "uid", "dave", "display_name", "Dave", "generate_key", "false")
		require.NoError(t, err)
		assert.Nil(t, res.Secret)
		assert.Empty(t, res.User.Keys)
		assert.Equal(t, "false", e.rgw.writes()[0].Query.Get("generate-key"))
	})
	t.Run("rgw_swift_key_create returns the subuser's key only", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.add(&fakeUser{ID: "bob", Display: "Bob", Subusers: map[string]string{"bob:swift": "read-write", "bob:other": "read"},
			Swift: map[string]string{"bob:other": canaryPrefix + "OTHER-SWIFT"}})
		res, err := e.run(api.OpSwiftKeyCreate, "uid", "bob", "subuser", "swift")
		require.NoError(t, err)
		require.NotNil(t, res.Secret)
		assert.Equal(t, "swift", res.Secret.Kind)
		assert.Equal(t, "bob:swift", res.Secret.User)
		assert.Empty(t, res.Secret.AccessKey)
		assert.Contains(t, res.Secret.SecretKey, "SWIFT-")
		out, _, _ := e.exec1(api.OpSwiftKeyCreate, "bob")
		assert.NotContains(t, out, "OTHER-SWIFT")
	})
}

// TestRGWUserListBoundsItsReads: criterion 35.
func TestRGWUserListBoundsItsReads(t *testing.T) {
	t.Run("ids sorted, first 200 read, four at a time", func(t *testing.T) {
		var inFlight, peak atomic.Int32
		e := newEnv(t)
		for i := 0; i < 250; i++ {
			e.rgw.add(&fakeUser{ID: fmt.Sprintf("u%03d", i), Display: "U"})
		}
		e.rgw.onRequest = func(r *http.Request) {
			if r.URL.Path != "/admin/user" {
				return
			}
			n := inFlight.Add(1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			pause(r, 2*time.Millisecond)
			inFlight.Add(-1)
		}
		res, err := e.run(api.OpUserList)
		require.NoError(t, err)
		list := res.List
		assert.Equal(t, 251, list.Total)
		assert.True(t, list.Truncated)
		assert.Len(t, list.Users, 200)
		assert.Empty(t, list.Unread)
		ids := make([]string, len(list.Users))
		for i, u := range list.Users {
			ids[i] = u.UserID
		}
		assert.True(t, sort.StringsAreSorted(ids))
		assert.LessOrEqual(t, int(peak.Load()), 4)
		reads := 0
		for _, r := range e.rgw.seen() {
			if r.Path == "/admin/user" {
				reads++
			}
		}
		assert.Equal(t, 200, reads, "info is read for the first 200 only")
	})
	t.Run("the prefix narrows the list", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.add(&fakeUser{ID: "app-1"})
		e.rgw.add(&fakeUser{ID: "app-2"})
		res, err := e.run(api.OpUserList, "prefix", "app-")
		require.NoError(t, err)
		assert.Equal(t, 2, res.List.Total)
		assert.False(t, res.List.Truncated)
	})
	t.Run("an empty store lists nothing", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.users = map[string]*fakeUser{}
		res, err := e.run(api.OpUserList)
		require.NoError(t, err)
		assert.Equal(t, 0, res.List.Total)
		assert.NotNil(t, res.List.Users)
		assert.NotNil(t, res.List.Unread)
	})
	t.Run("a user whose info failed is unread", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.add(&fakeUser{ID: "broken"})
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.URL.Path == "/admin/user" && r.URL.Query().Get("uid") == "broken" {
				return 500, "boom " + adminSecret
			}
			return 0, ""
		}
		res, err := e.run(api.OpUserList)
		require.NoError(t, err)
		assert.Equal(t, []string{"broken"}, res.List.Unread)
		assert.Equal(t, 2, res.List.Total)
		assert.Len(t, res.List.Users, 1)
	})
	t.Run("a spent budget leaves the rest unread", func(t *testing.T) {
		short := &timeouts{dial: time.Second, handshake: time.Second, header: time.Second, call: time.Second, list: 120 * time.Millisecond}
		e := newEnv(t, func(e *env, c *Config) { c.Timeouts = short })
		for i := 0; i < 40; i++ {
			e.rgw.add(&fakeUser{ID: fmt.Sprintf("slow%02d", i)})
		}
		e.rgw.onRequest = func(r *http.Request) {
			if r.URL.Path == "/admin/user" {
				pause(r, 60*time.Millisecond)
			}
		}
		res, err := e.run(api.OpUserList)
		require.NoError(t, err)
		assert.NotEmpty(t, res.List.Unread)
		assert.Equal(t, res.List.Total, len(res.List.Users)+len(res.List.Unread))
	})
	t.Run("a failed id listing is the list's refusal", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.URL.Path == "/admin/metadata/user" {
				return gwErr(403, "AccessDenied")
			}
			return 0, ""
		}
		_, err := e.run(api.OpUserList)
		wantCode(t, err, api.CodeAdminRefused)
	})
}

func TestRGWReadResultsAreProjectedFromTheDocument(t *testing.T) {
	e := newEnv(t)
	e.rgw.add(&fakeUser{ID: "bob", Display: "Bob", Email: "b@x.io", Suspended: 1, MaxBuckets: 0, Admin: false,
		Caps:     []map[string]string{{"type": "usage", "perm": "read"}},
		Keys:     [][2]string{{"BOBACCESSKEY00000001", canaryPrefix + "BOB"}},
		Subusers: map[string]string{"bob:swift": "full-control", "bob:r": "read-write", "bob:n": "<none>"},
		Swift:    map[string]string{"bob:swift": canaryPrefix + "BOBSWIFT"}})
	res, err := e.run(api.OpUserInfo, "uid", "bob")
	require.NoError(t, err)
	u := res.User
	assert.True(t, u.Suspended)
	assert.Equal(t, "read, write, delete", u.OpMask)
	assert.Equal(t, []api.Cap{{Type: "usage", Perm: "read"}}, u.Caps)
	assert.Equal(t, []api.Key{{User: "bob", AccessKey: "BOBACCESSKEY00000001"}}, u.Keys)
	assert.Equal(t, []api.SwiftKey{{User: "bob:swift"}}, u.SwiftKeys)
	access := map[string]string{}
	for _, s := range u.Subusers {
		access[s.ID] = s.Access
	}
	assert.Equal(t, map[string]string{"bob:swift": "full", "bob:r": "readwrite", "bob:n": "none"}, access)
	assert.Equal(t, api.Quota{Enabled: false, MaxSize: -1, MaxObjects: -1}, u.UserQuota)
	assert.Equal(t, api.Quota{Enabled: true, MaxSize: 10 << 30, MaxObjects: -1}, u.BucketQuota)

	q, err := e.run(api.OpUserQuotaGet, "uid", "bob")
	require.NoError(t, err)
	assert.False(t, q.Quotas.User.Enabled)
	assert.True(t, q.Quotas.Bucket.Enabled)
}

func TestRGWMutationsReachTheGatewayWithTheirParameters(t *testing.T) {
	e := newEnv(t)
	e.rgw.add(&fakeUser{ID: "bob", Display: "Bob", Subusers: map[string]string{"bob:swift": "read"}})
	_, err := e.run(api.OpSubuserCreate, "uid", "bob", "subuser", "new", "access", "readwrite")
	require.NoError(t, err)
	_, err = e.run(api.OpSubuserModify, "uid", "bob", "subuser", "swift", "access", "full")
	require.NoError(t, err)
	_, err = e.run(api.OpSubuserRemove, "uid", "bob", "subuser", "swift")
	require.NoError(t, err)
	_, err = e.run(api.OpUserQuotaSet, "uid", "bob", "scope", "bucket", "enabled", "true", "max_size", "1024", "max_objects", "-1")
	require.NoError(t, err)
	_, err = e.run(api.OpKeyRemove, "uid", "alice", "access_key", "ALICEACCESSKEY0000001")
	require.NoError(t, err)
	_, err = e.run(api.OpUserModify, "uid", "bob", "suspended", "true", "display_name", "Robert", "max_buckets", "7", "op_mask", "read")
	require.NoError(t, err)
	_, err = e.run(api.OpUserRemove, "uid", "bob")
	require.NoError(t, err)
	assert.NotContains(t, e.rgw.users, "bob")
	assert.Empty(t, e.rgw.users["alice"].Keys)
}

// TestRGWRemovingWhatTheUserDoesNotHoldIsNotStarted: a key or subuser the guard
// read does not list is the member's stale row, never a fault of the admin user.
func TestRGWRemovingWhatTheUserDoesNotHoldIsNotStarted(t *testing.T) {
	cases := map[string]struct {
		op   string
		kv   []string
		want api.Code
	}{
		"key":            {api.OpKeyRemove, []string{"uid", "alice", "access_key", "GONEACCESSKEY0000001"}, api.CodeNoSuchKey},
		"subuser remove": {api.OpSubuserRemove, []string{"uid", "alice", "subuser", "gone"}, api.CodeNoSuchSubuser},
		"subuser modify": {api.OpSubuserModify, []string{"uid", "alice", "subuser", "gone", "access", "read"}, api.CodeNoSuchSubuser},
		"swift key":      {api.OpSwiftKeyCreate, []string{"uid", "alice", "subuser", "gone"}, api.CodeNoSuchSubuser},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			_, err := e.run(c.op, c.kv...)
			wantCode(t, err, c.want)
			assert.True(t, err.(*Error).MutationNotStarted())
			assert.Empty(t, e.rgw.writes(), "nothing was sent")
		})
	}
}

// TestRGWCreatingASubuserTheUserHoldsIsNotStarted: RGW takes a PUT of a listed
// subuser as an update and never answers SubuserExists, so the guard read
// refuses it: a repeated create must not reset the access level.
func TestRGWCreatingASubuserTheUserHoldsIsNotStarted(t *testing.T) {
	e := newEnv(t)
	e.rgw.add(&fakeUser{ID: "bob", Display: "Bob", Subusers: map[string]string{"bob:sw": "read"}})
	_, err := e.run(api.OpSubuserCreate, "uid", "bob", "subuser", "sw", "access", "full")
	wantCode(t, err, api.CodeSubuserExists)
	assert.True(t, err.(*Error).MutationNotStarted())
	assert.Empty(t, e.rgw.writes(), "nothing was sent")
	assert.Equal(t, "read", e.rgw.users["bob"].Subusers["bob:sw"])
}

// TestBucketStatsReadsOnePathAndProjects: criterion 39. One GET of /admin/bucket
// with the bucket and the format, and a result of the usage figures and the
// quota alone: the gateway's ids, marker and placement never leave.
func TestBucketStatsReadsOnePathAndProjects(t *testing.T) {
	e := newEnv(t)
	e.rgw.buckets["photos"].Quota = map[string]any{"enabled": true, "max_size": 1048576, "max_size_kb": 1024, "max_objects": 50}
	out, _, err := e.exec1(api.OpBucketStats, "alice")
	require.NoError(t, err)
	var res api.Result
	require.NoError(t, json.Unmarshal([]byte(out), &res))
	require.NotNil(t, res.BucketStats)
	assert.Equal(t, api.BucketStats{Bucket: "photos", Owner: "alice", SizeBytes: 10, SizeActualBytes: 4096, Objects: 2,
		Quota: api.Quota{Enabled: true, MaxSize: 1048576, MaxObjects: 50}}, *res.BucketStats)
	assert.NotContains(t, out, canaryPrefix, "ids and markers of the gateway's document are not projected")
	assert.NotContains(t, out, "zonegroup")
	seen := e.rgw.seen()
	require.Len(t, seen, 1, "one request")
	assert.Equal(t, http.MethodGet, seen[0].Method)
	assert.Equal(t, "/admin/bucket", seen[0].Path)
	assert.Equal(t, "photos", seen[0].Query.Get("bucket"))
	for k := range seen[0].Query {
		assert.Contains(t, []string{"bucket", "format"}, k, "no uid, stats, fix or purge parameter")
	}
}

// TestBucketStatsEmptyBucket: an empty bucket has no rgw.main, so its three
// figures are zero.
func TestBucketStatsEmptyBucket(t *testing.T) {
	e := newEnv(t)
	e.rgw.buckets["empty"] = &fakeBucket{Name: "empty", Owner: "alice"}
	res, err := e.run(api.OpBucketStats, "bucket", "empty")
	require.NoError(t, err)
	require.NotNil(t, res.BucketStats)
	assert.Equal(t, api.BucketStats{Bucket: "empty", Owner: "alice", Quota: api.Quota{MaxSize: -1, MaxObjects: -1}}, *res.BucketStats)
}

// TestBucketStatsRefusals: criterion 41. NoSuchBucket is no_such_bucket and
// AccessDenied is admin_refused, both not started, and no answer carries a secret.
func TestBucketStatsRefusals(t *testing.T) {
	t.Run("an unknown bucket", func(t *testing.T) {
		e := newEnv(t)
		out, _, err := e.exec.Execute(t.Context(), testStoreNS, api.OpBucketStats, baseArgs("bucket", "missing"))
		wantCode(t, err, api.CodeNoSuchBucket)
		assert.True(t, err.(*Error).MutationNotStarted())
		assert.Empty(t, out)
		assert.Equal(t, api.Status(api.CodeNoSuchBucket), mustStatus(t, e))
	})
	t.Run("a gateway that denies the read", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.override = func(*http.Request) (int, string) { return gwErr(403, "AccessDenied") }
		out, _, err := e.exec.Execute(t.Context(), testStoreNS, api.OpBucketStats, baseArgs("bucket", "photos"))
		wantCode(t, err, api.CodeAdminRefused)
		assert.True(t, err.(*Error).MutationNotStarted())
		assert.Empty(t, out)
		assert.NotContains(t, err.Error(), canaryPrefix)
	})
	t.Run("an answer that does not decode carries no body text", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.override = func(*http.Request) (int, string) { return 200, "<html>" + canaryPrefix + "BODY</html>" }
		out, _, err := e.exec.Execute(t.Context(), testStoreNS, api.OpBucketStats, baseArgs("bucket", "photos"))
		wantCode(t, err, api.CodeInvalidResponse)
		assert.Empty(t, out)
		assert.NotContains(t, err.Error(), canaryPrefix)
	})
	t.Run("a bucket name outside the form never reaches the gateway", func(t *testing.T) {
		e := newEnv(t)
		for _, name := range []string{"ab", "Photos", "a/b", "a_b", "-ab", "ab."} {
			_, _, err := e.exec.Execute(t.Context(), testStoreNS, api.OpBucketStats, baseArgs("bucket", name))
			wantCode(t, err, api.CodeInvalidArguments)
		}
		assert.Empty(t, e.rgw.seen())
	})
}

// mustStatus is the status of an unknown bucket's refusal.
func mustStatus(t *testing.T, e *env) string {
	t.Helper()
	_, status, err := e.exec.Execute(t.Context(), testStoreNS, api.OpBucketStats, baseArgs("bucket", "missing"))
	require.Error(t, err)
	return status
}

// trafficNow is the injected clock of the traffic tests: 14:35:20 UTC, so the
// window opens at 15:00 the day before and the current hour is partial.
var trafficNow = time.Date(2026, 10, 28, 14, 35, 20, 0, time.UTC)

func withTrafficClock(_ *env, c *Config) { c.Now = func() time.Time { return trafficNow } }

func trafficHour(h int) time.Time {
	return time.Date(2026, 10, 28, 14, 0, 0, 0, time.UTC).Add(time.Duration(h-23) * time.Hour)
}

// TestBucketTrafficReadsTwoPathsAndSumsTheHours: criterion 43. Exactly the bucket
// read and one usage read of the owner over the 24 hour window, entries only,
// and a projection of 24 hours in order summed over every category.
func TestBucketTrafficReadsTwoPathsAndSumsTheHours(t *testing.T) {
	e := newEnv(t, withTrafficClock)
	e.rgw.traffic = []fakeTraffic{
		{Owner: "alice", Bucket: "photos", Category: "get_obj", Hour: trafficHour(23), Ops: 10, Successful: 9, Sent: 1000, Received: 0},
		{Owner: "alice", Bucket: "photos", Category: "put_obj", Hour: trafficHour(23), Ops: 4, Successful: 4, Sent: 0, Received: 400},
		{Owner: "alice", Bucket: "photos", Category: "list_bucket", Hour: trafficHour(0), Ops: 2, Successful: 2, Sent: 50, Received: 0},
		{Owner: "alice", Bucket: "photos", Category: "get_obj", Hour: trafficHour(5), Ops: 1, Successful: 0, Sent: 7, Received: 3},
		// the window is the gateway's to apply, and the agent ignores what lies outside it
		{Owner: "alice", Bucket: "photos", Category: "get_obj", Hour: trafficHour(0).Add(-time.Hour), Ops: 99, Successful: 99, Sent: 99, Received: 99},
		{Owner: "alice", Bucket: "photos", Category: "get_obj", Hour: trafficHour(23).Add(time.Hour), Ops: 99, Successful: 99, Sent: 99, Received: 99},
	}
	out, _, err := e.exec1(api.OpBucketTraffic, "alice")
	require.NoError(t, err)
	var res api.Result
	require.NoError(t, json.Unmarshal([]byte(out), &res))
	tr := res.BucketTraffic
	require.NotNil(t, tr)
	assert.Equal(t, "photos", tr.Bucket)
	assert.Equal(t, "2026-10-27T15:00:00Z", tr.Start)
	assert.Equal(t, "2026-10-28T14:35:20Z", tr.End)
	require.Len(t, tr.Hours, 24)
	for i, h := range tr.Hours {
		assert.Equal(t, trafficHour(i).Format(time.RFC3339), h.Start, "hours are in time order")
	}
	assert.Equal(t, api.BucketTrafficHour{Start: "2026-10-28T14:00:00Z", Ops: 14, SuccessfulOps: 13, BytesSent: 1000, BytesReceived: 400}, tr.Hours[23])
	assert.Equal(t, api.BucketTrafficHour{Start: "2026-10-27T15:00:00Z", Ops: 2, SuccessfulOps: 2, BytesSent: 50}, tr.Hours[0])
	assert.Equal(t, api.BucketTrafficHour{Start: "2026-10-27T20:00:00Z", Ops: 1, BytesSent: 7, BytesReceived: 3}, tr.Hours[5])
	assert.Equal(t, api.BucketTrafficHour{Start: "2026-10-27T16:00:00Z"}, tr.Hours[1], "an hour without an entry is zeros")
	assert.Equal(t, api.BucketTrafficTotals{Ops: 17, SuccessfulOps: 15, BytesSent: 1057, BytesReceived: 403}, tr.Totals)
	for _, leak := range []string{"alice", "get_obj", "category", "user", "owner"} {
		assert.NotContains(t, out, leak, "no user id, category name or owner leaves the agent")
	}

	seen := e.rgw.seen()
	require.Len(t, seen, 2, "two requests, in this order")
	assert.Equal(t, http.MethodGet, seen[0].Method)
	assert.Equal(t, "/admin/bucket", seen[0].Path)
	assert.Equal(t, "photos", seen[0].Query.Get("bucket"))
	assert.Equal(t, http.MethodGet, seen[1].Method)
	assert.Equal(t, "/admin/usage", seen[1].Path)
	assert.Equal(t, "alice", seen[1].Query.Get("uid"), "the bucket's owner")
	assert.Equal(t, "2026-10-27 15:00:00", seen[1].Query.Get("start"))
	assert.Equal(t, "2026-10-28 14:35:20", seen[1].Query.Get("end"))
	assert.Equal(t, "true", strings.ToLower(seen[1].Query.Get("show-entries")))
	assert.Equal(t, "false", strings.ToLower(seen[1].Query.Get("show-summary")))
	for k := range seen[1].Query {
		assert.Contains(t, []string{"uid", "start", "end", "show-entries", "show-summary", "format"}, k, "no remove-all, category or bucket parameter")
	}
}

// TestBucketTrafficIgnoresTheOwnersOtherBuckets: the log is kept under the owner,
// so only the entries whose bucket name is the argument count, and another
// owner's entries are never asked for.
func TestBucketTrafficIgnoresTheOwnersOtherBuckets(t *testing.T) {
	e := newEnv(t, withTrafficClock)
	e.rgw.buckets["videos"] = &fakeBucket{Name: "videos", Owner: "alice"}
	e.rgw.traffic = []fakeTraffic{
		{Owner: "alice", Bucket: "photos", Category: "get_obj", Hour: trafficHour(10), Ops: 3, Successful: 3, Sent: 30, Received: 1},
		{Owner: "alice", Bucket: "videos", Category: "get_obj", Hour: trafficHour(10), Ops: 500, Successful: 500, Sent: 5000, Received: 500},
		{Owner: "alice", Bucket: "photos-old", Category: "get_obj", Hour: trafficHour(10), Ops: 7, Successful: 7, Sent: 7, Received: 7},
		{Owner: "bob", Bucket: "photos", Category: "get_obj", Hour: trafficHour(10), Ops: 800, Successful: 800, Sent: 800, Received: 800},
	}
	res, err := e.run(api.OpBucketTraffic, "bucket", "photos")
	require.NoError(t, err)
	assert.Equal(t, api.BucketTrafficTotals{Ops: 3, SuccessfulOps: 3, BytesSent: 30, BytesReceived: 1}, res.BucketTraffic.Totals)
	res, err = e.run(api.OpBucketTraffic, "bucket", "videos")
	require.NoError(t, err)
	assert.Equal(t, int64(500), res.BucketTraffic.Totals.Ops)
	res, err = e.run(api.OpBucketTraffic, "bucket", "photos-old")
	require.Error(t, err, "a bucket the gateway does not know")
	assert.Nil(t, res.BucketTraffic)
}

// TestBucketTrafficRefusals: criterion 44. An unknown bucket stops at the first
// request, a denial of either read is admin_refused, a document beyond the bound
// or that does not decode is invalid_response without body text, and a name
// outside the form never reaches the gateway; every one is not started.
func TestBucketTrafficRefusals(t *testing.T) {
	run := func(e *env, bucket string) (string, error) {
		out, _, err := e.exec.Execute(t.Context(), testStoreNS, api.OpBucketTraffic, baseArgs("bucket", bucket))
		return out, err
	}
	onUsage := func(e *env, status int, body string) {
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.URL.Path == "/admin/usage" {
				return status, body
			}
			return 0, ""
		}
	}
	t.Run("an unknown bucket stops at the first request", func(t *testing.T) {
		e := newEnv(t, withTrafficClock)
		out, err := run(e, "missing")
		wantCode(t, err, api.CodeNoSuchBucket)
		assert.True(t, err.(*Error).MutationNotStarted())
		assert.Empty(t, out)
		require.Len(t, e.rgw.seen(), 1)
	})
	t.Run("a denied bucket read", func(t *testing.T) {
		e := newEnv(t, withTrafficClock)
		e.rgw.override = func(*http.Request) (int, string) { return gwErr(403, "AccessDenied") }
		out, err := run(e, "photos")
		wantCode(t, err, api.CodeAdminRefused)
		assert.True(t, err.(*Error).MutationNotStarted())
		assert.Empty(t, out)
		assert.NotContains(t, err.Error(), canaryPrefix)
	})
	t.Run("a denied usage read", func(t *testing.T) {
		e := newEnv(t, withTrafficClock)
		code, body := gwErr(403, "AccessDenied")
		onUsage(e, code, body)
		out, err := run(e, "photos")
		wantCode(t, err, api.CodeAdminRefused)
		assert.True(t, err.(*Error).MutationNotStarted())
		assert.Empty(t, out)
		require.Len(t, e.rgw.seen(), 2)
	})
	t.Run("a usage document beyond the bound", func(t *testing.T) {
		e := newEnv(t, withTrafficClock)
		onUsage(e, 200, `{"entries":[],"pad":"`+strings.Repeat("x", 5<<20)+`"}`)
		out, err := run(e, "photos")
		wantCode(t, err, api.CodeInvalidResponse)
		assert.Empty(t, out)
	})
	t.Run("a usage answer that does not decode carries no body text", func(t *testing.T) {
		e := newEnv(t, withTrafficClock)
		onUsage(e, 200, "<html>"+canaryPrefix+"BODY</html>")
		out, err := run(e, "photos")
		wantCode(t, err, api.CodeInvalidResponse)
		assert.Empty(t, out)
		assert.NotContains(t, err.Error(), canaryPrefix)
	})
	t.Run("a bucket without an owner, or with an owner outside the user id form, reads no usage", func(t *testing.T) {
		for _, owner := range []string{"", "alice&remove-all=true", "tenant$alice", "alice bob", "-alice", strings.Repeat("a", 257)} {
			e := newEnv(t, withTrafficClock)
			e.rgw.buckets["photos"].Owner = owner
			_, err := run(e, "photos")
			wantCode(t, err, api.CodeInvalidResponse)
			require.Len(t, e.rgw.seen(), 1, "owner %q", owner)
		}
	})
	t.Run("a claim owner longer than a native user id still reads its usage", func(t *testing.T) {
		e := newEnv(t, withTrafficClock)
		owner := "obc-cefiro-storage-agent-ensayo-buckets-trial-0bc97356-a421-4552-989e-441eacc4afdb"
		e.rgw.buckets["photos"].Owner = owner
		_, err := run(e, "photos")
		require.NoError(t, err)
		seen := e.rgw.seen()
		require.Len(t, seen, 2)
		assert.Equal(t, owner, seen[1].Query.Get("uid"))
	})
	t.Run("a bucket name outside the form never reaches the gateway", func(t *testing.T) {
		e := newEnv(t, withTrafficClock)
		for _, name := range []string{"ab", "Photos", "a/b", "a_b", "-ab", "ab."} {
			_, err := run(e, name)
			wantCode(t, err, api.CodeInvalidArguments)
		}
		assert.Empty(t, e.rgw.seen())
	})
}
