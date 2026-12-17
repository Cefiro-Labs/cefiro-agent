package rgwadmin

import (
	"context"
	"strconv"
	"time"

	"github.com/ceph/go-ceph/rgw/admin"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

type operation func(ctx context.Context, s *session, args map[string]string) (api.Result, error)

// operations is the executor's catalog: exactly the HTTP-class operations of
// cephadmin.Operations (TestEveryRGWOperationHasOneExecutor).
var operations = map[string]operation{
	api.OpBucketStats:    opBucketStats,
	api.OpBucketTraffic:  opBucketTraffic,
	api.OpUserList:       opUserList,
	api.OpUserInfo:       opUserInfo,
	api.OpUserQuotaGet:   opQuotaGet,
	api.OpMultisiteGet:   opMultisiteGet,
	api.OpUserCreate:     opUserCreate,
	api.OpUserModify:     opUserModify,
	api.OpUserRemove:     opUserRemove,
	api.OpKeyCreate:      opKeyCreate,
	api.OpKeyRemove:      opKeyRemove,
	api.OpSubuserCreate:  opSubuserCreate,
	api.OpSubuserModify:  opSubuserModify,
	api.OpSubuserRemove:  opSubuserRemove,
	api.OpSwiftKeyCreate: opSwiftKeyCreate,
	api.OpUserQuotaSet:   opQuotaSet,

	// docs/specs/object-buckets.md.
	api.OpBucketList:         opBucketList,
	api.OpBucketRateLimitGet: opBucketRateLimitGet,
	api.OpBucketQuotaSet:     opBucketQuotaSet,
	api.OpBucketRateLimitSet: opBucketRateLimitSet,
	api.OpBucketLink:         opBucketLink,
	api.OpBucketRemove:       opBucketRemove,
}

// Every request below is built from the arguments, never from a user read from
// the gateway: go-ceph encodes every non-empty field of the struct it is given,
// keys included (criterion 23).

func boolPtr(v bool) *bool    { return &v }
func parseBool(s string) bool { return s == "true" }

func opUserInfo(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	state, err := s.readUser(ctx, args[api.ArgUID])
	if err != nil {
		return api.Result{}, err
	}
	return api.Result{User: detailOf(state.user, state.system, state.admin)}, nil
}

// opBucketStats reads one bucket by name and nothing else: no uid, stats, fix,
// check or purge parameter exists in the request (criterion 39). RGW answers
// the usage of a named bucket without stats.
func opBucketStats(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	var b admin.Bucket
	err := s.call(ctx, func(c context.Context, a *admin.API) error {
		var e error
		b, e = a.GetBucketInfo(c, admin.Bucket{Bucket: args[api.ArgBucket]})
		return e
	})
	if err != nil {
		return api.Result{}, err
	}
	return api.Result{BucketStats: bucketOf(b)}, nil
}

// validOwner admits the user id form RGW gives a bucket owner without a tenant: 1 to api.MaxValueBytes bytes of ASCII
// letters, digits, '.', '_' and '-', starting with a letter or digit. A claim's owner (obc-<namespace>-<name>-<uuid>)
// is longer than the 64 bytes ValidUID allows, so this is its own rule.
func validOwner(uid string) bool {
	if uid == "" || len(uid) > api.MaxValueBytes {
		return false
	}
	for i := 0; i < len(uid); i++ {
		c := uid[i]
		alnum := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
		if !alnum && (i == 0 || c != '.' && c != '_' && c != '-') {
			return false
		}
	}
	return true
}

// opBucketTraffic reads a bucket's owner, then the owner's usage log for the last
// 24 hours, and projects the hours of that one bucket (criterion 43). Exactly two
// GETs: /admin/bucket and /admin/usage with the owner, the window and
// show-entries; never a summary, a trim or another category filter.
func opBucketTraffic(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	name := args[api.ArgBucket]
	var b admin.Bucket
	err := s.call(ctx, func(c context.Context, a *admin.API) error {
		var e error
		b, e = a.GetBucketInfo(c, admin.Bucket{Bucket: name})
		return e
	})
	if err != nil {
		return api.Result{}, err
	}
	// The owner comes from the gateway's answer and goes into the usage query: only a plain user id is sent.
	if !validOwner(b.Owner) {
		return api.Result{}, refuse(api.CodeInvalidResponse, false)
	}
	end := s.e.now().UTC().Truncate(time.Second)
	first := end.Truncate(time.Hour).Add(-(trafficHours - 1) * time.Hour)
	entries, summary := true, false
	var u admin.Usage
	err = s.call(ctx, func(c context.Context, a *admin.API) error {
		var e error
		u, e = a.GetUsage(c, admin.Usage{UserID: b.Owner, Start: first.Format(usageTime), End: end.Format(usageTime),
			ShowEntries: &entries, ShowSummary: &summary})
		return e
	})
	if err != nil {
		return api.Result{}, err
	}
	return api.Result{BucketTraffic: trafficOf(name, u, first, end)}, nil
}

func opQuotaGet(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	var user, bucket admin.QuotaSpec
	uid := args[api.ArgUID]
	err := s.call(ctx, func(c context.Context, a *admin.API) error {
		var e error
		user, e = a.GetUserQuota(c, admin.QuotaSpec{UID: uid})
		return e
	})
	if err != nil {
		return api.Result{}, err
	}
	err = s.call(ctx, func(c context.Context, a *admin.API) error {
		var e error
		bucket, e = a.GetBucketQuota(c, admin.QuotaSpec{UID: uid})
		return e
	})
	if err != nil {
		return api.Result{}, err
	}
	return api.Result{Quotas: &api.Quotas{User: quotaOf(user), Bucket: quotaOf(bucket)}}, nil
}

func opUserCreate(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	if _, err := s.guardWrite(ctx, args[api.ArgUID]); err != nil {
		return api.Result{}, err
	}
	generate := args[api.ArgGenerateKey] != "false"
	req := admin.User{ID: args[api.ArgUID], DisplayName: args[api.ArgDisplayName], Email: args[api.ArgEmail], GenerateKey: boolPtr(generate)}
	if v, ok := args[api.ArgMaxBuckets]; ok {
		n, _ := strconv.Atoi(v)
		req.MaxBuckets = &n
	}
	var created admin.User
	err := s.call(ctx, func(c context.Context, a *admin.API) error {
		var e error
		created, e = a.CreateUser(c, req)
		return e
	})
	if err != nil {
		return api.Result{}, err
	}
	res := api.Result{User: detailOf(created, false, false)}
	if !generate {
		return res, nil
	}
	if len(created.Keys) != 1 || created.Keys[0].SecretKey == "" {
		return api.Result{}, refuse(api.CodeKeyUnidentified, true)
	}
	k := created.Keys[0]
	res.Secret = &api.Secret{Kind: "s3", User: k.User, AccessKey: k.AccessKey, SecretKey: k.SecretKey}
	return res, nil
}

func opUserModify(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	if _, err := s.guardWrite(ctx, args[api.ArgUID]); err != nil {
		return api.Result{}, err
	}
	req := admin.User{ID: args[api.ArgUID], DisplayName: args[api.ArgDisplayName], Email: args[api.ArgEmail], OpMask: args[api.ArgOpMask]}
	if v, ok := args[api.ArgMaxBuckets]; ok {
		n, _ := strconv.Atoi(v)
		req.MaxBuckets = &n
	}
	if v, ok := args[api.ArgSuspended]; ok {
		n := 0
		if parseBool(v) {
			n = 1
		}
		req.Suspended = &n
	}
	var modified admin.User
	err := s.call(ctx, func(c context.Context, a *admin.API) error {
		var e error
		modified, e = a.ModifyUser(c, req)
		return e
	})
	if err != nil {
		return api.Result{}, err
	}
	return api.Result{User: detailOf(modified, false, false)}, nil
}

// opUserRemove never purges: a user that owns buckets is refused by the gateway
// before anything is removed.
func opUserRemove(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	if _, err := s.guardWrite(ctx, args[api.ArgUID]); err != nil {
		return api.Result{}, err
	}
	err := s.call(ctx, func(c context.Context, a *admin.API) error {
		return a.RemoveUser(c, admin.User{ID: args[api.ArgUID]})
	})
	return api.Result{}, err
}

// opKeyCreate takes the user's key ids from the guard's read and returns the
// one key of the answered keyring that was not there before (criterion 18).
func opKeyCreate(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	uid := args[api.ArgUID]
	before, err := s.guardWrite(ctx, uid)
	if err != nil {
		return api.Result{}, err
	}
	var ring *[]admin.UserKeySpec
	err = s.call(ctx, func(c context.Context, a *admin.API) error {
		var e error
		ring, e = a.CreateKey(c, admin.UserKeySpec{UID: uid, KeyType: "s3", GenerateKey: boolPtr(true)})
		return e
	})
	if err != nil {
		return api.Result{}, err
	}
	known := map[string]bool{}
	for _, k := range before.user.Keys {
		known[k.AccessKey] = true
	}
	var fresh []admin.UserKeySpec
	if ring != nil {
		for _, k := range *ring {
			if k.User == uid && !known[k.AccessKey] {
				fresh = append(fresh, k)
			}
		}
	}
	if len(fresh) != 1 || fresh[0].AccessKey == "" || fresh[0].SecretKey == "" {
		return api.Result{}, refuse(api.CodeKeyUnidentified, true)
	}
	return api.Result{Secret: &api.Secret{Kind: "s3", User: uid, AccessKey: fresh[0].AccessKey, SecretKey: fresh[0].SecretKey}}, nil
}

func opKeyRemove(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	state, err := s.guardWrite(ctx, args[api.ArgUID])
	if err != nil {
		return api.Result{}, err
	}
	// RGW answers 403 InvalidAccessKeyId for a key the user does not hold, which
	// would read as a problem of the admin user: the guard read already says.
	if !holdsKey(state.user, args[api.ArgUID], args[api.ArgAccessKey]) {
		return api.Result{}, refuse(api.CodeNoSuchKey, true)
	}
	err = s.call(ctx, func(c context.Context, a *admin.API) error {
		return a.RemoveKey(c, admin.UserKeySpec{UID: args[api.ArgUID], AccessKey: args[api.ArgAccessKey], KeyType: "s3"})
	})
	return api.Result{}, err
}

func holdsKey(u admin.User, uid, accessKey string) bool {
	for _, k := range u.Keys {
		if k.AccessKey == accessKey && (k.User == uid || k.User == "") {
			return true
		}
	}
	return false
}

// requireSubuser refuses a subuser the guard read says the user does not hold.
func requireSubuser(state *userState, args map[string]string) error {
	for _, sub := range state.user.Subusers {
		if sub.Name == subuserID(args) {
			return nil
		}
	}
	return refuse(api.CodeNoSuchSubuser, true)
}

func subuserSpec(args map[string]string) admin.SubuserSpec {
	return admin.SubuserSpec{Name: subuserID(args), Access: admin.SubuserAccess(args[api.ArgAccess])}
}

func subuserID(args map[string]string) string { return args[api.ArgUID] + ":" + args[api.ArgSubuser] }

func opSubuserCreate(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	state, err := s.guardWrite(ctx, args[api.ArgUID])
	if err != nil {
		return api.Result{}, err
	}
	// RGW treats a PUT of a listed subuser as an update and never answers
	// SubuserExists, which would silently reset its access level: the guard
	// read already says.
	if requireSubuser(state, args) == nil {
		return api.Result{}, refuse(api.CodeSubuserExists, true)
	}
	err = s.call(ctx, func(c context.Context, a *admin.API) error {
		return a.CreateSubuser(c, admin.User{ID: args[api.ArgUID]}, subuserSpec(args))
	})
	return api.Result{}, err
}

func opSubuserModify(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	state, err := s.guardWrite(ctx, args[api.ArgUID])
	if err != nil {
		return api.Result{}, err
	}
	if err = requireSubuser(state, args); err != nil {
		return api.Result{}, err
	}
	err = s.call(ctx, func(c context.Context, a *admin.API) error {
		return a.ModifySubuser(c, admin.User{ID: args[api.ArgUID]}, subuserSpec(args))
	})
	return api.Result{}, err
}

func opSubuserRemove(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	state, err := s.guardWrite(ctx, args[api.ArgUID])
	if err != nil {
		return api.Result{}, err
	}
	if err = requireSubuser(state, args); err != nil {
		return api.Result{}, err
	}
	err = s.call(ctx, func(c context.Context, a *admin.API) error {
		spec := admin.SubuserSpec{Name: subuserID(args), PurgeKeys: boolPtr(true)}
		return a.RemoveSubuser(c, admin.User{ID: args[api.ArgUID]}, spec)
	})
	return api.Result{}, err
}

// opSwiftKeyCreate returns the subuser's Swift key, which replaces the one it
// held (a subuser holds one).
func opSwiftKeyCreate(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	uid := args[api.ArgUID]
	state, err := s.guardWrite(ctx, uid)
	if err != nil {
		return api.Result{}, err
	}
	// RGW would create a Swift key under a name with no subuser, which no
	// operation can remove: the guard read says whether the subuser exists.
	if err = requireSubuser(state, args); err != nil {
		return api.Result{}, err
	}
	sub := subuserID(args)
	var ring *[]admin.UserKeySpec
	err = s.call(ctx, func(c context.Context, a *admin.API) error {
		var e error
		ring, e = a.CreateKey(c, admin.UserKeySpec{UID: uid, SubUser: sub, KeyType: "swift", GenerateKey: boolPtr(true)})
		return e
	})
	if err != nil {
		return api.Result{}, err
	}
	var found []admin.UserKeySpec
	if ring != nil {
		for _, k := range *ring {
			if k.User == sub {
				found = append(found, k)
			}
		}
	}
	if len(found) != 1 || found[0].SecretKey == "" {
		return api.Result{}, refuse(api.CodeKeyUnidentified, true)
	}
	return api.Result{Secret: &api.Secret{Kind: "swift", User: sub, SecretKey: found[0].SecretKey}}, nil
}

func opQuotaSet(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	if _, err := s.guardWrite(ctx, args[api.ArgUID]); err != nil {
		return api.Result{}, err
	}
	size, _ := strconv.ParseInt(args[api.ArgMaxSize], 10, 64)
	objects, _ := strconv.ParseInt(args[api.ArgMaxObjects], 10, 64)
	spec := admin.QuotaSpec{UID: args[api.ArgUID], Enabled: boolPtr(parseBool(args[api.ArgEnabled])), MaxSize: &size, MaxObjects: &objects}
	err := s.call(ctx, func(c context.Context, a *admin.API) error {
		if args[api.ArgScope] == "bucket" {
			return a.SetBucketQuota(c, spec)
		}
		return a.SetUserQuota(c, spec)
	})
	return api.Result{}, err
}
