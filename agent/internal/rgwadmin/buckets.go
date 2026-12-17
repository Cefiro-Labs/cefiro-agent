package rgwadmin

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/ceph/go-ceph/rgw/admin"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// The bucket operations of docs/specs/object-buckets.md. Every write reads its bucket first (the guard read),
// judges the bucket's class from live lists and only then sends its one request. Every request is built from the
// arguments and the guard read's own fields (its id for a link, its owner for a quota), never from anything else
// the gateway answered. A write's Result carries the guard read (Before) even when the write fails, so the audit of
// an unknown outcome still names what the bucket held.

// guard is the guard read of a bucket write: the projected figures and the fields the write needs.
type guard struct {
	bucket admin.Bucket
	stats  *api.BucketStats
	raw    []byte
}

func (g guard) objects() int64 { return g.stats.Objects }

// RGW can omit usage or rgw.main for an empty bucket. When the category is
// present, a missing or out-of-range counter cannot establish zero.
func (g guard) knownUsage() (objects, sizeActual bool) {
	var doc struct {
		Usage json.RawMessage `json:"usage"`
	}
	if json.Unmarshal(g.raw, &doc) != nil {
		return false, false
	}
	if doc.Usage == nil {
		return true, true
	}
	var categories map[string]json.RawMessage
	if json.Unmarshal(doc.Usage, &categories) != nil || categories == nil {
		return false, false
	}
	if _, reported := categories["rgw.main"]; !reported {
		return true, true
	}
	main := g.bucket.Usage.RgwMain
	return main.NumObjects != nil && *main.NumObjects <= math.MaxInt64, main.SizeActual != nil && *main.SizeActual <= math.MaxInt64
}

// readBucket reads one bucket by name. The answer must be that bucket.
func (s *session) readBucket(ctx context.Context, name string) (guard, error) {
	var b admin.Bucket
	err := s.call(ctx, func(c context.Context, a *admin.API) error {
		var e error
		b, e = a.GetBucketInfo(c, admin.Bucket{Bucket: name})
		return e
	})
	if err != nil {
		return guard{}, err
	}
	raw := append([]byte(nil), s.gc.bucketBody...)
	if b.Bucket != name {
		return guard{}, refuse(api.CodeInvalidResponse, false)
	}
	return guard{bucket: b, stats: bucketOf(b), raw: raw}, nil
}

// guardBucket is the guard read of a write and the class check that follows it. A failed read is a not-started
// refusal. The class check answers managed_bucket (or managed_unchecked); both carry the read, as does every later
// failure of the write.
func (s *session) guardBucket(ctx context.Context, name string) (guard, error) {
	g, err := s.readBucket(ctx, name)
	if err == nil && (g.bucket.ID == "" || !validOwner(g.bucket.Owner)) {
		// A write uses the read's id and owner: an answer without them is unreadable.
		err = refuse(api.CodeInvalidResponse, false)
	}
	if err != nil {
		return guard{}, preReadFailure(err)
	}
	class, err := s.classOfBucket(ctx, name, g.bucket.Owner)
	if err != nil {
		return g, err
	}
	if class.refusedFor(s.op) {
		return g, refuse(api.CodeManagedBucket, true)
	}
	return g, nil
}

func opBucketQuotaSet(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	name := args[api.ArgBucket]
	g, err := s.guardBucket(ctx, name)
	res := api.Result{Before: g.stats}
	if err != nil {
		return res, err
	}
	enabled := parseBool(args[api.ArgEnabled])
	size, _ := strconv.ParseInt(args[api.ArgMaxSize], 10, 64)
	objects, _ := strconv.ParseInt(args[api.ArgMaxObjects], 10, 64)
	countKnown, sizeKnown := g.knownUsage()
	if enabled && (size >= 0 && !sizeKnown || objects >= 0 && !countKnown) {
		return res, &Error{Code: api.CodeInvalidResponse, PreRead: true}
	}
	below := size >= 0 && size < g.stats.SizeActualBytes || objects >= 0 && objects < g.objects()
	if enabled && below && args[api.ArgConfirmBelowUsage] != "true" {
		return res, refuse(api.CodeQuotaBelowUsage, true)
	}
	// The owner is the guard read's, never the request's.
	spec := admin.QuotaSpec{UID: g.bucket.Owner, Bucket: name, Enabled: &enabled, MaxSize: &size, MaxObjects: &objects}
	err = s.call(ctx, func(c context.Context, a *admin.API) error { return a.SetIndividualBucketQuota(c, spec) })
	return res, err
}

func opBucketLink(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	name, uid := args[api.ArgBucket], args[api.ArgUID]
	g, err := s.guardBucket(ctx, name)
	res := api.Result{Before: g.stats}
	if err != nil {
		return res, err
	}
	if g.bucket.Owner == uid {
		return res, refuse(api.CodeAlreadyOwner, true)
	}
	if err = s.e.checkNotManaged(ctx, s.t, uid); err != nil {
		return res, err
	}
	state, err := s.readUser(ctx, uid)
	if err != nil {
		return res, preReadFailure(err)
	}
	if state.system || state.admin {
		return res, refuse(api.CodePrivilegedUser, true)
	}
	// The id is the guard read's: a bucket recreated under the same name since then is not linked by mistake.
	link := admin.BucketLinkInput{Bucket: name, BucketID: g.bucket.ID, UID: uid}
	err = s.call(ctx, func(c context.Context, a *admin.API) error { return a.LinkBucket(c, link) })
	return res, err
}

func opBucketRemove(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	name := args[api.ArgBucket]
	g, err := s.guardBucket(ctx, name)
	res := api.Result{Before: g.stats}
	if err != nil {
		return res, err
	}
	purge := args[api.ArgPurgeObjects] == "true"
	countKnown, sizeKnown := g.knownUsage()
	if !countKnown || purge && !sizeKnown {
		return res, &Error{Code: api.CodeInvalidResponse, PreRead: true}
	}
	if !purge && g.objects() > 0 {
		return res, refuse(api.CodeBucketNotEmpty, true)
	}
	// The bound limits how much one action destroys, not how long it takes: RGW purges inside the DELETE and goes on
	// after the client gave up (docs/specs/object-buckets.md, D4).
	if purge && (g.objects() > api.PurgeBound || g.stats.SizeActualBytes > api.PurgeBoundBytes) {
		return res, refuse(api.CodeBucketTooLarge, true)
	}
	// A bucket that does not say whether it has object lock is treated as locked.
	if lock, known := objectLock(g.raw); purge && (lock || !known) {
		return res, refuse(api.CodeBucketLocked, true)
	}
	// The one request that may purge objects gets its own bound, as the call and as the wait for the header.
	rs := s.fork()
	rs.bounds.call, rs.bounds.header = removeBoundOf(s), removeBoundOf(s)
	rs.connect()
	err = rs.call(ctx, func(c context.Context, a *admin.API) error {
		return a.RemoveBucket(c, admin.Bucket{Bucket: name, PurgeObject: &purge})
	})
	if mayHaveRemoved(err) {
		res.After = s.settleRead(ctx, name, g, rs.gc.status != 0)
	}
	return res, err
}

// mayHaveRemoved reports whether a failed removal left an outcome that may have removed objects: no answer after the
// request was written, a gateway error or an unreadable answer. The refusals before the write are not.
func mayHaveRemoved(err error) bool {
	var e *Error
	if !errors.As(err, &e) {
		return false
	}
	return e.Code == api.CodeTimeout || e.Code == api.CodeGatewayError || e.Code == api.CodeInvalidResponse
}

// settleRead reads the bucket once more after a removal that gave no outcome, on the guard read's session and
// bounds. A read that fails says nothing (nil): the API then leaves the outcome unknown. The bucket's id never
// leaves the agent, only whether it is the instance the guard read saw.
func (s *session) settleRead(ctx context.Context, name string, before guard, answered bool) *api.RemovalRead {
	after, err := s.readBucket(ctx, name)
	if err != nil {
		if code, ok := CodeOf(err); ok && code == api.CodeNoSuchBucket {
			return &api.RemovalRead{Answered: answered}
		}
		return nil
	}
	if after.bucket.ID == "" {
		return nil
	}
	if count, size := after.knownUsage(); !count || !size {
		return nil
	}
	return &api.RemovalRead{Answered: answered, Present: true, SameInstance: after.bucket.ID == before.bucket.ID,
		Objects: after.stats.Objects, SizeActualBytes: after.stats.SizeActualBytes}
}

func removeBoundOf(s *session) time.Duration {
	if s.e.timeouts.remove > 0 {
		return s.e.timeouts.remove
	}
	return removeTimeout
}

// ---- the rate limit ----

// wireRateLimit is the one member of RGW's answer the executor reads: the bucket's limits. Any other member
// (the user, anonymous or global limits, the list and delete limits) is not decoded.
type wireRateLimit struct {
	MaxReadOps    flexInt  `json:"max_read_ops"`
	MaxWriteOps   flexInt  `json:"max_write_ops"`
	MaxReadBytes  flexInt  `json:"max_read_bytes"`
	MaxWriteBytes flexInt  `json:"max_write_bytes"`
	Enabled       flexBool `json:"enabled"`
}

func (w wireRateLimit) project() *api.RateLimit {
	return &api.RateLimit{Enabled: bool(w.Enabled), MaxReadOps: nonNegative(int64(w.MaxReadOps)), MaxWriteOps: nonNegative(int64(w.MaxWriteOps)),
		MaxReadBytes: nonNegative(int64(w.MaxReadBytes)), MaxWriteBytes: nonNegative(int64(w.MaxWriteBytes))}
}

func nonNegative(n int64) int64 {
	if n < 0 {
		return 0
	}
	return n
}

// readRateLimit reads the rate limit of one bucket: GET /admin/ratelimit?ratelimit-scope=bucket&bucket=<b>.
func (s *session) readRateLimit(ctx context.Context, name string) (*api.RateLimit, error) {
	body, err := s.signed(ctx, http.MethodGet, pathRateLimit, url.Values{"ratelimit-scope": {"bucket"}, "bucket": {name}})
	if err != nil {
		return nil, signedFailure(err, s.mutation)
	}
	var w wireRateLimit
	if decodeMember(body, "bucket_ratelimit", &w) != nil {
		return nil, refuse(api.CodeInvalidResponse, s.mutation)
	}
	return w.project(), nil
}

// signedFailure turns a too-large answer into an unreadable one and keeps every refusal.
func signedFailure(err error, mutation bool) error {
	if errors.Is(err, errSignedTooLarge) {
		return refuse(api.CodeInvalidResponse, mutation)
	}
	return err
}

func opBucketRateLimitGet(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	limit, err := s.readRateLimit(ctx, args[api.ArgBucket])
	if err != nil {
		return api.Result{}, err
	}
	return api.Result{RateLimit: limit}, nil
}

func opBucketRateLimitSet(ctx context.Context, s *session, args map[string]string) (api.Result, error) {
	name := args[api.ArgBucket]
	g, err := s.guardBucket(ctx, name)
	res := api.Result{Before: g.stats}
	if err != nil {
		return res, err
	}
	// The values before the write, for the audit; a read that fails stops the write before it is sent.
	before, err := s.readRateLimit(ctx, name)
	if err != nil {
		return res, preReadFailure(err)
	}
	res.RateLimitBefore = before
	// Only the bucket scope: the request carries no uid, tenant, global scope or list and delete limit.
	_, err = s.signed(ctx, http.MethodPost, pathRateLimit, url.Values{
		"ratelimit-scope": {"bucket"}, "bucket": {name},
		"max-read-ops": {args[api.ArgMaxReadOps]}, "max-write-ops": {args[api.ArgMaxWriteOps]},
		"max-read-bytes": {args[api.ArgMaxReadBytes]}, "max-write-bytes": {args[api.ArgMaxWriteBytes]},
		"enabled": {args[api.ArgEnabled]},
	})
	return res, signedFailure(err, true)
}
