package rgwadmin

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/ceph/go-ceph/rgw/admin"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// Requests go-ceph cannot make for the executor (no realm call, its rate limit calls only behind the ceph_preview
// tag, its bucket list unbounded) are signed here the way go-ceph signs its own (AWS Signature V4, service s3,
// region default, unsigned payload) and sent through the same bounded transport. The paths below are the whole
// set: an operation may send only the (method, path) pairs listed for it.
const (
	signingService = "s3"
	signingRegion  = "default"
	unsignedBody   = "UNSIGNED-PAYLOAD"

	pathRealm          = "/admin/realm"
	pathRealmPeriod    = "/admin/realm/period"
	pathMetadataBucket = "/admin/metadata/bucket"
	pathRateLimit      = "/admin/ratelimit"

	// signedBodyBytes bounds one signed answer.
	signedBodyBytes = 1 << 20
)

// errSignedTooLarge marks an answer above signedBodyBytes; it is never classified as a refusal.
var errSignedTooLarge = errors.New("signed answer too large")

// errMultisiteTooLarge is the multisite read's name for it.
var errMultisiteTooLarge = errSignedTooLarge

type signedRequest struct{ method, path string }

// signedAllowed is the closed list of signed requests of each operation. The multisite read never reaches
// /admin/config (the zone's system key) or a user path; the bucket operations reach one metadata list and the
// bucket rate limit, never the user, anonymous or global scope paths (those are the same path with another scope
// parameter, which no caller sets).
var signedAllowed = map[string][]signedRequest{
	api.OpMultisiteGet:       {{http.MethodGet, pathRealm}, {http.MethodGet, pathRealmPeriod}},
	api.OpBucketList:         {{http.MethodGet, pathMetadataBucket}},
	api.OpBucketRateLimitGet: {{http.MethodGet, pathRateLimit}},
	api.OpBucketRateLimitSet: {{http.MethodGet, pathRateLimit}, {http.MethodPost, pathRateLimit}},
}

func signedPermitted(op, method, path string) bool {
	for _, r := range signedAllowed[op] {
		if r.method == method && r.path == path {
			return true
		}
	}
	return false
}

// rawGet sends one signed GET of an allowed path.
func (s *session) rawGet(ctx context.Context, path string, query url.Values) ([]byte, error) {
	return s.signed(ctx, http.MethodGet, path, query)
}

// signed sends one signed request of an allowed (method, path) of the session's operation and returns the answer.
// A status of 300 or more is a gatewayStatusError for the classifier; an answer above the bound is
// errSignedTooLarge. The request has no body.
func (s *session) signed(ctx context.Context, method, path string, query url.Values) ([]byte, error) {
	if !signedPermitted(s.op, method, path) {
		return nil, refuse(api.CodeInvalidArguments, s.mutation)
	}
	query.Set("format", "json")
	var body []byte
	err := s.call(ctx, func(c context.Context, _ *admin.API) error {
		req, err := http.NewRequestWithContext(c, method, s.t.url()+path+"?"+query.Encode(), nil)
		if err != nil {
			return err
		}
		creds := aws.Credentials{AccessKeyID: s.creds.accessKey, SecretAccessKey: s.creds.secretKey}
		if err = v4.NewSigner().SignHTTP(c, creds, req, unsignedBody, signingService, signingRegion, time.Now()); err != nil {
			return err
		}
		resp, err := s.gc.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		if resp.StatusCode >= 300 {
			return statusErrorOf(buf)
		}
		body = buf
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(body) > signedBodyBytes {
		return nil, errSignedTooLarge
	}
	return body, nil
}
