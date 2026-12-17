package rgwadmin

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// onlyWrites answers the mutation request and leaves the guard's read alone.
func onlyWrites(status int, body string) func(*http.Request) (int, string) {
	return func(r *http.Request) (int, string) {
		if r.Method == http.MethodGet {
			return 0, ""
		}
		return status, body
	}
}

// TestRGWErrorsAreCodesNeverResponseText: criterion 19. A decode failure on a
// body holding a canary secret returns the fixed text of its code.
func TestRGWErrorsAreCodesNeverResponseText(t *testing.T) {
	bodies := map[string]string{
		"a body that is not JSON":      "<html>" + canaryPrefix + "BODY</html>",
		"a truncated document":         `{"user_id":"alice","keys":[{"secret_key":"` + canaryPrefix + `TRUNC`,
		"a document of the wrong type": `{"keys":"` + canaryPrefix + `WRONG"}`,
	}
	for name, body := range bodies {
		for _, op := range []string{api.OpUserInfo, api.OpUserList, api.OpKeyCreate, api.OpUserCreate} {
			t.Run(name+"/"+op, func(t *testing.T) {
				e := newEnv(t)
				switch op {
				case api.OpUserCreate, api.OpKeyCreate:
					e.rgw.override = onlyWrites(200, body)
				default:
					e.rgw.override = func(*http.Request) (int, string) { return 200, body }
				}
				args := argsKV(op)
				if op == api.OpUserCreate {
					args = []string{"uid", "newuser", "display_name", "New"}
				}
				out, status, err := e.exec.Execute(t.Context(), testStoreNS, op, baseArgs(args...))
				require.Error(t, err)
				assert.Empty(t, out)
				code, _ := CodeOf(err)
				assert.Equal(t, api.Status(code), status)
				assert.Equal(t, api.Text(code, !api.IsReadOnly(op)), err.Error(), "the fixed text of the code")
				assert.NotContains(t, err.Error(), canaryPrefix)
				assert.NotContains(t, err.Error(), "http")
				assert.NotContains(t, err.Error(), "127.0.0.1")
			})
		}
	}
}

// TestRGWRefusalsMapToNotStartedOrUnknown: criterion 20.
func TestRGWRefusalsMapToNotStartedOrUnknown(t *testing.T) {
	type tc struct {
		op      string
		kv      []string
		status  int
		body    string
		want    api.Code
		started bool // the outcome is unknown
	}
	status := func(code string) string { _, b := gwErr(0, code); return b }
	cases := map[string]tc{
		"NoSuchUser":                    {api.OpUserQuotaGet, []string{"uid", "alice"}, 404, status("NoSuchUser"), api.CodeNoSuchUser, false},
		"NoSuchBucket":                  {api.OpBucketStats, []string{"bucket", "photos"}, 404, status("NoSuchBucket"), api.CodeNoSuchBucket, false},
		"NoSuchBucketTraffic":           {api.OpBucketTraffic, []string{"bucket", "photos"}, 404, status("NoSuchBucket"), api.CodeNoSuchBucket, false},
		"NoSuchKey":                     {api.OpKeyRemove, []string{"uid", "alice", "access_key", "ALICEACCESSKEY0000001"}, 404, status("NoSuchKey"), api.CodeNoSuchKey, false},
		"NoSuchSubUser":                 {api.OpSubuserModify, []string{"uid", "alice", "subuser", "x", "access", "full"}, 404, status("NoSuchSubUser"), api.CodeNoSuchSubuser, false},
		"UserAlreadyExists":             {api.OpUserCreate, []string{"uid", "zed", "display_name", "Z"}, 409, status("UserAlreadyExists"), api.CodeUserExists, false},
		"EmailExists":                   {api.OpUserModify, []string{"uid", "alice", "email", "a@b.c"}, 409, status("EmailExists"), api.CodeEmailExists, false},
		"KeyExists":                     {api.OpKeyCreate, []string{"uid", "alice"}, 409, status("KeyExists"), api.CodeKeyExists, false},
		"SubuserExists":                 {api.OpSubuserCreate, []string{"uid", "alice", "subuser", "x", "access", "full"}, 409, status("SubuserExists"), api.CodeSubuserExists, false},
		"BucketAlreadyExists":           {api.OpUserRemove, []string{"uid", "alice"}, 409, status("BucketAlreadyExists"), api.CodeUserOwnsBuckets, false},
		"InvalidArgument":               {api.OpUserModify, []string{"uid", "alice", "op_mask", "read"}, 400, status("InvalidArgument"), api.CodeInvalidRequest, false},
		"InvalidAccess":                 {api.OpSubuserCreate, []string{"uid", "alice", "subuser", "x", "access", "full"}, 400, status("InvalidAccess"), api.CodeInvalidRequest, false},
		"InvalidCapability":             {api.OpUserModify, []string{"uid", "alice", "suspended", "true"}, 400, status("InvalidCapability"), api.CodeInvalidRequest, false},
		"InvalidKeyType":                {api.OpKeyCreate, []string{"uid", "alice"}, 400, status("InvalidKeyType"), api.CodeInvalidRequest, false},
		"InvalidSecretKey":              {api.OpKeyCreate, []string{"uid", "alice"}, 400, status("InvalidSecretKey"), api.CodeInvalidRequest, false},
		"InvalidAccessKey":              {api.OpKeyRemove, []string{"uid", "alice", "access_key", "ALICEACCESSKEY0000001"}, 400, status("InvalidAccessKey"), api.CodeInvalidRequest, false},
		"AccessDenied":                  {api.OpUserQuotaGet, []string{"uid", "alice"}, 403, status("AccessDenied"), api.CodeAdminRefused, false},
		"SignatureDoesNotMatch":         {api.OpUserQuotaGet, []string{"uid", "alice"}, 403, status("SignatureDoesNotMatch"), api.CodeAdminRefused, false},
		"InvalidAccessKeyId":            {api.OpUserQuotaGet, []string{"uid", "alice"}, 403, status("InvalidAccessKeyId"), api.CodeAdminRefused, false},
		"a 5xx":                         {api.OpKeyCreate, []string{"uid", "alice"}, 503, status("ServiceUnavailable"), api.CodeGatewayError, true},
		"InternalError":                 {api.OpUserRemove, []string{"uid", "alice"}, 500, status("InternalError"), api.CodeGatewayError, true},
		"an unknown code":               {api.OpUserCreate, []string{"uid", "zed", "display_name", "Z"}, 400, status("SomethingNew"), api.CodeGatewayError, true},
		"BucketAlreadyExists elsewhere": {api.OpKeyCreate, []string{"uid", "alice"}, 409, status("BucketAlreadyExists"), api.CodeGatewayError, true},
		"a 2xx that does not decode":    {api.OpUserModify, []string{"uid", "alice", "suspended", "true"}, 200, "not json", api.CodeInvalidResponse, true},
		"an HTML 4xx":                   {api.OpUserModify, []string{"uid", "alice", "suspended", "true"}, 404, "<html>nope</html>", api.CodeGatewayError, true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			if api.IsReadOnly(c.op) {
				e.rgw.override = func(*http.Request) (int, string) { return c.status, c.body }
			} else {
				e.rgw.override = onlyWrites(c.status, c.body)
			}
			_, err := e.run(c.op, c.kv...)
			wantCode(t, err, c.want)
			assert.Equal(t, !c.started, err.(*Error).MutationNotStarted(), "not started only when the gateway changed nothing")
			assert.Equal(t, api.NotStarted(c.want), err.(*Error).MutationNotStarted())
		})
	}
	t.Run("a mutation's gateway refusal after the request was written is never reported as not started when unknown", func(t *testing.T) {
		for _, code := range []api.Code{api.CodeTimeout, api.CodeGatewayError, api.CodeInvalidResponse, api.CodeKeyUnidentified} {
			assert.False(t, api.NotStarted(code), code)
		}
		assert.True(t, strings.Contains(api.Text(api.CodeTimeout, false), "retry"))
	})
}
