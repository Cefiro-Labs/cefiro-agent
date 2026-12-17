package rgwadmin

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

func TestUnreadablePrivilegeFlagsRefuseAWrite(t *testing.T) {
	for _, body := range []string{`{"user_id":"regular"}`, `{"user_id":"regular","system":false,"admin":null}`, `{"user_id":"regular","system":"invalid","admin":false}`} {
		e := newEnv(t)
		e.rgw.add(&fakeUser{ID: "regular"})
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.Method == http.MethodGet && r.URL.Query().Get("uid") == "regular" {
				return 200, body
			}
			return 0, ""
		}
		_, _, err := e.exec1(api.OpUserModify, "regular")
		wantCode(t, err, api.CodeInvalidResponse)
		require.True(t, notStarted(err))
		require.Empty(t, e.rgw.writes())
	}
}

var capTypes = []string{"users", "buckets", "metadata", "usage", "zone", "bilog", "mdlog", "datalog", "info", "roles", "user-policy", "amz-cache", "oidc-provider", "ratelimit"}

// TestRGWNeverCreatesCredentialsForPrivilegedUsers: criterion 37.
func TestRGWNeverCreatesCredentialsForPrivilegedUsers(t *testing.T) {
	t.Run("the system and admin flags refuse every mutation", func(t *testing.T) {
		for _, flag := range []string{"system", "admin"} {
			for _, op := range mutations {
				if op == api.OpUserCreate {
					continue // the id exists: user_exists, below
				}
				t.Run(flag+"/"+op, func(t *testing.T) {
					e := newEnv(t)
					e.rgw.add(&fakeUser{ID: "priv", System: flag == "system", Admin: flag == "admin", Subusers: map[string]string{"priv:swift": "read"}})
					_, _, err := e.exec1(op, "priv")
					wantCode(t, err, api.CodePrivilegedUser)
					assert.True(t, err.(*Error).MutationNotStarted())
					assert.Empty(t, e.rgw.writes(), "no write was sent")
				})
			}
		}
	})
	t.Run("a user of an account is never changed: accounts are not addressed", func(t *testing.T) {
		for _, op := range mutations {
			if op == api.OpUserCreate {
				continue
			}
			e := newEnv(t)
			e.rgw.add(&fakeUser{ID: "root", AccountID: "RGW00000000000000001"})
			_, _, err := e.exec1(op, "root")
			wantCode(t, err, api.CodePrivilegedUser)
			assert.Empty(t, e.rgw.writes(), op)
		}
	})
	t.Run("the flags are shown in the reads", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.add(&fakeUser{ID: "sys", System: true})
		e.rgw.add(&fakeUser{ID: "adm", Admin: true})
		res, err := e.run(api.OpUserInfo, "uid", "sys")
		require.NoError(t, err)
		assert.True(t, res.User.System)
		assert.False(t, res.User.Admin)
		res, err = e.run(api.OpUserInfo, "uid", "adm")
		require.NoError(t, err)
		assert.True(t, res.User.Admin)
		list, err := e.run(api.OpUserList)
		require.NoError(t, err)
		flags := map[string][2]bool{}
		for _, u := range list.List.Users {
			flags[u.UserID] = [2]bool{u.System, u.Admin}
		}
		assert.Equal(t, [2]bool{true, false}, flags["sys"])
		assert.Equal(t, [2]bool{false, true}, flags["adm"])
	})
	for _, capType := range capTypes {
		t.Run("cap "+capType, func(t *testing.T) {
			for _, op := range []string{api.OpKeyCreate, api.OpSwiftKeyCreate, api.OpSubuserCreate, api.OpSubuserModify} {
				e := newEnv(t)
				e.rgw.add(&fakeUser{ID: "capped", Caps: []map[string]string{{"type": capType, "perm": "read"}}, Subusers: map[string]string{"capped:swift": "read"}})
				_, _, err := e.exec1(op, "capped")
				wantCode(t, err, api.CodeCappedUser)
				assert.True(t, err.(*Error).MutationNotStarted())
				assert.Empty(t, e.rgw.writes(), op)
			}
			// A change that creates no credential is still allowed on a capped user.
			e := newEnv(t)
			e.rgw.add(&fakeUser{ID: "capped", Caps: []map[string]string{{"type": capType, "perm": "*"}}})
			_, err := e.run(api.OpUserModify, "uid", "capped", "suspended", "true")
			assert.NoError(t, err)
		})
	}
	t.Run("a create over an existing id is refused before it is sent", func(t *testing.T) {
		e := newEnv(t)
		_, err := e.run(api.OpUserCreate, "uid", "alice", "display_name", "Again")
		wantCode(t, err, api.CodeUserExists)
		assert.True(t, err.(*Error).MutationNotStarted())
		assert.Empty(t, e.rgw.writes())
	})
	t.Run("a create over a system user's id is user_exists too", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.add(&fakeUser{ID: "sys", System: true})
		_, err := e.run(api.OpUserCreate, "uid", "sys", "display_name", "S")
		wantCode(t, err, api.CodeUserExists)
		assert.Empty(t, e.rgw.writes())
	})
	t.Run("a mutation of a missing user is no_such_user, not started", func(t *testing.T) {
		for _, op := range mutations {
			if op == api.OpUserCreate {
				continue
			}
			e := newEnv(t)
			_, _, err := e.exec1(op, "ghost")
			wantCode(t, err, api.CodeNoSuchUser)
			assert.True(t, err.(*Error).MutationNotStarted())
			assert.Empty(t, e.rgw.writes(), op)
		}
	})
	t.Run("a create over a missing id is sent", func(t *testing.T) {
		e := newEnv(t)
		_, err := e.run(api.OpUserCreate, "uid", "fresh", "display_name", "Fresh")
		require.NoError(t, err)
		assert.Len(t, e.rgw.writes(), 1)
	})
}
