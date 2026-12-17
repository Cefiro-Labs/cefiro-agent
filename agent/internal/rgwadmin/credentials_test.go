package rgwadmin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// TestRGWExecutorReadsOnlyTheDerivedSecret: criterion 9. Whatever the store,
// the one Secret get is the derived name in the agent's namespace.
func TestRGWExecutorReadsOnlyTheDerivedSecret(t *testing.T) {
	e := newEnv(t)
	for _, op := range api.Operations {
		_, _, _ = e.exec1(op, "alice")
	}
	require.NotEmpty(t, e.kube.secretGets)
	want := testAgentNS + "/rook-ceph-object-user-my-store-my-store-cefiro-admin"
	for _, got := range e.kube.secretGets {
		assert.Equal(t, want, got)
	}

	// A store name the rule refuses never reaches the Kubernetes API.
	e2 := newEnv(t)
	_, _, err := e2.exec.Execute(context.Background(), testStoreNS, api.OpUserInfo, baseArgs("uid", "alice", "store", "Not_A_Label"))
	wantCode(t, err, api.CodeInvalidArguments)
	assert.Empty(t, e2.kube.secretGets)

	// The agent's own credentials Secret is not the derived name, so it is never read.
	assert.NotContains(t, strings.Join(e.kube.secretGets, " "), "credentials")

	// The rule is asked before the get, not after it: an executor that does not
	// know its namespace refuses without a Secret get even when its admin user
	// check passes (a user stored without a namespace stands in for it).
	e3 := newEnv(t, func(e *env, c *Config) {
		c.AgentNamespace = ""
		user := adminUserObject(testStore, testStoreNS)
		user.SetNamespace("")
		e.kube.objects["CephObjectStoreUser"] = []unstructured.Unstructured{user}
	})
	_, _, err = e3.exec.Execute(context.Background(), testStoreNS, api.OpUserInfo, baseArgs("uid", "alice"))
	wantCode(t, err, api.CodeAdminUserMismatch)
	assert.Empty(t, e3.kube.secretGets, "a read the rule refuses is never sent")
}

// TestRGWExecutorChecksTheAdminUserBeforeItsSecret: criterion 10.
func TestRGWExecutorChecksTheAdminUserBeforeItsSecret(t *testing.T) {
	cases := map[string]struct {
		mutate func(*env)
		want   api.Code
		secret bool // whether the Secret may have been read
	}{
		"admin user missing": {func(e *env) { e.kube.objects["CephObjectStoreUser"] = nil }, api.CodeCredentialsUnavailable, false},
		"admin user of another store": {func(e *env) {
			e.kube.objects["CephObjectStoreUser"] = []unstructured.Unstructured{adminUserObject("other-store", testStoreNS)}
		}, api.CodeAdminUserMismatch, false},
		"admin user of another cluster namespace": {func(e *env) {
			e.kube.objects["CephObjectStoreUser"] = []unstructured.Unstructured{adminUserObject(testStore, "elsewhere")}
		}, api.CodeAdminUserMismatch, false},
		"user list fails": {func(e *env) { e.kube.listErr["CephObjectStoreUser"] = errors.New("boom") }, api.CodeCredentialsUnavailable, false},
		"secret missing":  {func(e *env) { e.kube.secrets = map[string]map[string][]byte{} }, api.CodeCredentialsUnavailable, true},
		"secret forbidden": {func(e *env) {
			e.kube.secretError = errors.New("secrets is forbidden")
		}, api.CodeCredentialsUnavailable, true},
		"empty access key": {func(e *env) {
			e.kube.secrets[testAgentNS+"/"+api.AdminSecretName(testStore)] = map[string][]byte{"AccessKey": nil, "SecretKey": []byte("x")}
		}, api.CodeCredentialsUnavailable, true},
		"empty secret key": {func(e *env) {
			e.kube.secrets[testAgentNS+"/"+api.AdminSecretName(testStore)] = map[string][]byte{"AccessKey": []byte("x")}
		}, api.CodeCredentialsUnavailable, true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			tc.mutate(e)
			_, err := e.run(api.OpUserInfo, "uid", "alice")
			wantCode(t, err, tc.want)
			assert.True(t, err.(*Error).MutationNotStarted())
			assert.Empty(t, e.rgw.seen(), "nothing reached the gateway")
			if !tc.secret {
				assert.Empty(t, e.kube.secretGets)
			}
		})
	}
	t.Run("the Secret's Endpoint key is never dialed", func(t *testing.T) {
		e := newEnv(t)
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		require.NoError(t, err)
		for _, addr := range e.dialed {
			assert.NotContains(t, addr, "elsewhere")
		}
	})
}

// TestRGWCredentialsNeverLeaveTheOperation: criterion 12, over every operation
// and outcome with canary secrets: no result, error or status holds the admin
// signing key, and the executor holds none between operations.
func TestRGWCredentialsNeverLeaveTheOperation(t *testing.T) {
	logs := captureLogs(t)
	e := newEnv(t)
	e.rgw.add(&fakeUser{ID: "bob", Display: "Bob", MaxBuckets: 5, Keys: [][2]string{{"BOBACCESSKEY00000001", canaryPrefix + "BOB"}}, Subusers: map[string]string{"bob:swift": "read-write"}})
	e.rgw.add(&fakeUser{ID: "sys", System: true})
	failing := map[string]func(*env){
		"success":         func(*env) {},
		"gateway refused": func(e *env) { e.rgw.override = func(*http.Request) (int, string) { return gwErr(403, "AccessDenied") } },
		"server error": func(e *env) {
			e.rgw.override = func(*http.Request) (int, string) { return 500, "<html>" + adminSecret + "</html>" }
		},
		"garbage 200": func(e *env) {
			e.rgw.override = func(*http.Request) (int, string) { return 200, "{" + adminSecret }
		},
	}
	for outcome, setup := range failing {
		for _, op := range api.Operations {
			t.Run(outcome+"/"+op, func(t *testing.T) {
				env := newEnv(t)
				env.rgw.users = e.rgw.users
				setup(env)
				args := argsFor(op, "bob")
				if args["access_key"] != "" {
					args["access_key"] = "BOBACCESSKEY00000001"
				}
				out, status, err := env.exec.Execute(context.Background(), testStoreNS, op, args)
				text := out + status
				if err != nil {
					text += err.Error() + fmtErr(err)
				}
				assert.NotContains(t, text, adminSecret)
				assert.NotContains(t, text, adminAccess)
			})
		}
	}
	// No log line of any outcome holds it either: the gateway's garbage answer
	// above embeds the signing key, which go-ceph's decode error quotes.
	assert.NotContains(t, logs.String(), adminSecret)
	assert.NotContains(t, logs.String(), adminAccess)
	// Nothing is cached: the credentials are read again for every operation.
	e2 := newEnv(t)
	for i := 0; i < 3; i++ {
		_, err := e2.run(api.OpUserInfo, "uid", "alice")
		require.NoError(t, err)
	}
	assert.Len(t, e2.kube.secretGets, 3)
}

func fmtErr(err error) string { return fmt.Sprintf("%v %+v %#v", err, err, err) }

// lockedBuffer collects log output written from several goroutines.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureLogs sends the default slog logger, and through it the log package,
// to a buffer for the test, at every level, and restores both afterwards.
func captureLogs(t *testing.T) *lockedBuffer {
	t.Helper()
	out := &lockedBuffer{}
	prevWriter, prevFlags, prev := log.Writer(), log.Flags(), slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() {
		slog.SetDefault(prev)
		log.SetOutput(prevWriter)
		log.SetFlags(prevFlags)
	})
	return out
}
