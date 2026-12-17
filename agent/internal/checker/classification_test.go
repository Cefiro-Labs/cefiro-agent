package checker

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"

	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

func rbacChecker(answer func(*authorizationv1.SelfSubjectAccessReview) error) *Checker {
	return New(slog.New(slog.NewTextHandler(io.Discard, nil)), &fakeK8sClient{a: ssarClient(answer).AuthorizationV1()}, &fakeTM{}, config.APIConfig{}, declaredAccess()...)
}

// Spec: docs/specs/agent-connection.md, error classification. A
// SelfSubjectAccessReview that could not be performed is a network failure
// classified by its cause (503 retries, 403 stops); a review that answered
// "denied" is a permanent RBAC failure whatever its reason text says.
func TestRBACCheckSeparatesTransportFromDenial(t *testing.T) {
	t.Run("incomplete evaluation retries and a definitive decision stands", func(t *testing.T) {
		for _, tc := range []struct{ allow, deny, transient bool }{{false, false, true}, {false, true, false}, {true, false, false}} {
			err := rbacChecker(func(s *authorizationv1.SelfSubjectAccessReview) error {
				s.Status = authorizationv1.SubjectAccessReviewStatus{Allowed: tc.allow, Denied: tc.deny, EvaluationError: "one authorizer did not answer"}
				return nil
			}).checkRbacPermissions(t.Context())
			if tc.allow {
				require.NoError(t, err)
				continue
			}
			require.Error(t, err)
			require.Equal(t, tc.transient, agenterrors.IsTransient(err))
		}
	})
	refused := &url.Error{Op: "Post", URL: "https://10.43.0.1:443/apis/authorization.k8s.io/v1/selfsubjectaccessreviews",
		Err: &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}}
	for _, tc := range []struct {
		name      string
		answer    func(*authorizationv1.SelfSubjectAccessReview) error
		transient bool
		denied    bool
	}{
		{"apiserver 503", failWith(apierrors.NewServiceUnavailable("shutting down")), true, false},
		{"apiserver 500", failWith(apierrors.NewInternalError(errors.New("etcd leader changed"))), true, false},
		{"connection refused", failWith(refused), true, false},
		{"review forbidden", failWith(apierrors.NewForbidden(authorizationv1.Resource("selfsubjectaccessreviews"), "", errors.New("no"))), false, false},
		{"denied", denyWith(""), false, true},
		{"denied with transient-looking reason", denyWith("webhook timeout; authorizer unavailable"), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := rbacChecker(tc.answer).checkRbacPermissions(t.Context())
			require.Error(t, err)
			require.Equal(t, tc.transient, agenterrors.IsTransient(err), "%v", err)
			var denied *permissionDeniedError
			require.Equal(t, tc.denied, errors.As(err, &denied), "%v", err)
			require.True(t, strings.HasPrefix(err.Error(), "checker rbac_permission: kubernetes rbac check failed: "), "%v", err)
		})
	}
}

// The API URL is logged, not embedded in the classified error: a host name
// containing "eof", "timeout" or "unavailable" made a certificate failure look
// transient to the text fallback.
func TestAPIConnectivityErrorKeepsTheURLOutOfClassification(t *testing.T) {
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer ts.Close()
	host, portStr, err := net.SplitHostPort(ts.Listener.Addr().String())
	require.NoError(t, err)
	port, err := strconv.Atoi(portStr)
	require.NoError(t, err)
	c := New(slog.New(slog.NewTextHandler(io.Discard, nil)), &fakeK8sClient{}, &fakeTM{token: "t"},
		config.APIConfig{Host: host, HTTP: config.HTTPConfig{Port: port, Scheme: "https"}})

	err = c.checkAPIConnectivity(t.Context())
	require.Error(t, err)
	require.NotContains(t, err.Error(), ts.URL, "the URL belongs in the log, not the error")
	require.Contains(t, err.Error(), "x509")
	require.False(t, agenterrors.IsTransient(err), "%v", err)
}
