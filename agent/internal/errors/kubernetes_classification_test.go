package errors

import (
	"crypto/x509"
	"fmt"
	"io"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Spec: docs/specs/agent-connection.md, error classification. A Kubernetes API
// answer is classified by its status: an API server that is overloaded,
// restarting or behind a failing proxy is an outage the pre-flight retries;
// 401/403 mean the ServiceAccount is wrong and a retry cannot fix it.
func TestKubernetesStatusErrorsAreClassifiedByCode(t *testing.T) {
	gr := schema.GroupResource{Group: "authorization.k8s.io", Resource: "selfsubjectaccessreviews"}
	for _, tc := range []struct {
		name      string
		err       error
		transient bool
	}{
		{"503", apierrors.NewServiceUnavailable("apiserver is shutting down"), true},
		{"500", apierrors.NewInternalError(fmt.Errorf("etcdserver: leader changed")), true},
		{"502", apierrors.NewGenericServerResponse(502, "post", gr, "", "bad gateway", 0, true), true},
		{"504", apierrors.NewTimeoutError("request did not complete", 1), true},
		{"server timeout", apierrors.NewServerTimeout(gr, "create", 1), true},
		{"429", apierrors.NewTooManyRequests("slow down", 1), true},
		{"401", apierrors.NewUnauthorized("token expired"), false},
		{"403", apierrors.NewForbidden(gr, "", fmt.Errorf("no access")), false},
		{"403 that mentions unavailable", apierrors.NewForbidden(gr, "", fmt.Errorf("service unavailable")), false},
		{"404", apierrors.NewNotFound(gr, "x"), false},
		{"400", apierrors.NewBadRequest("bad"), false},
		{"bare 507", &apierrors.StatusError{ErrStatus: metav1.Status{Code: 507}}, true},
		{"bare 418", &apierrors.StatusError{ErrStatus: metav1.Status{Code: 418, Message: "unavailable teapot"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// As the pre-flight checker wraps it.
			for _, err := range []error{
				tc.err,
				fmt.Errorf("kubernetes rbac check failed: %w", tc.err),
				fmt.Errorf("checker rbac_permission: kubernetes rbac check failed: %w", tc.err),
				fmt.Errorf("checker k8s_server_version: kubernetes api check failed: %w", tc.err),
			} {
				require.Equal(t, tc.transient, IsTransient(err), "%v", err)
			}
		})
	}
}

// The text fallback checks permanent patterns before transient ones, and EOF
// only counts as io.EOF/io.ErrUnexpectedEOF in the chain: a host name that
// contains "eof", "timeout" or "unavailable" must not turn a certificate
// failure into a retry.
func TestTextFallbackPrefersPermanentAndTypedEOF(t *testing.T) {
	cert := fmt.Errorf("Get \"https://geoffrey.example/health\": tls: failed to verify certificate: x509: certificate signed by unknown authority")
	for _, tc := range []struct {
		name      string
		err       error
		transient bool
	}{
		{"x509 with eof in host", cert, false},
		{"x509 with unavailable host", fmt.Errorf("could not connect to unavailable.example: x509: certificate has expired"), false},
		{"typed x509", &url.Error{Op: "Get", URL: "https://timeout.example", Err: x509.UnknownAuthorityError{}}, false},
		{"eof only in text", fmt.Errorf("unexpected response from geoffrey"), false},
		{"io.EOF", &url.Error{Op: "Post", URL: "https://api.example/oauth2/token", Err: io.EOF}, true},
		{"io.ErrUnexpectedEOF", fmt.Errorf("read: %w", io.ErrUnexpectedEOF), true},
		{"tls handshake timeout stays transient", fmt.Errorf("net/http: TLS handshake timeout"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.transient, IsTransient(tc.err), "%v", tc.err)
		})
	}
}

type permanentFailure struct{ permanent bool }

func (p permanentFailure) Error() string   { return "context deadline exceeded" }
func (p permanentFailure) Timeout() bool   { return true }
func (p permanentFailure) Permanent() bool { return p.permanent }

// An error that knows retrying cannot repair it (grpcutil reports a TLS or
// certificate failure behind a dial timeout this way) is not transient, even
// though it also looks like a timeout.
func TestSelfDeclaredPermanentFailuresStop(t *testing.T) {
	require.False(t, IsTransient(fmt.Errorf("connect: %w", permanentFailure{permanent: true})))
	require.True(t, IsTransient(fmt.Errorf("connect: %w", permanentFailure{permanent: false})))
}
