package errors

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

// Spec: docs/specs/agent-connection.md, error classification invariants.
//   - Unauthenticated and PermissionDenied are never transient, whatever the
//     message says and whatever else the error wraps.
//   - A classified gRPC code or HTTP status decides; the message text never
//     overrides it.
func FuzzIsTransientTypedCodesWinOverText(f *testing.F) {
	for _, seed := range []string{"", "unavailable", "connection refused", "timeout", "unauthorized", "rate limit", "eof", "certificate"} {
		f.Add(seed, seed, 503)
	}
	f.Add("rpc error: code = Unavailable", "too many requests", 401)
	f.Add("no such host", "deadline exceeded", 429)
	f.Fuzz(func(t *testing.T, message, prefix string, httpCode int) {
		wraps := func(err error) []error {
			return []error{
				err,
				fmt.Errorf("%s: %w", prefix, err),
				// As the pre-flight checker wraps it.
				fmt.Errorf("checker o: %s: %w", prefix, err),
			}
		}
		for _, code := range []codes.Code{codes.Unauthenticated, codes.PermissionDenied} {
			denial := status.Error(code, message)
			candidates := append(wraps(denial),
				errors.Join(denial, errors.New(prefix)),
				errors.Join(&net.OpError{Op: "dial", Err: timeoutError{}}, denial),
				errors.Join(&net.DNSError{Err: "no such host", IsNotFound: true}, denial),
				errors.Join(&HTTPStatusError{StatusCode: 503}, denial),
				errors.Join(context.DeadlineExceeded, denial),
			)
			for _, err := range candidates {
				if IsTransient(err) {
					t.Fatalf("%v classified transient: %v", code, err)
				}
			}
		}
		for code, want := range map[codes.Code]bool{
			codes.Unavailable:       true,
			codes.DeadlineExceeded:  true,
			codes.ResourceExhausted: true,
			codes.InvalidArgument:   false,
		} {
			for _, err := range wraps(status.Error(code, message)) {
				if IsTransient(err) != want {
					t.Fatalf("%v with text %q/%q: got %t, want %t", code, prefix, message, !want, want)
				}
			}
		}
		want := httpCode == 429 || httpCode >= 500 && httpCode <= 599
		for _, err := range wraps(&HTTPStatusError{StatusCode: httpCode}) {
			if IsTransient(fmt.Errorf("%s %w", message, err)) != want {
				t.Fatalf("HTTP %d with text %q: got %t, want %t", httpCode, message, !want, want)
			}
		}
	})
}

// A name-resolution failure while fetching the token at startup retries
// instead of ending the process. This is the exact chain the preflight builds:
// checker "get_token" > "api token check failed" > "error renewing token" >
// *url.Error > *net.OpError > *net.DNSError.
func TestStartupDNSFailureIsRetried(t *testing.T) {
	for _, dns := range []*net.DNSError{
		{Err: "no such host", Name: "api.cefiro.example", IsNotFound: true},
		{Err: "server misbehaving", Name: "ory-hydra", IsTemporary: true},
	} {
		chain := &url.Error{Op: "Post", URL: "https://api.cefiro.example/oauth2/token",
			Err: &net.OpError{Op: "dial", Net: "tcp", Err: dns}}
		err := fmt.Errorf("checker get_token: api token check failed: %w", fmt.Errorf("error renewing token: %w", chain))
		if !IsTransient(err) {
			t.Fatalf("DNS failure %q must be retried: %v", dns.Err, err)
		}
	}
}
