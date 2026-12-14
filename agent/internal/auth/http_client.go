package auth

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"golang.org/x/oauth2"
)

func newTokenHTTPClient() *http.Client {
	return &http.Client{
		Timeout:       30 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// Keep the original error for retry classification, but never print a provider
// body, description or URI in logs propagated by the token manager.
type tokenEndpointError struct {
	cause error
	code  int
}

func (e *tokenEndpointError) Error() string {
	return fmt.Sprintf("OAuth token endpoint returned HTTP %d", e.code)
}
func (e *tokenEndpointError) Unwrap() error { return e.cause }

// A transport failure is a *url.Error, whose message repeats the token URL.
// The classifier's text fallback reads the whole message, and a host word
// such as "certificate" turned a refused connection into a permanent stop, so
// the error keeps only the cause and the caller logs the URL as a field.
func safeTokenError(err error) error {
	var retrieve *oauth2.RetrieveError
	if errors.As(err, &retrieve) {
		code := 0
		if retrieve.Response != nil {
			code = retrieve.Response.StatusCode
		}
		return &tokenEndpointError{cause: err, code: code}
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}
