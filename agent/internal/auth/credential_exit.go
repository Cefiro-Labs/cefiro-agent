package auth

import (
	"errors"
	"fmt"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"golang.org/x/oauth2"
)

// CredentialRejectionExitPolicy says when a streak of consecutive client
// credential rejections is sustained enough to give up: at least MinRejections
// rejections AND at least MinDuration since the first one. Both must hold, so a
// burst of fast retries cannot end the process early and a single slow
// rejection cannot either.
type CredentialRejectionExitPolicy struct {
	MinRejections int
	MinDuration   time.Duration
}

// normalized never yields an unbounded or immediate exit: configuration
// validation refuses values below 1 / 0s, and a hand-built zero policy falls
// back to the configuration's declared defaults instead of exiting on the
// first rejection.
func (p CredentialRejectionExitPolicy) normalized() CredentialRejectionExitPolicy {
	if p.MinRejections < 1 {
		p.MinRejections = config.DefaultCredentialRejectionExitCount
	}
	if p.MinDuration <= 0 {
		p.MinDuration = config.DefaultCredentialRejectionExitAfter
	}
	return p
}

// tokenOutcome classifies one real request to the token endpoint.
type tokenOutcome int

const (
	tokenIssued tokenOutcome = iota
	// tokenClientRejected: the endpoint refused the client credentials.
	tokenClientRejected
	// tokenOtherFailure: transport errors, timeouts, 5xx, 429 and any other
	// failure. Neither counts towards nor resets a rejection streak.
	tokenOtherFailure
)

func classifyTokenOutcome(err error) tokenOutcome {
	switch {
	case err == nil:
		return tokenIssued
	case clientCredentialsRejected(err):
		return tokenClientRejected
	default:
		return tokenOtherFailure
	}
}

// clientCredentialsRejected reports whether the token endpoint answered that
// this client's credentials are not valid: HTTP 401 whose OAuth2 error code
// is "invalid_client" or absent, or "invalid_client" with another 4xx status
// (RFC 6749 §5.2 allows 400). Other 4xx answers (invalid_scope, a 404 token
// path, a 401 with another code…) are configuration problems a restart with
// the same settings cannot repair; they are readiness failures, not a reason
// to exit. An "error" that is not an RFC 6749 code, such as the prose an
// older API proxy sent with every 401, counts as absent.
func clientCredentialsRejected(err error) bool {
	var endpoint *tokenEndpointError
	if !errors.As(err, &endpoint) {
		return false
	}
	code := oauthErrorCode(err)
	if endpoint.code == 401 {
		return code == "" || code == "invalid_client"
	}
	return endpoint.code >= 400 && endpoint.code < 500 && endpoint.code != 429 && code == "invalid_client"
}

// oauthErrorCode is the RFC 6749 error code of a token endpoint answer, or "".
func oauthErrorCode(err error) string {
	var retrieve *oauth2.RetrieveError
	if !errors.As(err, &retrieve) {
		return ""
	}
	return agentwire.OAuthErrorCode(retrieve.ErrorCode)
}

// credentialRejectionStreak counts consecutive client rejections. It is not
// safe for concurrent use; the TokenManager guards it with tm.mu.
type credentialRejectionStreak struct {
	policy CredentialRejectionExitPolicy
	count  int
	since  time.Time
	fired  bool
}

// observe records one token endpoint outcome at now. It returns true exactly
// once per streak tracker: on the rejection that makes the streak sustained.
// A successful token ends the streak; other failures leave it unchanged.
func (s *credentialRejectionStreak) observe(outcome tokenOutcome, now time.Time) bool {
	switch outcome {
	case tokenIssued:
		s.count, s.since = 0, time.Time{}
		return false
	case tokenOtherFailure:
		return false
	}
	if s.count == 0 {
		s.since = now
	}
	s.count++
	if s.fired || s.count < s.policy.MinRejections || now.Sub(s.since) < s.policy.MinDuration {
		return false
	}
	s.fired = true
	return true
}

// OnSustainedCredentialRejection arms fn to be called once, from the goroutine
// that observed it and outside the manager's locks, when the token endpoint has
// rejected the client credentials for as long as policy requires. fn receives
// a reason for the log. The agent wires it to its ordered shutdown so the
// process exits non-zero and Kubernetes restarts it with the credentials
// Secret read again. Only real token requests count; a cached cooldown error
// does not.
func (tm *TokenManager) OnSustainedCredentialRejection(policy CredentialRejectionExitPolicy, fn func(reason string)) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.rejectionStreak = &credentialRejectionStreak{policy: policy.normalized()}
	tm.onSustainedRejection = fn
}

// observeRejectionStreakLocked must be called with tm.mu held. It returns the
// callback to run after unlocking, or nil.
func (tm *TokenManager) observeRejectionStreakLocked(err error, now time.Time) func() {
	streak, fn := tm.rejectionStreak, tm.onSustainedRejection
	if streak == nil || fn == nil || !streak.observe(classifyTokenOutcome(err), now) {
		return nil
	}
	code, _ := credentialRejection(err)
	reason := fmt.Sprintf("the token endpoint rejected the agent credentials %d consecutive times over %s (last HTTP %d): "+
		"exiting so Kubernetes restarts the agent and it reads the credentials Secret again",
		streak.count, now.Sub(streak.since).Round(time.Second), code)
	return func() { fn(reason) }
}
