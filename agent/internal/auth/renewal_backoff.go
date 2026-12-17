package auth

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"errors"
	"fmt"
	"golang.org/x/oauth2"
	"time"
)

// renewalBackoff is the shared cooldown after a failed renewal: 5s doubling to
// at most 5 minutes, jittered into each step's last quarter.
var renewalBackoff = retry.Backoff{Initial: 5 * time.Second, Max: 5 * time.Minute, Multiplier: 2}

// renewalTime schedules a renewal ahead of expiry by min(5m, lifetime/5): a
// short-lived token is renewed in its last fifth, a long-lived one 5 minutes
// before it expires.
func renewalTime(now, expiresAt time.Time) time.Time {
	return expiresAt.Add(-min(5*time.Minute, expiresAt.Sub(now)/5))
}

// CachedToken is a read-only health snapshot, never an OAuth request.
func (tm *TokenManager) CachedToken() (string, error) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	if tm.usableLocked(time.Now()) {
		return tm.currentToken, nil
	}
	if code, rejected := credentialRejection(tm.renewalError); rejected {
		return "", rejectionMessage(tm.renewalError, code)
	}
	if errors.Is(tm.renewalError, errMalformedAccessToken) {
		return "", errMalformedAccessToken
	}
	return "", errors.New("no valid cached authentication token")
}

// rejectionMessage tells the operator what to fix for a 4xx from the token
// endpoint. Only a rejected client (clientCredentialsRejected) is a Secret
// problem; a 404 is the token path and invalid_scope the client's allowed
// scopes, which a new Secret would not fix.
func rejectionMessage(err error, code int) error {
	if clientCredentialsRejected(err) {
		return fmt.Errorf("agent credentials rejected by the token endpoint (HTTP %d): "+
			"update the credentials Secret and restart the agent", code)
	}
	oauthCode := oauthErrorCode(err)
	switch {
	case code == 404:
		return errors.New("token endpoint not found (HTTP 404): " +
			"check api.http.token_path (AGENT_API_HTTP_TOKEN_PATH) and the API host")
	case oauthCode == "invalid_scope":
		return fmt.Errorf("token endpoint refused the requested scopes (HTTP %d, invalid_scope): "+
			"the agent's OAuth client must be allowed the agent:* scopes; re-register the agent", code)
	case oauthCode != "":
		return fmt.Errorf("token endpoint refused the request (HTTP %d, %s)", code, oauthCode)
	default:
		return fmt.Errorf("token endpoint refused the request (HTTP %d)", code)
	}
}

// CredentialsRejected reports whether the last token request failed because
// the token endpoint refused this client (any 4xx except 429), for example
// after the client secret was rotated or the agent was deleted. The process
// keeps retrying with backoff; readiness reports the rejection explicitly.
func (tm *TokenManager) CredentialsRejected() bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	_, rejected := credentialRejection(tm.renewalError)
	return rejected
}

func credentialRejection(err error) (int, bool) {
	var endpoint *tokenEndpointError
	if errors.As(err, &endpoint) && endpoint.code >= 400 && endpoint.code < 500 && endpoint.code != 429 {
		return endpoint.code, true
	}
	return 0, false
}

// All callers, including health and stream openers, share this failure budget.
// It is called once per real token request, never for a cached cooldown error.
func (tm *TokenManager) recordRenewalOutcome(err error) {
	tm.mu.Lock()
	exit := tm.observeRejectionStreakLocked(err, time.Now())
	tm.recordRenewalBackoffLocked(err)
	tm.mu.Unlock()
	if exit != nil {
		exit()
	}
}

func (tm *TokenManager) recordRenewalBackoffLocked(err error) {
	if err == nil {
		tm.renewalFailures = 0
		tm.renewalError = nil
		tm.nextAttemptAt = time.Time{}
		return
	}
	tm.renewalFailures = min(tm.renewalFailures+1, 7)
	delay := retry.JitterDelay(renewalBackoff.Step(tm.renewalFailures))
	var response *oauth2.RetrieveError
	if errors.As(err, &response) && response.Response != nil {
		delay = max(delay, agentwire.RetryAfter(response.Response.Header.Get("Retry-After"), time.Now()))
	}
	tm.renewalError = err
	tm.nextAttemptAt = time.Now().Add(delay)
}
