package auth

import "context"

// The token manager's capabilities, by role. Each consumer takes the role it
// uses and calls it directly, so the compiler checks every capability: no
// consumer finds one with a type assertion, which a rename or a wrapper would
// turn into a silent no-op (no token rejection, no readiness detail, no
// credential exit).
type (
	// TokenSource is what a caller that sends the token needs: the token, and
	// RejectToken to drop exactly the token an Unauthenticated answer refused
	// (agent-connection criterion 46). The API connection (saas.Dial) takes
	// it: its interceptor calls RejectToken with every RPC's outcome and the
	// token that RPC carried.
	TokenSource interface {
		// GetToken obtains a valid authentication token from the manager.
		// Returns an error if the token cannot be obtained or has expired.
		GetToken(ctx context.Context) (string, error)
		RejectToken(token string, err error)
	}

	// TokenStatus is readiness's view: the cached token without an OAuth
	// request, and whether the token endpoint refused this client
	// (agent-connection criterion 19).
	TokenStatus interface {
		CachedToken() (string, error)
		CredentialsRejected() bool
	}

	// TokenManagerInterface is the owner's contract (cmd/server): both roles,
	// the sustained-rejection exit it arms (agent-connection criterion 22) and
	// the bounded stop of the ordered shutdown. A test fake or a decorator
	// implements all of it or does not compile.
	TokenManagerInterface interface {
		TokenSource
		TokenStatus
		// OnSustainedCredentialRejection arms fn for the sustained-rejection
		// exit with policy's thresholds.
		OnSustainedCredentialRejection(policy CredentialRejectionExitPolicy, fn func(reason string))
		// StopContext stops the token manager, releases the associated
		// resources and waits for its goroutines within ctx. A caller that
		// timed out can wait again.
		StopContext(ctx context.Context) error
	}
)

// Fails the build if the real implementation ever drifts from the contract.
var _ TokenManagerInterface = (*TokenManager)(nil)
