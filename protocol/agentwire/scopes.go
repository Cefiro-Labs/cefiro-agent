package agentwire

// The OAuth2 scopes an agent token carries. The API's per-RPC table
// (api/internal/middleware) requires ScopeConnect for the command channel
// (CommandStream, SubmitCommandResult) and ScopeReport for reporting
// (ReportChanges, ShipLogs), and no other scope.
const (
	ScopeConnect = "agent:connect"
	ScopeReport  = "agent:report"
)

// AgentScopes is what the agent requests from the token endpoint: exactly the
// scopes the API's RPCs require. Hydra issues a token for any subset of a
// client's allowed scopes, so a client registered with more still gets one.
func AgentScopes() []string { return []string{ScopeConnect, ScopeReport} }
