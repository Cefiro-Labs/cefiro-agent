package agentwire

import "time"

// The transport keepalive between an agent and the API. The agent pings its
// connection, streams or not, every AgentKeepaliveTime; the API answers a
// client that pings more often than ServerKeepaliveMinTime with GOAWAY
// ENHANCE_YOUR_CALM ("too_many_pings"), and every agent would then cycle its
// transport. AgentKeepaliveTime therefore never drops below
// ServerKeepaliveMinTime (TestAgentKeepaliveNotBelowServerMinTime).
const (
	AgentKeepaliveTime     = 60 * time.Second
	ServerKeepaliveMinTime = 30 * time.Second
)
