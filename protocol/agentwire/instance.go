package agentwire

// The agent process's instance identity travels as gRPC metadata on every
// AgentCommand RPC (docs/specs/agent-connection.md, criterion 56). The API's
// identity lease admits one live instance per agent identity by it, and log
// shipping is admitted by it too.
const (
	// InstanceIDHeader carries the process's instance ID: a UUID drawn when
	// the process starts and kept for its life, so a reconnect keeps it and
	// a restart changes it.
	InstanceIDHeader = "x-cefiro-instance-id"
	// InstanceNameHeader carries a readable label of the instance, its host
	// name (the pod name in Kubernetes), for diagnostics only.
	InstanceNameHeader = "x-cefiro-instance-name"
)
