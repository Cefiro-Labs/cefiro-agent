package agentwire

// ReadScopeRefusal starts the error of a list_resources or list_resource_page
// request the agent answered without reading: a Pod, ConfigMap or Event of a
// namespace outside its read scope, or of every namespace
// (docs/specs/agent-data-scope.md, On-demand reads). These bytes never change.
const ReadScopeRefusal = "namespace is outside the agent's read scope"

// ReclaimPolicyOutOfScope is the error_code of a volume_reclaim_policy_request
// for a claim of a namespace outside the agent's read scope, answered without
// reading. The API's volume policy route answers it with 403.
const ReclaimPolicyOutOfScope = "OUT_OF_SCOPE"
