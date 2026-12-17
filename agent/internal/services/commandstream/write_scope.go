package commandstream

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
)

// agentWriteScope reserves the agent's own release namespace for the write
// scope. The configuration resolved it (AGENT_POD_NAMESPACE, else the
// mounted service-account namespace) and warned at startup when neither is
// known: then only the Kubernetes system namespaces are reserved.
func agentWriteScope(cfg *config.Config) resourcepolicy.CommandScope {
	if cfg == nil {
		return resourcepolicy.CommandScope{}
	}
	return resourcepolicy.CommandScope{AgentNamespace: cfg.PodNamespace}
}
