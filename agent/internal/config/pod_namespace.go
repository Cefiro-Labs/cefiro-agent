package config

import (
	"log/slog"
	"os"
	"strings"
)

// serviceAccountNamespaceFile is where Kubernetes mounts the pod's namespace.
// A variable so tests can point it elsewhere.
var serviceAccountNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// resolvePodNamespace returns the agent's own namespace: declared
// (AGENT_POD_NAMESPACE) when set, else the mounted service-account
// namespace, else "".
func resolvePodNamespace(declared string) string {
	if namespace := strings.TrimSpace(declared); namespace != "" {
		return namespace
	}
	raw, err := os.ReadFile(serviceAccountNamespaceFile)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(raw))
}

// WarnUnknownNamespace logs one WARN when LoadConfig found the agent's own
// namespace in neither AGENT_POD_NAMESPACE nor the service-account file, and
// nothing otherwise.
func (c *Config) WarnUnknownNamespace(logger *slog.Logger) {
	if c.PodNamespace != "" {
		return
	}
	logger.Warn("Agent namespace unknown (AGENT_POD_NAMESPACE unset and no service-account namespace file): " +
		"commands may still write in it, only Kubernetes system namespaces are reserved; " +
		"mount maintenance and a kubelet reader need it")
}
