package config

import (
	"regexp"
	"strings"
)

// dns1123Label is a Kubernetes namespace name.
var dns1123Label = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// CephNamespaceList is CephNamespaces split on commas, each name trimmed and
// empty names dropped: the namespaces the pre-flight reviews the Secret reads
// in (docs/specs/agent-connection.md, criterion 92). Nil means every namespace.
func (c *Config) CephNamespaceList() []string {
	var out []string
	for _, ns := range strings.Split(c.CephNamespaces, ",") {
		if ns = strings.TrimSpace(ns); ns != "" {
			out = append(out, ns)
		}
	}
	return out
}
