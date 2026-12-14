package config

import (
	"log/slog"
	"regexp"
	"slices"
	"strings"

	"github.com/spf13/viper"
)

// serviceLink matches the variables the kubelet injects for every Service in
// the pod's namespace: FOO_SERVICE_HOST, FOO_SERVICE_PORT[_<name>], FOO_PORT
// and FOO_PORT_<n>_<proto>[_PROTO|_PORT|_ADDR]. A Service named agent-*
// yields AGENT_* names that nobody set for the agent.
var serviceLink = regexp.MustCompile(`(_SERVICE_HOST|_SERVICE_PORT(_[A-Z0-9_]+)?|_PORT|_PORT_[0-9]+_(TCP|UDP|SCTP)(_PROTO|_PORT|_ADDR)?)$`)

// knownVariables is every AGENT_* name LoadConfig reads: the automatic name
// of each key, and each retired setting. LoadConfig refuses a retired setting with a value, so only
// its empty form, which older manifests render, reaches this check, and that
// one is no misspelling to warn about.
func knownVariables() map[string]bool {
	v := viper.New()
	setDefaults(v)
	known := make(map[string]bool)
	for _, s := range retiredSettings {
		known[s.env] = true
	}
	for _, key := range v.AllKeys() {
		known[toEnvVar(key)] = true
	}
	return known
}

// unknownVariables lists, sorted, the AGENT_* names in environ (os.Environ
// form) that no setting reads, leaving out Kubernetes service links.
func unknownVariables(environ []string) []string {
	known := knownVariables()
	var unknown []string
	for _, entry := range environ {
		name, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(name, "AGENT_") && !known[name] && !serviceLink.MatchString(name) {
			unknown = append(unknown, name)
		}
	}
	slices.Sort(unknown)
	return slices.Compact(unknown)
}

// WarnUnknownVariables logs one WARN naming every AGENT_* variable of the
// environment LoadConfig read that no setting reads (a misspelled extraEnv
// entry, or a retired setting, whose value is ignored), and nothing when
// there is none. The agent warns instead of refusing to start: a name the
// service-link filter misses would otherwise stop every agent in a namespace
// that has a Service named agent-*.
func (c *Config) WarnUnknownVariables(logger *slog.Logger) {
	if len(c.unknownVariables) == 0 {
		return
	}
	logger.Warn("Ignoring AGENT_* environment variables that no setting reads: check them for a misspelling or a retired setting",
		"variables", c.unknownVariables)
}
