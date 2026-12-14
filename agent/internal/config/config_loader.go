package config

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/spf13/viper"
)

// LoadConfig loads the agent configuration from the defaults and the AGENT_*
// environment variables, which override them. No file is read: the image
// ships only the binary and the chart mounts no configuration file.
func LoadConfig() (*Config, error) {
	v := viper.New()

	// Step 1: Set defaults (lowest priority)
	setDefaults(v)

	// Step 2: Read every key from its automatic variable: AGENT_ and the key,
	// dots as underscores (api.client_id is AGENT_API_CLIENT_ID). viper reads
	// only the keys it knows, so every key has a default, an empty one for
	// those without (TestEveryConfigFieldIsReachableFromTheEnvironment).
	v.SetEnvPrefix("AGENT")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()
	if err := refuseRetiredSettings(v); err != nil {
		return nil, err
	}

	// Step 3: Unmarshal configuration into struct
	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %s", namedByVariable(err))
	}
	// viper takes a variable set to "" for an unset one, so its setting keeps
	// the default: the rule for every AGENT_* variable but this one, whose
	// empty value means no termination message. The kubelet always creates
	// the default file, so only an explicit empty variable can disable it.
	if path, set := os.LookupEnv("AGENT_TERMINATION_LOG_PATH"); set && path == "" {
		cfg.TerminationLogPath = ""
	}
	// One resolution of the agent's own namespace for every consumer.
	cfg.PodNamespace = resolvePodNamespace(cfg.PodNamespace)
	// viper reads only the names it knows, so a misspelled variable would
	// silently leave its setting at the default. The caller logs these.
	cfg.unknownVariables = unknownVariables(os.Environ())

	// Step 4: Validate. Out-of-range values are rejected, never clamped: a
	// silently corrected value hides the operator's mistake and makes the
	// running configuration differ from the declared one. Every refused
	// setting is reported at once.
	if err := validate(cfg); err != nil {
		return nil, fmt.Errorf("invalid agent configuration: %w", err)
	}
	// Read the API's TLS files once, after validation checked them: every
	// API transport uses this generation (APIConfig.ClientTLS). Files that
	// changed in between and no longer load fail here, naming the setting.
	clientTLS, err := cfg.API.TLS.Load()
	if err != nil {
		return nil, fmt.Errorf("invalid agent configuration: %w", err)
	}
	cfg.API.clientTLS = clientTLS

	return &cfg, nil
}

// retiredSettings are settings this agent no longer implements. A non-empty
// value stops startup instead of being ignored: the operator asked for a
// behaviour the agent no longer has. An empty value, which older manifests
// render, is accepted, and so is a value harmless says asks for what the
// agent now always does. They are not Config fields, so nothing can read them.
var retiredSettings = []struct {
	key, env, reason string
	harmless         func(value string) bool
}{
	{"state_directory", "AGENT_STATE_DIRECTORY", "the agent is stateless (its durable command journal and report outbox were retired); " +
		"remove the variable and its volume: the API's mutation reservations block replayed commands, " +
		"and the next full scan and RADOS collection send the state again", nil},
	// Older charts render it "true": that asks for what the agent always does.
	{"k8s.node_stats_enabled", "AGENT_K8S_NODE_STATS_ENABLED", "the agent always collects the kubelet node-filesystem stats; " +
		"remove the variable", isTrue},
}

// isTrue reports a value that parses as a true boolean.
func isTrue(value string) bool {
	b, err := strconv.ParseBool(strings.TrimSpace(value))
	return err == nil && b
}

// refuseRetiredSettings fails when a retired setting has a value in the
// environment.
func refuseRetiredSettings(v *viper.Viper) error {
	for _, s := range retiredSettings {
		if err := v.BindEnv(s.key, s.env); err != nil {
			return fmt.Errorf("%s: %w", s.key, err)
		}
		if value := v.GetString(s.key); value != "" && (s.harmless == nil || !s.harmless(value)) {
			return fmt.Errorf("%s is no longer supported: %s", s.env, s.reason)
		}
	}
	return nil
}

// decodedKey is the start of one decode failure line: the configuration key
// ('api.http.port') the value was read for.
var decodedKey = regexp.MustCompile(`(?m)^'([a-z0-9_.]+)'`)

// namedByVariable words a decode failure (a value that is not its type, as
// AGENT_HEARTBEAT_INTERVAL=not-a-duration) for the operator: each failure
// starts with the AGENT_* variable it came from, not the lowercase key viper
// knows it by, so the variable can be found in the pod's environment.
func namedByVariable(err error) string {
	return decodedKey.ReplaceAllStringFunc(err.Error(), func(match string) string {
		return toEnvVar(strings.Trim(match, "'"))
	})
}
