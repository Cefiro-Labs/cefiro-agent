package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: agent-connection.md, criterion 61. A 0 in any of the eleven settings
// that used to select their declared default is refused by the setting's own
// rule, naming its AGENT_* variable: loading it does not give the
// configuration of leaving it unset.
func TestZeroIsRefusedByEverySettingsOwnRule(t *testing.T) {
	setTestCredentials(t)
	for _, key := range []string{
		"api.grpc.max_changeset_bytes",
		"ceph_collect_interval",
		"connection_grace_period",
		"connection_monitor.reboot_cooldown_period",
		"discovery.change_buffer_size",
		"discovery.full_scan_timeout",
		"discovery.watch_initial_delay",
		"discovery.watch_max_delay",
		"logs.max_batch_bytes",
		"logs.poll_interval",
		"logs.startup_lookback",
	} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(toEnvVar(key), "0")
			_, err := LoadConfig()
			require.ErrorContains(t, err, toEnvVar(key)+": 0")
		})
	}
}

// Spec criterion 61. The discoverer and the log shipper take their section's
// defaults from config, the one owner: a section built by hand gets exactly
// the values LoadConfig gives an unset variable, a value it sets is kept, and
// a boolean's false stays false.
func TestSectionDefaultsComeFromConfig(t *testing.T) {
	setTestCredentials(t)
	loaded, err := LoadConfig()
	require.NoError(t, err)

	assert.Equal(t, loaded.Discovery, DiscoveryConfig{}.WithDefaults())
	assert.Equal(t, loaded.Logs.PollInterval, LogsConfig{}.WithDefaults().PollInterval)
	assert.Equal(t, loaded.Logs.MaxBatchBytes, LogsConfig{}.WithDefaults().MaxBatchBytes)
	assert.Equal(t, loaded.Logs.StartupLookback, LogsConfig{}.WithDefaults().StartupLookback)
	assert.False(t, LogsConfig{}.WithDefaults().Enabled, "false is a setting, not unset")

	set := DiscoveryConfig{ChangeBufferSize: 3, EventSendTimeout: 10 * time.Millisecond}.WithDefaults()
	assert.Equal(t, 3, set.ChangeBufferSize)
	assert.Equal(t, 10*time.Millisecond, set.EventSendTimeout)
	assert.Equal(t, loaded.Discovery.WatchMaxDelay, set.WatchMaxDelay)

	// A loaded section has nothing left to resolve.
	assert.Equal(t, loaded.Discovery, loaded.Discovery.WithDefaults())
	assert.Equal(t, loaded.Logs, loaded.Logs.WithDefaults())
}
