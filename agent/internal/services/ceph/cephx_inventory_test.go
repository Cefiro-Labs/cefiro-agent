package ceph

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"testing"
)

// Shape observed on Ceph 20.2.4 auth dump-keys; this command reports
// cipher metadata, unlike auth ls/export, which contain credentials.
const dumpKeys = `{"data":{"secrets":[{"entity":{"type":8,"type_str":"client","id":"csi-rbd-node.2"},"auth":{"key":{"type_str":"aes256k","created":"date"},"pending_key":{"type_str":"none"},"caps":["private"],"secret":"never-forward"}}]}}`

func TestInventoryProjection(t *testing.T) {
	inventory, err := parseCephxInventory([]byte(dumpKeys), []byte(`{"checks":{"AUTH_INSECURE_KEYS_ALLOWED":{},"OSD_DOWN":{}},"mutes":[]}`))
	require.NoError(t, err)
	require.Equal(t, []cephx.Entity{{Name: "client.csi-rbd-node.2", KeyType: "aes256k", PendingKeyType: "none"}}, inventory.Entities)
	raw, err := json.Marshal(inventory)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "never-forward")
	require.NotContains(t, string(raw), "private")
	require.Equal(t, []string{"AUTH_INSECURE_KEYS_ALLOWED"}, inventory.InsecureCodes)
}
func TestInventoryFailsClosed(t *testing.T) {
	for _, keys := range []string{`{}`, `{"data":{"secrets":[]}}`, `{"data":{"secrets":[{}]}}`, `not json`} {
		_, err := parseCephxInventory([]byte(keys), []byte(`{"checks":{},"mutes":[]}`))
		require.Error(t, err)
	}
	for _, health := range []string{`{}`, `{"checks":null}`, `not json`} {
		_, err := parseCephxInventory([]byte(dumpKeys), []byte(health))
		require.Error(t, err)
	}
}

func TestInventoryIncludesMutedWarnings(t *testing.T) {
	inventory, err := parseCephxInventory([]byte(dumpKeys), []byte(`{"checks":{},"mutes":[{"code":"AUTH_INSECURE_KEYS_ALLOWED","sticky":true}]}`))
	require.NoError(t, err)
	require.Equal(t, []string{"AUTH_INSECURE_KEYS_ALLOWED"}, inventory.MutedCodes)
	_, err = parseCephxInventory([]byte(dumpKeys), []byte(`{"checks":{}}`))
	require.Error(t, err, "missing health mute visibility fails closed")
}

// Mount maintenance spec criterion 13: Ceph keeps a muted check in "checks"
// with "muted": true and leaves it out of the overall status. The inventory
// lists muted warnings so maintenance can accept them; a muted error and an
// unmuted warning are not listed.
func TestInventoryListsMutedWarnings(t *testing.T) {
	health := `{"status":"HEALTH_OK","checks":{` +
		`"POOL_NO_REDUNDANCY":{"severity":"HEALTH_WARN","summary":{"message":"1 pool(s) have no replicas configured","count":1},"muted":true},` +
		`"OSD_DOWN":{"severity":"HEALTH_WARN","summary":{"message":"1 osds down","count":1},"muted":false},` +
		`"MON_DISK_CRIT":{"severity":"HEALTH_ERR","summary":{"message":"mon disk critical","count":1},"muted":true}},` +
		`"mutes":[{"code":"POOL_NO_REDUNDANCY","sticky":true,"count":1},{"code":"MON_DISK_CRIT","sticky":true,"count":1}]}`
	inventory, err := parseCephxInventory([]byte(dumpKeys), []byte(health))
	require.NoError(t, err)
	require.Equal(t, []string{"MON_DISK_CRIT", "OSD_DOWN", "POOL_NO_REDUNDANCY"}, inventory.HealthChecks)
	raw, err := json.Marshal(inventory)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"muted_health_checks":["POOL_NO_REDUNDANCY"]`)
	require.NotContains(t, string(raw), "osds down", "check summaries are never forwarded")
}
