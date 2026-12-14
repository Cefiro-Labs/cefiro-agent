package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Criterion 25 (ceph-admin-operations): pool_set never offers hashpspool.
// Ceph refuses it without --yes-i-really-mean-it because flipping it remaps
// every PG of the pool.
func TestPoolSetRefusesHashpspool(t *testing.T) {
	for _, val := range []string{"0", "1"} {
		_, err := adminOps["pool_set"].build(map[string]string{"pool": "rbd", "var": "hashpspool", "val": val})
		require.ErrorContains(t, err, "not permitted")
	}
	_, listed := allowedPoolVars["hashpspool"]
	require.False(t, listed)
}

// Criterion 26 (ceph-admin-operations): a timeout is recognised by its error
// code (-ETIMEDOUT) or a Go deadline only; text that merely mentions "-110"
// or "timed out" is a plain failure.
func TestTimeoutIsClassifiedByErrorCode(t *testing.T) {
	for _, err := range []error{codedErr{code: -110}, fmt.Errorf("wrapped: %w", codedErr{code: -110}), context.DeadlineExceeded} {
		require.True(t, isTimeout(err), "%v", err)
		msg := mapCephCommandError("osd_set_flag", false, err, "").Error()
		require.Contains(t, msg, "outcome is unknown")
	}
	for _, err := range []error{
		errors.New("rados: ret=-110, Connection timed out"),
		codedErr{code: -22},
		fmt.Errorf("pool %q: %w", "pool-110-timed out", codedErr{code: -2}),
		errENOENT, // go-ceph's rados.ErrNotFound (see native TestWalkSnapshotInventory_CloneDeletedAfterListingIsOmitted)
	} {
		require.False(t, isTimeout(err), "%v", err)
		msg := mapCephCommandError("osd_set_flag", false, err, "timed out").Error()
		require.NotContains(t, msg, "outcome is unknown", "%v", err)
		require.Contains(t, msg, `ceph "osd_set_flag" failed`)
	}
}

// Criterion 29 (ceph-admin-operations): connection material never reaches a
// log line or fmt output with its cephx key.
// Criterion 29: the key stays out of JSON and %#v too. slog's JSON handler
// resolves LogValue only for the attribute itself, so a map, slice or struct
// holding CephConnInfo goes through json.Marshal; fmt's %#v ignores String.
func TestCephConnInfoRedactedInJSONMapStructAndGoString(t *testing.T) {
	info := readyConnInfo("rook-ceph")
	conns := map[string]*CephConnInfo{info.Namespace: &info}
	holder := struct {
		Info CephConnInfo
		Ptr  *CephConnInfo
		List []CephConnInfo
	}{info, &info, []CephConnInfo{info}}
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("conn state", "conns", conns, "holder", holder)
	raw, err := json.Marshal(conns)
	require.NoError(t, err)
	out := buf.String() + string(raw) + fmt.Sprintf("%#v %#v %#v", info, &info, holder)
	require.NotContains(t, out, info.SecretKey)
	require.Contains(t, string(raw), `"secret_key_set":true`)
	require.Contains(t, buf.String(), `"username":"client.admin"`)
	require.Contains(t, fmt.Sprintf("%#v", info), "secret_key_set=true")
}

func TestCephConnInfoNeverLogsTheSecretKey(t *testing.T) {
	info := readyConnInfo("rook-ceph")
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	logger.Debug("conn", "info", info, "ptr", &info)
	logger.With("info", info).Info("nested", slog.Group("g", "info", info))
	out := buf.String() + fmt.Sprintf("%v %+v %s %v", info, info, info, &info)
	require.NotContains(t, out, info.SecretKey)
	require.Contains(t, out, `"secret_key_set":true`)
	require.True(t, strings.Contains(out, info.Username))
}

// Ceph's `osd pool set` has no quota variables: quotas go through `osd pool
// set-quota <pool> max_bytes|max_objects <val>`.
func TestPoolSetQuotaUsesSetQuota(t *testing.T) {
	for v, field := range map[string]string{"quota_max_bytes": "max_bytes", "quota_max_objects": "max_objects"} {
		cmd, err := adminOps["pool_set"].build(map[string]string{"pool": "rbd", "var": v, "val": "1024"})
		require.NoError(t, err)
		require.Equal(t, map[string]any{"prefix": "osd pool set-quota", "pool": "rbd", "field": field, "val": "1024"}, cmd)
	}
	cmd, err := adminOps["pool_set"].build(map[string]string{"pool": "rbd", "var": "size", "val": "3"})
	require.NoError(t, err)
	require.Equal(t, "osd pool set", cmd["prefix"])
}
