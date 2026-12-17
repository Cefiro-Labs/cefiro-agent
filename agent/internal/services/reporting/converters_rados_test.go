package reporting

import (
	"encoding/json"
	"io"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"

	"github.com/stretchr/testify/require"
)

func testConverters() *Converters {
	return NewConverters(slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// TestBuildChangeSetFromRadosChange_AlwaysUpserts pins that a RADOS change
// lands in the Updated slot as an UPDATED change whatever change type the
// collector names (it names UPDATED; ADDED stays reserved on the wire,
// criterion 48), maps the resource to its ceph_* kind, carries the digest as
// resource version, and sets no batch marker (only Kubernetes discovery sends
// a trailer, scan-cycle criterion 1).
func TestBuildChangeSetFromRadosChange_AlwaysUpserts(t *testing.T) {
	c := testConverters()
	for _, changeType := range []string{core.ChangeTypeAdded, core.ChangeTypeUpdated, ""} {
		cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
			Resource:   "cluster_status",
			Namespace:  "rook-ceph",
			Payload:    json.RawMessage(`{"health":{"status":"HEALTH_OK"}}`),
			Digest:     "abc123",
			ChangeType: changeType,
		})
		require.NoError(t, err)
		require.Len(t, cs.Updated, 1, "change type %q", changeType)
		require.Empty(t, cs.Added)
		require.Empty(t, cs.Deleted)
		rc := cs.Updated[0]
		require.Equal(t, "ceph_cluster_status", rc.Identifier.Kind)
		require.Equal(t, "rook-ceph", rc.Identifier.Namespace)
		require.Equal(t, "abc123", rc.ResourceVersion)
		require.Equal(t, core.ChangeTypeUpdated, rc.ChangeType)
		require.NotNil(t, cs.Metadata)
		require.False(t, cs.Metadata.IsFinalBatch)
		require.Equal(t, "rados:full", cs.Metadata.ScanType)
		require.EqualValues(t, 1, cs.Metadata.TotalChanges)
	}
}

// TestBuildChangeSetFromRadosChange_CarriesMessageIDAndNoBatchBookkeeping
// pins that the collector's MessageID reaches the proto metadata (MessageId
// enables API-side dedup) and that a RADOS set carries no batch marker or
// sequence: IsFinalBatch false and SequenceNum 0, which every API reads as
// "not a trailer" (scan-cycle-stale-cleanup criterion 1).
func TestBuildChangeSetFromRadosChange_CarriesMessageIDAndNoBatchBookkeeping(t *testing.T) {
	c := testConverters()
	cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource:   "cluster_status",
		Namespace:  "rook-ceph",
		Payload:    json.RawMessage(`{"health":{"status":"HEALTH_OK"}}`),
		Digest:     "abc123",
		ChangeType: core.ChangeTypeUpdated,
		ScanType:   "full_ceph",
		MessageID:  "msg-42",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	m := cs.Metadata
	if m == nil || m.IsFinalBatch || m.SequenceNum != 0 || m.MessageId != "msg-42" || m.ScanType != "rados:full_ceph" {
		t.Errorf("metadata = %+v, want IsFinalBatch=false SequenceNum=0 MessageId=msg-42 ScanType=rados:full_ceph", m)
	}
}

// TestBuildChangeSetFromRadosChange_EmptyArraysEmitNothing pins that array
// resources parsing to zero changes return a nil ChangeSet instead of an empty
// one: an older API took an empty set for a completion signal, which wiped
// inventory on clusters without CephFS (mds_metadata=[]) or without pools
// (only an empty ScanType "full" set is a trailer now, scan-cycle criterion 1).
func TestBuildChangeSetFromRadosChange_EmptyArraysEmitNothing(t *testing.T) {
	c := testConverters()
	for _, resource := range []string{"mds_metadata", "osd_pools"} {
		cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
			Resource:   resource,
			Namespace:  "rook-ceph",
			Payload:    json.RawMessage(`[]`),
			Digest:     "empty",
			ChangeType: core.ChangeTypeUpdated,
		})
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", resource, err)
		}
		if cs != nil {
			t.Errorf("%s: empty array produced a ChangeSet (metadata=%+v); want nil", resource, cs.Metadata)
		}
	}
}

// TestBuildChangeSetFromRadosChange_UpdatedPlacesInUpdated pins that an UPDATED
// change lands in the Updated slot, and that a custom ScanType propagates.
func TestBuildChangeSetFromRadosChange_UpdatedPlacesInUpdated(t *testing.T) {
	c := testConverters()
	cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource:   "df_detail",
		Namespace:  "rook-ceph",
		Payload:    json.RawMessage(`{"stats":{}}`),
		Digest:     "deadbeef",
		ChangeType: core.ChangeTypeUpdated,
		ScanType:   "incremental",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cs.Updated) != 1 || len(cs.Added) != 0 {
		t.Fatalf("expected 0 added / 1 updated, got %d/%d", len(cs.Added), len(cs.Updated))
	}
	if cs.Updated[0].Identifier.Kind != "ceph_df_dump" {
		t.Errorf("kind = %q, want ceph_df_dump", cs.Updated[0].Identifier.Kind)
	}
	if cs.Metadata.ScanType != "rados:incremental" {
		t.Errorf("scan type = %q, want rados:incremental (rados: prefix marks the set as outside the K8s scan cycle)", cs.Metadata.ScanType)
	}
}

// TestBuildChangeSetFromRadosChange_FsDumpMapsToCephKind pins that fs_dump is
// emitted with the canonical ceph_fs_dump kind (matching mon/mgr/osd_dump), and
// never leaks an unmapped "fs_dump" row — which would be an orphan the API's
// cleanup sweep (keyed on ceph_fs_dump) could never reclaim.
func TestBuildChangeSetFromRadosChange_FsDumpMapsToCephKind(t *testing.T) {
	c := testConverters()
	cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource:   "fs_dump",
		Namespace:  "rook-ceph",
		Payload:    json.RawMessage(`{"filesystems":[]}`),
		Digest:     "fsdigest",
		ChangeType: core.ChangeTypeUpdated,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var cephFsDump int
	for _, group := range [][]*v1.ResourceChange{cs.Added, cs.Updated, cs.Deleted} {
		for _, rc := range group {
			kind := rc.Identifier.GetKind()
			if kind == "fs_dump" {
				t.Errorf("found unmapped orphan kind %q; expected ceph_fs_dump", kind)
			}
			if kind == "ceph_fs_dump" {
				cephFsDump++
			}
		}
	}
	if cephFsDump != 1 {
		t.Errorf("ceph_fs_dump count = %d, want exactly 1 (no duplicate emission)", cephFsDump)
	}
}

// TestBuildChangeSetFromRadosChange_Unsupported pins that an unknown resource
// type is rejected.
// TestBuildChangeSetFromRadosChange_PgDumpStuck pins that pg_dump_stuck is
// converted (it used to fall through to "unsupported", so the stuck-PG list
// never reached the API → problem_pgs stayed empty and the UI's Problem PGs
// list/actions never rendered) and carries the exact kind the API dispatch
// routes to ProcessPgDumpStuck.
func TestBuildChangeSetFromRadosChange_PgDumpStuck(t *testing.T) {
	c := testConverters()
	cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource:   "pg_dump_stuck",
		Namespace:  "rook-ceph",
		Payload:    json.RawMessage(`{"pg_ready":true,"stuck_pg_stats":[{"pgid":"1.0","state":"undersized+peered"}]}`),
		Digest:     "pgstuck1",
		ChangeType: core.ChangeTypeUpdated,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cs.Updated) != 1 {
		t.Fatalf("expected 1 updated, got %d", len(cs.Updated))
	}
	if cs.Updated[0].Identifier.Kind != "pg_dump_stuck" {
		t.Errorf("kind = %q, want pg_dump_stuck (API dispatch routes this to ProcessPgDumpStuck)", cs.Updated[0].Identifier.Kind)
	}
}

// TestBuildChangeSetFromRadosChange_BalancerStatus pins that balancer_status is
// converted (it used to fall through to "unsupported", so `ceph balancer status`
// never reached the API → data.status.balancer stayed empty and the cluster's
// balancer active/mode never populated) and carries the exact kind the API
// dispatch routes to ProcessBalancerStatus.
func TestBuildChangeSetFromRadosChange_BalancerStatus(t *testing.T) {
	c := testConverters()
	cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource:   "balancer_status",
		Namespace:  "rook-ceph",
		Payload:    json.RawMessage(`{"active":true,"mode":"upmap"}`),
		Digest:     "bal1",
		ChangeType: core.ChangeTypeUpdated,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cs.Updated) != 1 {
		t.Fatalf("expected 1 updated, got %d", len(cs.Updated))
	}
	if cs.Updated[0].Identifier.Kind != "balancer_status" {
		t.Errorf("kind = %q, want balancer_status (API dispatch routes this to ProcessBalancerStatus)", cs.Updated[0].Identifier.Kind)
	}
}

// TestBuildChangeSetFromRadosChange_DeviceHealth pins that `ceph device ls`
// (a bare array) is wrapped under {"devices":...} (structpb needs an object) and
// carries the kind the API dispatch routes to ProcessDeviceHealth.
func TestBuildChangeSetFromRadosChange_DeviceHealth(t *testing.T) {
	c := testConverters()
	cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource:   "device_health",
		Namespace:  "rook-ceph",
		Payload:    json.RawMessage(`[{"devid":"ata_x","daemons":["osd.0"]}]`),
		Digest:     "dev1",
		ChangeType: core.ChangeTypeUpdated,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cs.Updated) != 1 {
		t.Fatalf("expected 1 updated, got %d", len(cs.Updated))
	}
	if cs.Updated[0].Identifier.Kind != "ceph_device_health" {
		t.Errorf("kind = %q, want ceph_device_health", cs.Updated[0].Identifier.Kind)
	}
	if _, ok := cs.Updated[0].Data.Fields["devices"]; !ok {
		t.Errorf("payload must be wrapped under 'devices', got fields %v", cs.Updated[0].Data.Fields)
	}
}

// TestBuildChangeSetFromRadosChange_ServiceDump pins that `ceph service dump`
// (a verbatim object) carries the kind the API routes to ProcessServiceDump
// (object-storage criterion 144) and keeps its services.rgw subtree.
func TestBuildChangeSetFromRadosChange_ServiceDump(t *testing.T) {
	c := testConverters()
	cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource:   "service_dump",
		Namespace:  "rook-ceph",
		Payload:    json.RawMessage(`{"epoch":12,"services":{"rgw":{"daemons":{"summary":"","4374":{"gid":4374}}}}}`),
		Digest:     "svc1",
		ChangeType: core.ChangeTypeUpdated,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cs.Updated) != 1 {
		t.Fatalf("expected 1 updated, got %d", len(cs.Updated))
	}
	if cs.Updated[0].Identifier.Kind != "ceph_service_dump" {
		t.Errorf("kind = %q, want ceph_service_dump", cs.Updated[0].Identifier.Kind)
	}
	if _, ok := cs.Updated[0].Data.Fields["services"]; !ok {
		t.Errorf("payload must be verbatim with its services subtree, got fields %v", cs.Updated[0].Data.Fields)
	}
}

func TestBuildChangeSetFromRadosChange_InvalidJSON(t *testing.T) {
	c := testConverters()
	_, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource:   "cluster_status",
		Namespace:  "rook-ceph",
		Payload:    json.RawMessage(`{`),
		ChangeType: core.ChangeTypeUpdated,
	})
	require.Error(t, err)
}

func TestBuildChangeSetFromRadosChange_InvalidDumpJSON(t *testing.T) {
	c := testConverters()
	_, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource:   "osd_dump",
		Namespace:  "rook-ceph",
		Payload:    json.RawMessage(`not-json`),
		ChangeType: core.ChangeTypeUpdated,
	})
	require.Error(t, err)
}

func TestBuildChangeSetFromRadosChange_Unsupported(t *testing.T) {
	c := testConverters()
	if _, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource:   "totally_unknown",
		ChangeType: core.ChangeTypeAdded,
	}); err == nil {
		t.Error("expected error for unsupported resource type, got nil")
	}
}

// Malformed daemon members reject the observation; an explicit empty OSD census remains valid.
func TestConvertersRejectsMalformedStandbyButAcceptsEmptyOSDs(t *testing.T) {
	c := testConverters()

	cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource: "osd_dump", Namespace: "rook-ceph", Payload: json.RawMessage(`{"osds":[]}`),
		ChangeType: core.ChangeTypeUpdated,
	})
	require.NoError(t, err)
	require.NotNil(t, cs)

	cs, err = c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource: "mgr_dump", Namespace: "rook-ceph", Payload: json.RawMessage(`{"active_name":"mgr-a","available":true,"standbys":["skip",{"name":"mgr-b"}]}`),
		ChangeType: core.ChangeTypeUpdated,
	})
	require.Error(t, err)
	require.Nil(t, cs)
}

// TestRadosDocumentsReachTheAPIWithTheirArrayAtTheTopLevel pins agent-kinds
// criterion 67 on what the API reads (resourcewire.Data, then the array under
// its key): a wrapped resource's bare array lands under its WrapKey, and the
// two partition documents the collector builds as objects land as built, their
// array at the top level, never one object inside another.
func TestRadosDocumentsReachTheAPIWithTheirArrayAtTheTopLevel(t *testing.T) {
	c := testConverters()
	cases := []struct {
		resource, payload, key string
	}{
		{"pool_stats", `[{"pool_name":"rbd","client_io_rate":{}}]`, "pools"},
		{"rbd_namespaces", `{"pools":[{"pool":"rbd","listing_complete":true,"namespaces":[]}]}`, "pools"},
		{"fs_subvolume_groups", `{"collected_at":"2026-11-03T08:43:56Z","filesystems":[{"filesystem":"myfs","listing_complete":true,"groups":[]}]}`, "filesystems"},
	}
	for _, tc := range cases {
		cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
			Resource:  tc.resource,
			Namespace: "rook-ceph",
			Payload:   json.RawMessage(tc.payload),
			Digest:    "d",
		})
		require.NoError(t, err, tc.resource)
		require.Len(t, cs.Updated, 1, tc.resource)
		data := resourcewire.Data(cs.Updated[0])
		entries, ok := data[tc.key].([]interface{})
		require.True(t, ok, "%s: %q is %T, the API refuses anything but an array", tc.resource, tc.key, data[tc.key])
		require.Len(t, entries, 1, tc.resource)
	}
}
