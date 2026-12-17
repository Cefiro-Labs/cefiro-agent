package reporting

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

var updateRadosGolden = flag.Bool("update-rados-golden", false, "rewrite testdata/rados_wire_golden.json")

// radosGoldenPayloads are fuller payloads than radosFixtures for the shapes
// that fan out or wrap, so the golden covers every branch of the converter.
var radosGoldenPayloads = map[string]string{
	"mon_dump":              `{"epoch":3,"fsid":"f","mons":[{"name":"a","rank":0,"public_addr":"10.0.0.1:6789"},{"name":"b","rank":1}],"quorum":[0,1]}`,
	"mgr_dump":              `{"active_name":"mgr-a","active_gid":4100,"available":true,"standbys":[{"name":"mgr-b","gid":4200}]}`,
	"osd_dump":              `{"epoch":7,"fsid":"f","osds":[{"osd":0,"up":1,"in":1,"uuid":"u0"},{"osd":1,"up":0,"in":1,"uuid":"u1"}]}`,
	"fs_dump":               `{"epoch":2,"filesystems":[{"id":1,"mdsmap":{"fs_name":"fs","info":{"gid_1":{"name":"a"}}}}]}`,
	"osd_pools":             `[{"pool_name":"rbd","pool_id":1,"size":3},{"pool_name":"cephfs.data","pool_id":2}]`,
	"mon_metadata":          `[{"name":"a","ceph_version":"v20"},{"name":"b"},{"hostname":"nameless"}]`,
	"mgr_metadata":          `[{"name":"mgr-a"}]`,
	"osd_metadata":          `[{"id":0,"hostname":"n1"},{"id":1,"hostname":"n2"}]`,
	"mds_metadata":          `[]`,
	"pool_autoscale_status": `[{"pool_name":"rbd","pg_num_target":32}]`,
	"pool_stats":            `[{"pool_name":"rbd","client_io_rate":{}}]`,
	"rbd_inventory":         `[{"pool":"rbd","images":2}]`,
	"device_health":         `[{"devid":"ata_x","daemons":["osd.0"]}]`,
	"service_dump":          `{"epoch":12,"services":{"rgw":{"daemons":{"summary":"","4374":{"gid":4374,"metadata":{"id":"my-store.a","hostname":"node-a"}}}}}}`,
	"snapshot_inventory":    `{"snapshots":[{"pool":"rbd","image":"csi-snap-1"}]}`,
	"rbd_namespaces":        `{"pools":[{"pool":"rbd","listing_complete":true,"namespaces":[{"namespace":"","images":3,"snapshots":1,"provisioned_bytes":1073741824,"trash_images":0,"complete":true}]}]}`,
	"fs_subvolume_groups":   `{"filesystems":[{"filesystem":"myfs","listing_complete":true,"groups":[{"group":"csi","bytes_used":123,"bytes_quota":null,"bytes_pcent":null,"data_pool":"myfs-replicated","subvolumes":2,"complete":true}]}]}`,
	"cluster_status":        `{"fsid":"f","health":{"status":"HEALTH_OK"}}`,
	"pg_inventory":          `{"fsid":"f","part":0,"parts":1,"pgs":[{"pgid":"1.0","state":"active+clean"}]}`,
}

// TestRadosWireGolden pins the exact bytes of every ChangeSet the converter
// builds from a collector resource (upserts only, criterion 48). The golden was
// recorded before the RADOS resource table replaced the converter's
// hand-written map and switch, so the table cannot change the wire. It was
// re-recorded once, when RADOS sets stopped carrying a batch marker and a
// sequence (IsFinalBatch false, SequenceNum 0): only those two fields changed.
// It was re-recorded again when the daemon dumps stopped carrying a change per
// daemon: mon_dump, mgr_dump and osd_dump equal the earlier sets with those
// changes removed and TotalChanges 1, and nothing else changed.
func TestRadosWireGolden(t *testing.T) {
	converter := testConverters()
	collected := time.Date(2026, 10, 4, 12, 0, 0, 0, time.UTC)
	got := map[string]string{}
	resources := make([]string, 0, len(radosFixtures))
	for resource := range radosFixtures {
		resources = append(resources, resource)
	}
	slices.Sort(resources)
	for _, resource := range resources {
		payload := radosFixtures[resource]
		if rich, ok := radosGoldenPayloads[resource]; ok {
			payload = rich
		}
		for _, changeType := range []string{core.ChangeTypeUpdated} {
			cs, err := converter.BuildChangeSetFromRadosChange(CephResourceChange{
				Namespace: "rook-ceph", CollectedAt: collected, Resource: resource,
				Payload: json.RawMessage(payload), Digest: "digest-" + resource,
				ChangeType: changeType, ScanType: "full_ceph", MessageID: "m-" + resource,
			})
			require.NoError(t, err, resource)
			key := resource + "/" + changeType
			if cs == nil {
				got[key] = "nil"
				continue
			}
			raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(cs)
			require.NoError(t, err, key)
			sum := sha256.Sum256(raw)
			got[key] = hex.EncodeToString(sum[:])
		}
	}
	path := filepath.Join("testdata", "rados_wire_golden.json")
	if *updateRadosGolden {
		out, err := json.MarshalIndent(got, "", "  ")
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(path, append(out, '\n'), 0o644))
	}
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var want map[string]string
	require.NoError(t, json.Unmarshal(raw, &want))
	require.Equal(t, want, got)
}
