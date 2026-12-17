package reporting

import (
	"encoding/json"
	"maps"
	"slices"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/require"
)

// radosFixtures holds a minimal valid payload for every collector resource.
// A resource added to the collector without a fixture fails
// TestRadosKindsMatchTheCatalog, so its kind cannot reach the wire unchecked.
var radosFixtures = map[string]string{
	"ceph_capacity_inventory":        `{}`,
	"ceph_mirroring":                 `{"protocol":1,"pools":[],"truncated":false}`,
	"cluster_status":                 `{}`,
	"mon_dump":                       `{"mons":[{"name":"a","rank":0}],"quorum":[0]}`,
	"mgr_dump":                       `{"active_name":"mgr-a","available":true,"standbys":[]}`,
	"osd_dump":                       `{"osds":[{"osd":0,"up":1,"in":1}]}`,
	"osd_pools":                      `[{"pool_name":"rbd","pool_id":1}]`,
	"fs_dump":                        `{"filesystems":[]}`,
	"osd_crush_dump":                 `{}`,
	"osd_crush_rule_dump":            `{}`,
	"mon_metadata":                   `[{"name":"a"}]`,
	"mgr_metadata":                   `[{"name":"a"}]`,
	"osd_metadata":                   `[{"id":0}]`,
	"mds_metadata":                   `[{"name":"a"}]`,
	"df_detail":                      `{}`,
	"health_detail":                  `{}`,
	"pg_stat":                        `{}`,
	"osd_df":                         `{}`,
	"balancer_status":                `{}`,
	"pg_dump_stuck":                  `{}`,
	"pool_autoscale_status":          `[]`,
	"pool_stats":                     `[]`,
	"progress_events":                `{}`,
	"rbd_inventory":                  `[]`,
	"device_health":                  `[]`,
	"service_dump":                   `{}`,
	"snapshot_inventory":             `{}`,
	"rbd_namespaces":                 `{"pools":[]}`,
	"fs_subvolume_groups":            `{"filesystems":[]}`,
	cephcontract.PGInventoryResource: `{}`,
}

func catalogKinds(source agentwire.Source) []string {
	var out []string
	for _, spec := range agentwire.Kinds() {
		if spec.Sources&source != 0 {
			out = append(out, spec.Kind)
		}
	}
	return out
}

// TestRadosKindsMatchTheCatalog converts every resource of the collector's
// table through the real converter. The kinds produced equal the catalog's
// RADOS kinds.
func TestRadosKindsMatchTheCatalog(t *testing.T) {
	var resources []string
	for _, r := range agentwire.RadosResources() {
		resources = append(resources, r.Name)
	}
	snapshotNames := []string{cephcontract.PGInventoryResource}
	for _, r := range cephcontract.SnapshotResources(cephcontract.CephStateSnapshot{}) {
		snapshotNames = append(snapshotNames, r.Name)
	}
	require.ElementsMatch(t, resources, snapshotNames,
		"the snapshot table is the resource table less the separately emitted PG inventory")
	require.ElementsMatch(t, slices.Collect(maps.Keys(radosFixtures)), resources,
		"every collector resource needs a fixture here")

	converter := testConverters()
	produced := map[string]bool{}
	for _, resource := range resources {
		cs, err := converter.BuildChangeSetFromRadosChange(CephResourceChange{
			Resource: resource, Namespace: "rook-ceph", Payload: json.RawMessage(radosFixtures[resource]),
			Digest: "d", ChangeType: core.ChangeTypeUpdated, ScanType: "full", MessageID: "m-" + resource,
		})
		require.NoError(t, err, resource)
		require.NotNil(t, cs, resource)
		for _, change := range cs.Updated {
			produced[change.GetIdentifier().GetKind()] = true
		}
	}
	require.ElementsMatch(t, catalogKinds(agentwire.SourceRADOS), slices.Collect(maps.Keys(produced)))
}
