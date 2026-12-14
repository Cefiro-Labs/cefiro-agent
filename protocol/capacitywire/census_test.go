package capacitywire

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The wire bounds of the two censuses hold the same on both sides: the agent
// validates a census before it sends it, and the API before it records it
// (docs/specs/capacity-census.md, criterion 10). Each bound is checked at its
// edge: the largest value it admits and the first one it refuses.
func TestCensusValidateBounds(t *testing.T) {
	at := time.Now()
	long := func(n int) string { return strings.Repeat("x", n) }
	cluster := func(ns string) Cluster { return Cluster{Namespace: ns, Name: "ceph", UID: "uid-" + ns} }
	clusters := func(n int) []Cluster {
		out := make([]Cluster, n)
		for i := range out {
			out[i] = cluster("ns-" + strconv.Itoa(i))
		}
		return out
	}
	osds := func(n int) []OSD {
		out := make([]OSD, n)
		for i := range out {
			out[i] = OSD{ID: i, NodeUID: "node", NodeName: "node"}
		}
		return out
	}
	for _, tc := range []struct {
		name   string
		census Clusters
		reason string
	}{
		{"valid, no cluster", Clusters{InstallationUID: "i", CollectedAt: at, Clusters: []Cluster{}}, ""},
		{"installation of 128 bytes", Clusters{InstallationUID: long(128), CollectedAt: at, Clusters: []Cluster{}}, ""},
		{"installation of 129 bytes", Clusters{InstallationUID: long(129), CollectedAt: at, Clusters: []Cluster{}}, "incomplete cluster census"},
		{"no installation", Clusters{CollectedAt: at, Clusters: []Cluster{}}, "incomplete cluster census"},
		{"no collection time", Clusters{InstallationUID: "i", Clusters: []Cluster{}}, "incomplete cluster census"},
		{"no cluster list", Clusters{InstallationUID: "i", CollectedAt: at}, "incomplete cluster census"},
		{"10,000 clusters", Clusters{InstallationUID: "i", CollectedAt: at, Clusters: clusters(MaxItems)}, ""},
		{"10,001 clusters", Clusters{InstallationUID: "i", CollectedAt: at, Clusters: clusters(MaxItems + 1)}, "incomplete cluster census"},
		{"identity of 253 bytes", Clusters{InstallationUID: "i", CollectedAt: at, Clusters: []Cluster{{Namespace: long(253), Name: long(253), UID: long(253)}}}, ""},
		{"namespace of 254 bytes", Clusters{InstallationUID: "i", CollectedAt: at, Clusters: []Cluster{{Namespace: long(254), Name: "n", UID: "u"}}}, "invalid cluster identity"},
		{"name of 254 bytes", Clusters{InstallationUID: "i", CollectedAt: at, Clusters: []Cluster{{Namespace: "n", Name: long(254), UID: "u"}}}, "invalid cluster identity"},
		{"UID of 254 bytes", Clusters{InstallationUID: "i", CollectedAt: at, Clusters: []Cluster{{Namespace: "n", Name: "n", UID: long(254)}}}, "invalid cluster identity"},
		{"empty name", Clusters{InstallationUID: "i", CollectedAt: at, Clusters: []Cluster{{Namespace: "n", UID: "u"}}}, "invalid cluster identity"},
		{"two clusters in one namespace", Clusters{InstallationUID: "i", CollectedAt: at, Clusters: []Cluster{cluster("a"), {Namespace: "a", Name: "other", UID: "other"}}}, "invalid cluster identity"},
	} {
		t.Run("cluster census/"+tc.name, func(t *testing.T) {
			err := tc.census.Validate()
			if tc.reason == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tc.reason)
			}
		})
	}

	valid := func() Storage {
		return Storage{InstallationUID: "i", Cluster: cluster("a"), FSID: "fsid", CollectedAt: at, OSDs: []OSD{}}
	}
	for _, tc := range []struct {
		name   string
		change func(*Storage)
		reason string
	}{
		{"valid, no OSD", func(*Storage) {}, ""},
		{"unplaced OSD", func(s *Storage) { s.OSDs = []OSD{{ID: 0}} }, ""},
		{"OSD id 0 and node identities of 253 bytes", func(s *Storage) { s.OSDs = []OSD{{ID: 0, NodeUID: long(253), NodeName: long(253)}} }, ""},
		{"10,000 OSDs", func(s *Storage) { s.OSDs = osds(MaxItems) }, ""},
		{"10,001 OSDs", func(s *Storage) { s.OSDs = osds(MaxItems + 1) }, "incomplete capacity census"},
		{"no OSD list", func(s *Storage) { s.OSDs = nil }, "incomplete capacity census"},
		{"no FSID", func(s *Storage) { s.FSID = "" }, "incomplete capacity census"},
		{"FSID of 254 bytes", func(s *Storage) { s.FSID = long(254) }, "incomplete capacity census"},
		{"no collection time", func(s *Storage) { s.CollectedAt = time.Time{} }, "incomplete capacity census"},
		{"installation of 129 bytes", func(s *Storage) { s.InstallationUID = long(129) }, "incomplete capacity census"},
		{"cluster without UID", func(s *Storage) { s.Cluster.UID = "" }, "incomplete capacity census"},
		{"cluster without namespace", func(s *Storage) { s.Cluster.Namespace = "" }, "incomplete capacity census"},
		{"cluster without name", func(s *Storage) { s.Cluster.Name = "" }, "incomplete capacity census"},
		{"cluster identity of 253 bytes", func(s *Storage) { s.Cluster = Cluster{Namespace: long(253), Name: long(253), UID: long(253)} }, ""},
		{"cluster namespace of 254 bytes", func(s *Storage) { s.Cluster.Namespace = long(254) }, "incomplete capacity census"},
		{"cluster name of 254 bytes", func(s *Storage) { s.Cluster.Name = long(254) }, "incomplete capacity census"},
		{"cluster UID of 254 bytes", func(s *Storage) { s.Cluster.UID = long(254) }, "incomplete capacity census"},
		{"no installation", func(s *Storage) { s.InstallationUID = "" }, "incomplete capacity census"},
		{"negative OSD id", func(s *Storage) { s.OSDs = []OSD{{ID: -1}} }, "invalid OSD identity"},
		{"repeated OSD id", func(s *Storage) { s.OSDs = []OSD{{ID: 3}, {ID: 3, NodeUID: "n", NodeName: "n"}} }, "invalid OSD identity"},
		{"node UID without its name", func(s *Storage) { s.OSDs = []OSD{{ID: 0, NodeUID: "n"}} }, "invalid OSD identity"},
		{"node name without its UID", func(s *Storage) { s.OSDs = []OSD{{ID: 0, NodeName: "n"}} }, "invalid OSD identity"},
		{"node UID of 254 bytes", func(s *Storage) { s.OSDs = []OSD{{ID: 0, NodeUID: long(254), NodeName: "n"}} }, "invalid OSD identity"},
		{"node name of 254 bytes", func(s *Storage) { s.OSDs = []OSD{{ID: 0, NodeUID: "n", NodeName: long(254)}} }, "invalid OSD identity"},
	} {
		t.Run("storage census/"+tc.name, func(t *testing.T) {
			s := valid()
			tc.change(&s)
			err := s.Validate()
			if tc.reason == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tc.reason)
			}
		})
	}
}
