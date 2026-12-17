package capacity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/capacitywire"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Spec: docs/specs/capacity-census.md.

// censusNodes is the Node listing every placement case reads: node-z is a
// name pods and metadata can carry that the listing does not hold.
var censusNodes = map[string]string{"node-a": "uid-a", "node-b": "uid-b", "node-c": "uid-c"}

// osdPod is an OSD pod of namespace rook-ceph. label is its ceph-osd-id label
// ("" for none), node its spec.nodeName ("" unscheduled), phase its
// status.phase ("" none); deleting gives it a deletionTimestamp.
func osdPod(label, node, phase string, deleting bool) unstructured.Unstructured {
	p := capacityObject("rook-ceph-osd-"+label+"-"+node, "pod-"+label+"-"+node)
	p.SetNamespace("rook-ceph")
	labels := map[string]string{"app": "rook-ceph-osd"}
	if label != "" {
		labels["ceph-osd-id"] = label
	}
	p.SetLabels(labels)
	if node != "" {
		p.Object["spec"] = map[string]any{"nodeName": node}
	}
	if phase != "" {
		p.Object["status"] = map[string]any{"phase": phase}
	}
	if deleting {
		now := metav1.Now()
		p.SetDeletionTimestamp(&now)
	}
	return p
}

// placementReader is an installation with one CephCluster, rook-ceph/ceph,
// whose OSD pods are pods; other namespaces have none.
func placementReader(t *testing.T, pods ...unstructured.Unstructured) capacityLister {
	return capacityLister(func(_ context.Context, g schema.GroupVersionKind, o kube.ListOptions) (*unstructured.UnstructuredList, error) {
		list := &unstructured.UnstructuredList{}
		switch g.Kind {
		case "Namespace":
			list.Items = []unstructured.Unstructured{capacityObject("kube-system", "installation")}
		case "CephCluster":
			cl := capacityObject("ceph", "cluster-uid")
			cl.SetNamespace("rook-ceph")
			list.Items = []unstructured.Unstructured{cl}
		case "Pod":
			require.Equal(t, "app=rook-ceph-osd", o.LabelSelector)
			if o.Namespace == "rook-ceph" {
				list.Items = pods
			}
		default:
			return nil, fmt.Errorf("unexpected kind %s", g.Kind)
		}
		return list, nil
	})
}

func osdMetadataJSON(hosts map[int]string) json.RawMessage {
	type entry struct {
		ID       int    `json:"id"`
		Hostname string `json:"hostname"`
	}
	out := []entry{}
	for _, id := range slices.Sorted(maps.Keys(hosts)) {
		out = append(out, entry{ID: id, Hostname: hosts[id]})
	}
	raw, _ := json.Marshal(out)
	return raw
}

func osdMapJSON(ids ...int) json.RawMessage {
	type osd struct {
		ID int `json:"osd"`
	}
	osds := []osd{}
	for _, id := range ids {
		osds = append(osds, osd{ID: id})
	}
	raw, _ := json.Marshal(map[string]any{"fsid": "fsid-1", "osds": osds})
	return raw
}

// Criterion 6 and the OSD placement table: the Node each OSD is counted on.
// Pod placement beats osd metadata; two live pods on different Nodes make it
// unknown; finished, deleting and unscheduled pods are not live; a Node the
// listing does not hold is unknown without falling back.
func TestOSDPlacementTable(t *testing.T) {
	for _, tc := range []struct {
		name     string
		pods     []unstructured.Unstructured
		metadata map[int]string
		want     string // the Node osd.0 is counted on; "" unknown
	}{
		{"pod placement beats metadata", []unstructured.Unstructured{osdPod("0", "node-a", "Running", false)}, map[int]string{0: "node-b"}, "node-a"},
		{"metadata without a pod", nil, map[int]string{0: "node-b"}, "node-b"},
		{"neither pod nor metadata", nil, nil, ""},
		{"metadata without a hostname", nil, map[int]string{0: ""}, ""},
		{"live pods on two nodes are ambiguous", []unstructured.Unstructured{osdPod("0", "node-a", "Running", false), osdPod("0", "node-b", "Pending", false)}, map[int]string{0: "node-c"}, ""},
		{"ambiguity outlasts a third pod back on the first node", []unstructured.Unstructured{osdPod("0", "node-a", "Running", false), osdPod("0", "node-b", "Running", false), osdPod("0", "node-a", "Running", false)}, map[int]string{0: "node-a"}, ""},
		{"live pods on one node", []unstructured.Unstructured{osdPod("0", "node-a", "Running", false), osdPod("0", "node-a", "Pending", false)}, nil, "node-a"},
		{"a pending scheduled pod is live", []unstructured.Unstructured{osdPod("0", "node-a", "Pending", false)}, map[int]string{0: "node-b"}, "node-a"},
		{"an unknown phase is live", []unstructured.Unstructured{osdPod("0", "node-a", "Unknown", false)}, map[int]string{0: "node-b"}, "node-a"},
		{"no phase is live", []unstructured.Unstructured{osdPod("0", "node-a", "", false)}, map[int]string{0: "node-b"}, "node-a"},
		{"a succeeded pod is not live", []unstructured.Unstructured{osdPod("0", "node-a", "Succeeded", false)}, map[int]string{0: "node-b"}, "node-b"},
		{"a failed pod is not live", []unstructured.Unstructured{osdPod("0", "node-a", "Failed", false)}, map[int]string{0: "node-b"}, "node-b"},
		{"a deleting pod is not live", []unstructured.Unstructured{osdPod("0", "node-a", "Running", true)}, map[int]string{0: "node-b"}, "node-b"},
		{"an unscheduled pod is not live", []unstructured.Unstructured{osdPod("0", "", "Pending", false)}, map[int]string{0: "node-b"}, "node-b"},
		{"an unscheduled pod after a live one", []unstructured.Unstructured{osdPod("0", "node-a", "Running", false), osdPod("0", "", "Pending", false)}, map[int]string{0: "node-b"}, "node-a"},
		{"a deleting pod after a live one", []unstructured.Unstructured{osdPod("0", "node-a", "Running", false), osdPod("0", "node-b", "Running", true)}, nil, "node-a"},
		{"a finished pod elsewhere is no ambiguity", []unstructured.Unstructured{osdPod("0", "node-a", "Failed", false), osdPod("0", "node-b", "Running", false), osdPod("0", "node-c", "Running", true)}, nil, "node-b"},
		{"a pod without an OSD id counts for none", []unstructured.Unstructured{osdPod("", "node-a", "Running", false), osdPod("zero", "node-c", "Running", false)}, map[int]string{0: "node-b"}, "node-b"},
		{"another OSD's pod places nothing", []unstructured.Unstructured{osdPod("1", "node-a", "Running", false)}, nil, ""},
		{"a pod on a node the listing lacks is unknown", []unstructured.Unstructured{osdPod("0", "node-z", "Running", false)}, map[int]string{0: "node-b"}, ""},
		{"a metadata host the listing lacks is unknown", nil, map[int]string{0: "node-z"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
			c, err := Storage(t.Context(), placementReader(t, tc.pods...), "rook-ceph", osdMapJSON(0), osdMetadataJSON(tc.metadata), at, censusNodes)
			require.NoError(t, err)
			require.Equal(t, "installation", c.InstallationUID)
			require.Equal(t, capacitywire.Cluster{Namespace: "rook-ceph", Name: "ceph", UID: "cluster-uid"}, c.Cluster)
			require.Equal(t, "fsid-1", c.FSID)
			require.True(t, at.Equal(c.CollectedAt))
			require.Equal(t, []capacitywire.OSD{{ID: 0, NodeName: tc.want, NodeUID: censusNodes[tc.want]}}, c.OSDs)
		})
	}

	t.Run("one entry per OSD of the map, in its order", func(t *testing.T) {
		pods := []unstructured.Unstructured{osdPod("3", "node-a", "Running", false), osdPod("7", "node-b", "Running", false)}
		c, err := Storage(t.Context(), placementReader(t, pods...), "rook-ceph", osdMapJSON(7, 1, 3), osdMetadataJSON(map[int]string{1: "node-c", 9: "node-a"}), time.Now(), censusNodes)
		require.NoError(t, err)
		require.Equal(t, []capacitywire.OSD{
			{ID: 7, NodeName: "node-b", NodeUID: "uid-b"},
			{ID: 1, NodeName: "node-c", NodeUID: "uid-c"},
			{ID: 3, NodeName: "node-a", NodeUID: "uid-a"},
		}, c.OSDs, "osd.9 is only in metadata: not in the map, not in the census")
	})
}

// The fuzz inputs decode into OSD pods and osd metadata over OSDs 0-2 and the
// Nodes below; node-z is not in the Node listing.
var (
	fuzzNodes  = []string{"", "node-a", "node-b", "node-c", "node-z"}
	fuzzPhases = []string{"", "Pending", "Running", "Unknown", "Succeeded", "Failed"}
)

type fuzzPod struct {
	label, node, phase string
	deleting           bool
}

// decodePods reads two bytes per pod: the OSD id (0-2) and the node, then the
// phase, whether it is being deleted and whether its OSD id label is missing
// or not an integer.
func decodePods(raw []byte) []fuzzPod {
	var pods []fuzzPod
	for i := 0; i+1 < len(raw) && len(pods) < 32; i += 2 {
		a, b := raw[i], raw[i+1]
		p := fuzzPod{label: strconv.Itoa(int(a % 3)), node: fuzzNodes[int(a/3)%len(fuzzNodes)], phase: fuzzPhases[int(b)%len(fuzzPhases)], deleting: (b/6)%2 == 1}
		switch (b / 12) % 4 {
		case 1:
			p.label = ""
		case 2:
			p.label = "x" + p.label
		}
		pods = append(pods, p)
	}
	return pods
}

// decodeMetadata reads one byte per entry: the OSD id (0-2) and its hostname.
// Ceph reports one entry per OSD, so a repeated id is skipped.
func decodeMetadata(raw []byte) map[int]string {
	hosts := map[int]string{}
	for _, b := range raw {
		if _, seen := hosts[int(b%3)]; !seen {
			hosts[int(b%3)] = fuzzNodes[int(b/3)%len(fuzzNodes)]
		}
	}
	return hosts
}

// The placement invariant (capacity-census.md, Invariants): an OSD is
// counted on Node N only when every live pod of it runs on N, or, with no live
// pod, when its osd metadata hostname is N; and N is in the Node listing.
// Otherwise its placement is unknown.
func FuzzOSDPlacement(f *testing.F) {
	f.Add([]byte{3, 2}, []byte{6})                   // osd.0: a live pod on node-a, metadata node-b
	f.Add([]byte{3, 2, 6, 2}, []byte{9})             // osd.0: live pods on node-a and node-b
	f.Add([]byte{3, 4, 6, 8}, []byte{9, 4})          // osd.0: a succeeded pod, a deleting one; osd.1 metadata node-a
	f.Add([]byte{12, 2, 4, 14}, []byte{12, 1, 2})    // node-z, a missing label
	f.Add([]byte{}, []byte{3, 7, 11})                // metadata only
	f.Add([]byte{0, 2, 3, 26, 5, 38}, []byte{6, 10}) // unscheduled, a non-integer label
	f.Fuzz(func(t *testing.T, podBytes, metaBytes []byte) {
		pods := decodePods(podBytes)
		metadata := decodeMetadata(metaBytes)
		objects := make([]unstructured.Unstructured, 0, len(pods))
		for _, p := range pods {
			objects = append(objects, osdPod(p.label, p.node, p.phase, p.deleting))
		}
		c, err := Storage(context.Background(), placementReader(t, objects...), "rook-ceph", osdMapJSON(0, 1, 2), osdMetadataJSON(metadata), time.Now(), censusNodes)
		require.NoError(t, err)
		require.Len(t, c.OSDs, 3)
		for _, o := range c.OSDs {
			live := map[string]bool{}
			for _, p := range pods {
				if p.label == strconv.Itoa(o.ID) && p.node != "" && !p.deleting && p.phase != "Succeeded" && p.phase != "Failed" {
					live[p.node] = true
				}
			}
			want := ""
			switch {
			case len(live) == 1:
				for node := range live {
					want = node
				}
			case len(live) == 0:
				want = metadata[o.ID]
			}
			if censusNodes[want] == "" {
				want = ""
			}
			require.Equalf(t, capacitywire.OSD{ID: o.ID, NodeName: want, NodeUID: censusNodes[want]}, o, "pods %+v, metadata %v", pods, metadata)
		}
	})
}

// pagedNodes serves the Node listing in pages: each call answers the next
// page of pages, and calls counts them.
type pagedNodes struct {
	pages []*unstructured.UnstructuredList
	errs  []error
	calls int
	seen  []kube.ListOptions
}

func (p *pagedNodes) ListResources(_ context.Context, _ schema.GroupVersionKind, o kube.ListOptions) (*unstructured.UnstructuredList, error) {
	i := p.calls
	p.calls++
	p.seen = append(p.seen, o)
	if i >= len(p.pages) {
		return nil, fmt.Errorf("no page %d", i)
	}
	if i < len(p.errs) && p.errs[i] != nil {
		return nil, p.errs[i]
	}
	return p.pages[i], nil
}

func nodePage(rv, next string, names ...string) *unstructured.UnstructuredList {
	list := &unstructured.UnstructuredList{Object: map[string]any{}}
	for _, n := range names {
		list.Items = append(list.Items, capacityObject(n, "uid-"+n))
	}
	list.SetResourceVersion(rv)
	list.SetContinue(next)
	return list
}

// nodeNames is n Node names.
func nodeNames(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = "n" + strconv.Itoa(i)
	}
	return out
}

// boundedPages pages total Nodes 500 at a time under one resourceVersion.
func boundedPages(total int) []*unstructured.UnstructuredList {
	names := nodeNames(total)
	var pages []*unstructured.UnstructuredList
	for start := 0; start < total; start += 500 {
		end := min(start+500, total)
		next := ""
		if end < total {
			next = strconv.Itoa(end)
		}
		pages = append(pages, nodePage("9", next, names[start:end]...))
	}
	return pages
}

// Criterion 9: a census listing is used whole or not at all. Every page asks
// for at most 500 objects; a failed or missing page, a resourceVersion that
// changes between pages, a continue token that comes back, or more than
// 10,000 objects refuse the listing.
func TestCensusListingGuards(t *testing.T) {
	for _, tc := range []struct {
		name  string
		pages []*unstructured.UnstructuredList
		errs  []error
		calls int    // pages read before the refusal
		err   string // "" accepted
	}{
		{"one page", []*unstructured.UnstructuredList{nodePage("9", "", "a", "b")}, nil, 1, ""},
		{"pages under one version", []*unstructured.UnstructuredList{nodePage("9", "p2", "a"), nodePage("9", "", "b")}, nil, 2, ""},
		{"a page that fails", []*unstructured.UnstructuredList{nodePage("9", "p2", "a"), nil}, []error{nil, errors.New("etcd timeout")}, 2, "etcd timeout"},
		{"a missing page", []*unstructured.UnstructuredList{nodePage("9", "p2", "a"), nil}, nil, 2, "missing census page"},
		{"the version changes between pages", []*unstructured.UnstructuredList{nodePage("9", "p2", "a"), nodePage("10", "", "b")}, nil, 2, "census version changed"},
		{"a continue token comes back", []*unstructured.UnstructuredList{nodePage("9", "p2", "a"), nodePage("9", "p3", "b"), nodePage("9", "p2", "c"), nodePage("9", "p4", "d")}, nil, 3, "repeated census cursor"},
		{"exactly the bound", boundedPages(capacitywire.MaxItems), nil, capacitywire.MaxItems / 500, ""},
		{"one object over the bound", boundedPages(capacitywire.MaxItems + 1), nil, capacitywire.MaxItems/500 + 1, "capacity census exceeds bound"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := &pagedNodes{pages: tc.pages, errs: tc.errs}
			uids, err := NodeUIDs(t.Context(), reader)
			require.Equal(t, tc.calls, reader.calls, "pages read")
			for _, o := range reader.seen {
				require.EqualValues(t, 500, o.Limit)
				require.True(t, o.SinglePage)
			}
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				require.Nil(t, uids)
				return
			}
			require.NoError(t, err)
			want := 0
			for _, p := range tc.pages {
				want += len(p.Items)
			}
			require.Len(t, uids, want)
		})
	}
}

// clustersReader is an installation whose Namespace and CephCluster listings
// answer namespaces and clusters, or fail with clusterErr.
func clustersReader(namespaces, clusters []unstructured.Unstructured, clusterErr error) capacityLister {
	return capacityLister(func(_ context.Context, g schema.GroupVersionKind, o kube.ListOptions) (*unstructured.UnstructuredList, error) {
		switch g.Kind {
		case "Namespace":
			if o.FieldSelector != "metadata.name=kube-system" {
				return nil, fmt.Errorf("the census reads kube-system only, got %q", o.FieldSelector)
			}
			return &unstructured.UnstructuredList{Items: namespaces}, nil
		case "CephCluster":
			if clusterErr != nil {
				return nil, clusterErr
			}
			return &unstructured.UnstructuredList{Items: clusters}, nil
		}
		return nil, fmt.Errorf("unexpected kind %s", g.Kind)
	})
}

func cephCluster(namespace, name, uid string) unstructured.Unstructured {
	c := capacityObject(name, uid)
	c.SetNamespace(namespace)
	return c
}

// Criteria 2 and 4: the cluster census is the kube-system Namespace's UID and
// every CephCluster; without one installation identity, with a failed
// CephCluster listing or past a wire bound it is refused.
func TestCensusInstallationAndClusters(t *testing.T) {
	kubeSystem := []unstructured.Unstructured{capacityObject("kube-system", "installation")}
	t.Run("every CephCluster under the installation", func(t *testing.T) {
		clusters := []unstructured.Unstructured{cephCluster("rook-ceph", "prod", "uid-1"), cephCluster("rook-ext", "ext", "uid-2")}
		before := time.Now()
		c, err := Clusters(t.Context(), clustersReader(kubeSystem, clusters, nil))
		require.NoError(t, err)
		require.Equal(t, "installation", c.InstallationUID)
		require.Equal(t, []capacitywire.Cluster{{Namespace: "rook-ceph", Name: "prod", UID: "uid-1"}, {Namespace: "rook-ext", Name: "ext", UID: "uid-2"}}, c.Clusters)
		require.False(t, c.CollectedAt.Before(before))
	})
	for _, tc := range []struct {
		name       string
		namespaces []unstructured.Unstructured
		clusters   []unstructured.Unstructured
		clusterErr error
	}{
		{"no kube-system Namespace", nil, nil, nil},
		{"a kube-system Namespace without a UID", []unstructured.Unstructured{capacityObject("kube-system", "")}, nil, nil},
		{"two kube-system Namespaces", append(slices.Clone(kubeSystem), capacityObject("kube-system", "other")), nil, nil},
		{"an installation UID over 128 bytes", []unstructured.Unstructured{capacityObject("kube-system", strings.Repeat("u", 129))}, nil, nil},
		{"a failed CephCluster listing", kubeSystem, nil, errors.New("forbidden")},
		{"two CephClusters in one namespace", kubeSystem, []unstructured.Unstructured{cephCluster("rook-ceph", "a", "uid-a"), cephCluster("rook-ceph", "b", "uid-b")}, nil},
		{"a CephCluster without a UID", kubeSystem, []unstructured.Unstructured{cephCluster("rook-ceph", "a", "")}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Clusters(t.Context(), clustersReader(tc.namespaces, tc.clusters, tc.clusterErr))
			require.Error(t, err)
		})
	}
}

// Criterion 7: the storage census is refused whole: an unreadable OSD map or
// osd metadata, a namespace without a CephCluster, a cluster census that
// cannot be built, or a repeated OSD id.
func TestStorageCensusRefusals(t *testing.T) {
	good := placementReader(t)
	for _, tc := range []struct {
		name      string
		reader    Reader
		namespace string
		dump      json.RawMessage
		metadata  json.RawMessage
	}{
		{"the OSD map was not read", good, "rook-ceph", nil, osdMetadataJSON(nil)},
		{"osd metadata was not read", good, "rook-ceph", osdMapJSON(0), nil},
		{"osd metadata is not a list", good, "rook-ceph", osdMapJSON(0), json.RawMessage(`{"id":0}`)},
		{"a namespace without a CephCluster", good, "rook-other", osdMapJSON(0), osdMetadataJSON(nil)},
		{"the cluster census cannot be built", clustersReader(nil, nil, nil), "rook-ceph", osdMapJSON(0), osdMetadataJSON(nil)},
		{"one OSD id twice", good, "rook-ceph", osdMapJSON(0, 0), osdMetadataJSON(nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Storage(t.Context(), tc.reader, tc.namespace, tc.dump, tc.metadata, time.Now(), censusNodes)
			require.Error(t, err)
		})
	}
}
