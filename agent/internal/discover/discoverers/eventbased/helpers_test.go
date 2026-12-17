package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// absentCRD models the direct CRD read finding no CRD: a fake that answers
// CRDNotFoundError only for kinds that really are not installed confirms the
// absence. A fake that scripts the check declares its own ConfirmKindAbsent
// (confirmingRM, noConfirmerRM), for instance to model a reader that cannot
// confirm (the CRD exists, its read fails, there is no direct CRD read): its
// error makes the scan fail the absence closed.
type absentCRD struct{}

func (absentCRD) ConfirmKindAbsent(context.Context, schema.GroupVersionKind) error {
	return nil
}

// fakeObserver is the package's apiserver: the read port the discoverer takes
// (kube.ResourceObserver: list, watch and the CRD absence check), with no
// mutations because discovery has none. The zero value is an empty cluster
// with quiet watches.
//
// A listing serves items[kind] scoped like the apiserver: opts.Namespace (""
// is every namespace), the label selector and a metadata.name or
// metadata.namespace field selector; a MetadataOnly listing serves each item's
// apiVersion, kind and metadata alone, as PartialObjectMetadata does. A kind in listErr fails with that error;
// a kind in noCRD answers CRDNotFoundError, whose absence absentCRD confirms.
// Limit and Continue page the matching items as one consistent snapshot, and
// every page carries resourceVersion when it is set. Each listing is counted
// per kind (listCount). A watch is a FakeWatcher that never emits.
//
// A fake with scripted behaviour (watch streams, slowness, panics, call
// records, a cost model) embeds fakeObserver and declares only the method it
// scripts.
type fakeObserver struct {
	absentCRD
	items           map[string][]unstructured.Unstructured
	listErr         map[string]error
	noCRD           map[string]bool
	resourceVersion string

	mu    sync.Mutex
	lists map[string]int
}

var _ kube.ResourceObserver = (*fakeObserver)(nil)

// set replaces the items of one kind, for a cluster that changes under a
// running discoverer.
func (f *fakeObserver) set(kind string, items ...unstructured.Unstructured) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.items == nil {
		f.items = map[string][]unstructured.Unstructured{}
	}
	f.items[kind] = items
}

// listCount is how many listings of kind were served, pages included.
func (f *fakeObserver) listCount(kind string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lists[kind]
}

// totalListCount is how many listings were served across every kind.
func (f *fakeObserver) totalListCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	total := 0
	for _, n := range f.lists {
		total += n
	}
	return total
}

func (f *fakeObserver) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lists == nil {
		f.lists = map[string]int{}
	}
	f.lists[gvk.Kind]++
	if err := f.listErr[gvk.Kind]; err != nil {
		return nil, err
	}
	if f.noCRD[gvk.Kind] {
		return nil, &kube.CRDNotFoundError{GVK: gvk, Err: errors.New("no matches for kind")}
	}
	matched, err := matchingItems(f.items[gvk.Kind], opts)
	if err != nil {
		return nil, err
	}
	start := 0
	if opts.Continue != "" {
		if start, err = strconv.Atoi(opts.Continue); err != nil || start < 0 || start > len(matched) {
			return nil, fmt.Errorf("invalid continue token %q", opts.Continue)
		}
	}
	end := len(matched)
	if opts.Limit > 0 && int64(end-start) > opts.Limit {
		end = start + int(opts.Limit)
	}
	page := matched[start:end]
	if opts.MetadataOnly {
		page = metadataOnly(page)
	}
	list := &unstructured.UnstructuredList{Object: map[string]interface{}{}, Items: page}
	list.SetAPIVersion(gvk.GroupVersion().String())
	list.SetKind(gvk.Kind + "List")
	if f.resourceVersion != "" {
		list.SetResourceVersion(f.resourceVersion)
	}
	if end < len(matched) {
		list.SetContinue(strconv.Itoa(end))
	}
	return list, nil
}

func (f *fakeObserver) WatchResources(context.Context, schema.GroupVersionKind, kube.ListOptions) (watch.Interface, error) {
	return watch.NewFake(), nil
}

// metadataOnly is items as a metadata-only listing serves them: apiVersion,
// kind and metadata, in new objects.
func metadataOnly(items []unstructured.Unstructured) []unstructured.Unstructured {
	out := make([]unstructured.Unstructured, len(items))
	for i := range items {
		out[i].Object = map[string]interface{}{"apiVersion": items[i].GetAPIVersion(), "kind": items[i].GetKind()}
		if meta, ok := items[i].Object["metadata"]; ok {
			out[i].Object["metadata"] = meta
		}
	}
	return out
}

// matchingItems is what an apiserver listing of items returns for opts'
// namespace and selectors, in a slice of its own.
func matchingItems(items []unstructured.Unstructured, opts kube.ListOptions) ([]unstructured.Unstructured, error) {
	labelSel, err := labels.Parse(opts.LabelSelector)
	if err != nil {
		return nil, err
	}
	fieldSel, err := fields.ParseSelector(opts.FieldSelector)
	if err != nil {
		return nil, err
	}
	out := make([]unstructured.Unstructured, 0, len(items))
	for i := range items {
		it := &items[i]
		if opts.Namespace != "" && it.GetNamespace() != opts.Namespace {
			continue
		}
		if !labelSel.Matches(labels.Set(it.GetLabels())) {
			continue
		}
		if !fieldSel.Matches(fields.Set{"metadata.name": it.GetName(), "metadata.namespace": it.GetNamespace()}) {
			continue
		}
		out = append(out, *it)
	}
	return out, nil
}

// markRunning makes d act as a started discoverer for the paths that need one
// (NotifyResourcePatched): its run's context and the running flag. The cancel
// it returns stops that run, as Stop would.
func markRunning(d *EventBasedCephDiscoverer) context.CancelFunc {
	d.runCtx, d.runCancel = context.WithCancel(context.Background())
	d.running.Store(true)
	return d.runCancel
}

// setRookNamespaces publishes a tracked namespace set, none of it
// operator-only, as a scan would.
func (d *EventBasedCephDiscoverer) setRookNamespaces(set map[string]struct{}) {
	d.publishTrackedNamespaces(set, nil, nil)
}

// clusterEvidence is operator evidence of CephClusters in namespaces, which
// admits every operator candidate there.
func clusterEvidence(namespaces ...string) *operatorEvidence {
	ev := newOperatorEvidence()
	for _, ns := range namespaces {
		ev.clusters[ns] = struct{}{}
	}
	return ev
}

// setStorageNamespaces publishes a storage allowlist as a scan would.
func (d *EventBasedCephDiscoverer) setStorageNamespaces(set map[string]map[string]string) {
	d.updateScope(func(s *scanScope) { s.storageObjects = set })
}

// setStorageClasses publishes the storage classes as a scan would.
func (d *EventBasedCephDiscoverer) setStorageClasses(classes map[string]bool) {
	d.updateScope(func(s *scanScope) { s.storageClasses = classes })
}

// scanOnce runs one full scan of d, handing its sets to emit, and fails the
// test when the scan errors. It reports whether the scan was partial.
func scanOnce(t testing.TB, ctx context.Context, d *EventBasedCephDiscoverer, emit func(*core.ChangeSet) error) bool {
	t.Helper()
	partial, err := d.runFullScan(ctx, emit)
	if err != nil {
		t.Fatalf("full scan: %v", err)
	}
	return partial
}

// changeData is a change's document: the full-scan batcher keeps it encoded
// (RawJSON), the other paths decoded (Data).
func changeData(t testing.TB, c core.ResourceChange) map[string]interface{} {
	t.Helper()
	if c.RawJSON == nil {
		data, _ := c.Data.(map[string]interface{})
		return data
	}
	data, err := resourcewire.Decode(c.RawJSON)
	if err != nil {
		t.Fatalf("%s %s: undecodable raw_json: %v", c.Identifier.Kind, c.Identifier.Name, err)
	}
	return data
}
