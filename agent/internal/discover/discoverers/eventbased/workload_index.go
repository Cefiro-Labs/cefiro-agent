package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/operatorcontainer"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephstack"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// workloadIndex holds the Deployment and DaemonSet reads that ONE full scan
// needs, and the ClusterRoleBinding read that corroborates an operator
// (operatorAccountBound), fetched at most once each and served from memory
// afterwards.
//
// What it keeps is bounded by what its callers use, never by the cluster:
//
//   - operatorDeployments walks the cluster-wide Deployment listing page by
//     page as metadata only and retains only the operator candidates (a Rook
//     operator label variant or a ceph-csi controller-manager name), whose
//     full objects it takes from their namespaces' listings below.
//     scanRookOperators and scanCSIOperators read it. A label selector would
//     not make the apiserver's work smaller (labels are not indexed), so one
//     unselected walk plus in-memory matching replaces the four selector reads.
//   - deploymentsIn / daemonSetsIn list ONE namespace (the tracked Rook/CSI
//     namespaces and the namespaces holding CSI Driver CRs), cached per
//     namespace. Namespaced lists are served from the apiserver's namespace
//     index, so they are not cluster walks.
//   - operatorAccountBound walks the ClusterRoleBindings page by page, only
//     when an operator candidate needs them as evidence, and retains only the
//     ServiceAccount subjects an operator signature can name.
//
// It used to hold the whole cluster-wide Deployment and DaemonSet listings in
// memory. On a large cluster that crossed kube.MaxPagedListBytes, the listing
// failed, and every scan was partial forever: no trailer, no stale cleanup, and
// no published Rook namespaces, so the event scan, the workload watchers and
// logtail never started while the agent looked online.
//
// Not safe for concurrent use, and does not need to be: runFullScan drives every
// source sequentially on one goroutine.
type workloadIndex struct {
	d   *EventBasedCephDiscoverer
	ctx context.Context
	// rec records the index's completed listings (scanRun.idxListings).
	rec *listingRecorder

	operators          []unstructured.Unstructured
	deploymentsScanned int
	opErr              error
	opLoaded           bool

	deploymentsByNS map[string]nsListing
	daemonSetsByNS  map[string]nsListing

	// bound is the operator ServiceAccounts (isOperatorAccount) a
	// ClusterRoleBinding binds, as "namespace/name", read on first use
	// (operatorAccountBound); boundErr is what ended that read.
	bound       map[string]struct{}
	boundErr    error
	boundLoaded bool
}

// nsListing is one namespace's listing, or the error that ended it. An error is
// cached too: a failed listing is not retried within the same scan.
type nsListing struct {
	items []unstructured.Unstructured
	err   error
}

var (
	deploymentGVK         = schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}
	daemonSetGVK          = schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "DaemonSet"}
	clusterRoleBindingGVK = schema.GroupVersionKind{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRoleBinding"}
)

func newWorkloadIndex(ctx context.Context, d *EventBasedCephDiscoverer, rec *listingRecorder) *workloadIndex {
	return &workloadIndex{
		d: d, ctx: ctx, rec: rec,
		deploymentsByNS: map[string]nsListing{},
		daemonSetsByNS:  map[string]nsListing{},
	}
}

// isOperatorCandidate reports whether a Deployment is one the operator scans
// may report: a Rook operator label variant or a ceph-csi controller-manager.
func isOperatorCandidate(obj *unstructured.Unstructured) bool {
	return operatorKind(obj) != ""
}

// operatorKind is the one classification of an operator Deployment: the
// virtual kind it is stored under, or "" for any other Deployment. A ceph-csi
// controller-manager (isCSIOperatorName) is a "CSIOperator", checked first: a
// Rook-deployed ceph-csi-operator can carry Rook labels too. Otherwise a Rook
// operator label variant (rookOperatorSelectors) makes it a "RookOperator".
// The full scan (scanRookOperators, scanCSIOperators), the watch upsert
// (processResourceEvent) and the watch deletion (handleResourceDeletion) all
// ask this function, so a Deployment is never stored under a kind its deletion
// does not name: the scan used to keep a labelled ceph-csi controller-manager
// as both operators, and its deletion left the RookOperator row behind.
func operatorKind(obj *unstructured.Unstructured) string {
	switch {
	case isCSIOperatorName(obj.GetName()):
		return "CSIOperator"
	case matchesAnySelector(obj, rookOperatorMatchers):
		return "RookOperator"
	}
	return ""
}

// rookOperatorAccount is the ServiceAccount the Rook operator runs as, in its
// upstream manifests and Helm chart alike; the ceph-csi-operator's are named
// csiOperatorAccountPrefix… (ceph-csi in Cefiro's bundle,
// ceph-csi-operator-controller-manager upstream).
const (
	rookOperatorAccount      = "rook-ceph-system"
	csiOperatorAccountPrefix = "ceph-csi"
)

// isOperatorAccount reports whether a ServiceAccount name is one an operator
// signature can name (operatorSignature).
func isOperatorAccount(name string) bool {
	return name == rookOperatorAccount || strings.HasPrefix(name, csiOperatorAccountPrefix)
}

// operatorSignature returns the ServiceAccount an operator candidate of kind
// (operatorKind) runs as when its pod template runs the operator's own image
// under the operator's ServiceAccount, and "" otherwise. The Rook operator
// runs a rook/ceph image as rook-ceph-system; the ceph-csi-operator runs a
// ceph-csi-operator image as a ServiceAccount named ceph-csi…. An image is
// matched by its repository path, whatever registry or mirror serves it.
//
// Both are plain strings of the Deployment's spec: anyone who may create a
// Deployment can write them, and the apiserver checks neither that the
// ServiceAccount exists nor that the pods ever run. So the signature only
// names the account; what corroborates the operator is a ClusterRoleBinding
// that binds that account of its namespace (operatorEvidence.admit,
// docs/specs/agent-data-scope.md criterion 11).
func operatorSignature(kind string, obj *unstructured.Unstructured) string {
	account, _, _ := unstructured.NestedString(obj.Object, "spec", "template", "spec", "serviceAccountName")
	if account == "" {
		account, _, _ = unstructured.NestedString(obj.Object, "spec", "template", "spec", "serviceAccount")
	}
	var profile operatorcontainer.Profile
	switch kind {
	case "RookOperator":
		if account != rookOperatorAccount {
			return ""
		}
		profile = operatorcontainer.Rook
	case "CSIOperator":
		if !strings.HasPrefix(account, csiOperatorAccountPrefix) {
			return ""
		}
		profile = operatorcontainer.CSI
	default:
		return ""
	}
	containers, _, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "containers")
	for _, c := range containers {
		container, _ := c.(map[string]interface{})
		image, _, _ := unstructured.NestedString(container, "image")
		if profile.MatchesImage(image) {
			return account
		}
	}
	return ""
}

// cephStackWorkload reports whether the workload read model reports a Pod,
// Deployment or DaemonSet (docs/specs/agent-data-scope.md): an operator
// Deployment (operatorKind), or a workload of the Rook/Ceph stack by its own
// name and labels or, for a Deployment or DaemonSet, by its name and its pod
// template's labels. cephstack.Workload is the predicate logtail ships logs
// by, so another team's workload sharing a tracked namespace is neither
// reported nor read.
func cephStackWorkload(obj *unstructured.Unstructured) bool {
	if operatorKind(obj) != "" || cephstack.Workload(obj.GetName(), obj.GetLabels()) {
		return true
	}
	template, _, _ := unstructured.NestedStringMap(obj.Object, "spec", "template", "metadata", "labels")
	return len(template) > 0 && cephstack.Workload(obj.GetName(), template)
}

// isWorkloadKind reports whether gvk is a kind of the workload read model:
// the kinds the per-namespace workload watchers watch (workloadWatchGVKs).
func isWorkloadKind(gvk schema.GroupVersionKind) bool {
	for _, w := range workloadWatchGVKs {
		if w.GroupKind() == gvk.GroupKind() {
			return true
		}
	}
	return false
}

// stream walks one listing page by page, handing each item to keep. It only
// walks Deployment and DaemonSet, which are built in: a kind unknown to
// discovery (CRDNotFoundError) is a broken discovery, never an absent kind, so
// any listing error fails the walk (kube.ConfirmAbsent).
func (w *workloadIndex) stream(gvk schema.GroupVersionKind, namespace string, keep func(*unstructured.Unstructured)) error {
	return w.d.forEachResourcePage(w.ctx, w.rec, gvk, kube.ListOptions{Namespace: namespace}, func(page *unstructured.UnstructuredList) error {
		for i := range page.Items {
			keep(&page.Items[i])
		}
		return nil
	})
}

// operatorDeployments returns the cluster's operator-candidate Deployments as
// full objects, loading them on first use.
func (w *workloadIndex) operatorDeployments() ([]unstructured.Unstructured, error) {
	if !w.opLoaded {
		w.opLoaded = true
		w.operators, w.opErr = w.loadOperators()
	}
	return w.operators, w.opErr
}

// loadOperators finds the operator candidates in two reads. The cluster-wide
// walk lists metadata only (kube.ListOptions.MetadataOnly): candidates are
// told apart by name and labels, so no Deployment's spec, pod template or
// status crosses the wire for it. Their full objects then come from the
// listing of each namespace that holds one (deploymentsIn), which the
// workloads of that namespace read anyway, and are classified again there, so
// a Deployment that changed in between is taken as it is now. A failed walk,
// or a failed listing of a candidate's namespace, fails both operator scans
// as the walk always did: a live operator missing from a complete snapshot
// would let the stale sweep delete its row.
//
// The walk is the cluster-wide Deployment listing the operator watchers resume
// from (scan-cycle criterion 18). It is never newer than the namespace
// listings the scan sends the operators from, so a change between the two
// reaches the watch, where an operator Deployment only queues a scan.
func (w *workloadIndex) loadOperators() ([]unstructured.Unstructured, error) {
	var namespaces []string
	candidateNS := map[string]bool{}
	scanned := 0
	err := w.d.forEachResourcePage(w.ctx, w.rec, deploymentGVK, kube.ListOptions{MetadataOnly: true}, func(page *unstructured.UnstructuredList) error {
		for i := range page.Items {
			scanned++
			if ns := page.Items[i].GetNamespace(); isOperatorCandidate(&page.Items[i]) && !candidateNS[ns] {
				candidateNS[ns] = true
				namespaces = append(namespaces, ns)
			}
		}
		return nil
	})
	w.deploymentsScanned = scanned
	if err != nil {
		return nil, err
	}
	var operators []unstructured.Unstructured
	for _, ns := range namespaces {
		deps, err := w.deploymentsIn(ns)
		if err != nil {
			return nil, fmt.Errorf("listing the operator candidates in %q: %w", ns, err)
		}
		for i := range deps {
			if isOperatorCandidate(&deps[i]) {
				operators = append(operators, deps[i])
			}
		}
	}
	return operators, nil
}

// operatorAccountBound reports whether a ClusterRoleBinding binds the
// ServiceAccount account of namespace. That is the evidence an operator-only
// namespace needs (docs/specs/agent-data-scope.md criterion 11): creating a
// ClusterRoleBinding takes cluster-level RBAC, which a namespace's tenants do
// not hold, while the Deployment's image and ServiceAccount name are theirs
// to write. The cluster's ClusterRoleBindings are read once per scan, on
// first use, keeping only the subjects an operator signature can name.
//
// An agent the chart did not grant the read (rbac.operatorInstall.enabled is
// false) has no such evidence: a Forbidden listing is read as no binding, so
// the scan stays complete and only a CephCluster or the CSI CRs admit an
// operator there. Any other failure is returned, and fails the operator scan
// that asked, as a failed Deployment walk does: a "complete" scan without a
// live operator would let the stale sweep delete its row.
func (w *workloadIndex) operatorAccountBound(namespace, account string) (bool, error) {
	if !w.boundLoaded {
		w.boundLoaded = true
		w.bound, w.boundErr = w.loadOperatorBindings()
	}
	if w.boundErr != nil {
		return false, w.boundErr
	}
	_, ok := w.bound[namespace+"/"+account]
	return ok, nil
}

// sharedReadFailed reports whether err is the failure of a read both operator
// scans share: the Deployment walk or the ClusterRoleBinding read.
func (w *workloadIndex) sharedReadFailed(err error) bool {
	return w.opErr != nil && errors.Is(err, w.opErr) || w.boundErr != nil && errors.Is(err, w.boundErr)
}

// loadOperatorBindings lists the ClusterRoleBindings page by page and keeps
// the ServiceAccount subjects isOperatorAccount accepts. No watch resumes
// from the listing, so it records none.
func (w *workloadIndex) loadOperatorBindings() (map[string]struct{}, error) {
	bound := map[string]struct{}{}
	err := w.d.forEachResourcePage(w.ctx, nil, clusterRoleBindingGVK, kube.ListOptions{}, func(page *unstructured.UnstructuredList) error {
		for i := range page.Items {
			subjects, _, _ := unstructured.NestedSlice(page.Items[i].Object, "subjects")
			for _, s := range subjects {
				subject, _ := s.(map[string]interface{})
				kind, _, _ := unstructured.NestedString(subject, "kind")
				name, _, _ := unstructured.NestedString(subject, "name")
				namespace, _, _ := unstructured.NestedString(subject, "namespace")
				if kind == "ServiceAccount" && namespace != "" && isOperatorAccount(name) {
					bound[namespace+"/"+name] = struct{}{}
				}
			}
		}
		return nil
	})
	switch {
	case apierrors.IsForbidden(err):
		w.d.logger.Info("full scan: ClusterRoleBindings not readable, so only a CephCluster or the csi.ceph.io CRs admit an operator outside their namespaces", "error", err)
		return map[string]struct{}{}, nil
	case err != nil:
		return nil, fmt.Errorf("listing ClusterRoleBindings for operator evidence: %w", err)
	}
	return bound, nil
}

func (w *workloadIndex) listIn(cache map[string]nsListing, gvk schema.GroupVersionKind, namespace string) ([]unstructured.Unstructured, error) {
	if namespace == "" {
		// An empty namespace would silently become the cluster-wide listing this
		// index exists to avoid.
		return nil, fmt.Errorf("%s listing needs a namespace", gvk.Kind)
	}
	if got, ok := cache[namespace]; ok {
		return got.items, got.err
	}
	var items []unstructured.Unstructured
	err := w.stream(gvk, namespace, func(obj *unstructured.Unstructured) {
		items = append(items, *obj)
	})
	if err != nil {
		items = nil
	}
	cache[namespace] = nsListing{items: items, err: err}
	return items, err
}

// deploymentsIn returns the Deployments in one namespace.
func (w *workloadIndex) deploymentsIn(namespace string) ([]unstructured.Unstructured, error) {
	return w.listIn(w.deploymentsByNS, deploymentGVK, namespace)
}

// daemonSetsIn returns the DaemonSets in one namespace.
func (w *workloadIndex) daemonSetsIn(namespace string) ([]unstructured.Unstructured, error) {
	return w.listIn(w.daemonSetsByNS, daemonSetGVK, namespace)
}

// matchesAnySelector reports whether obj satisfies at least one of the given
// label selectors. Parsing uses apimachinery's own selector implementation, so
// the client-side match is identical to what the apiserver would have done for
// a LabelSelector list option. An unparseable selector is a programming error in
// the literal list below, so it simply never matches.
func matchesAnySelector(obj *unstructured.Unstructured, selectors []labels.Selector) bool {
	set := labels.Set(obj.GetLabels())
	for _, sel := range selectors {
		if sel != nil && sel.Matches(set) {
			return true
		}
	}
	return false
}

// parseSelectors turns the literal selector strings into matchers once. The
// inputs are package literals, so an unparseable one is a programming error: it
// is dropped and simply never matches.
func parseSelectors(raw []string) []labels.Selector {
	out := make([]labels.Selector, 0, len(raw))
	for _, s := range raw {
		sel, err := labels.Parse(s)
		if err != nil {
			continue
		}
		out = append(out, sel)
	}
	return out
}

// rookOperatorSelectors is the ONE list of label variants that identify the Rook
// operator Deployment. Rook carries different label sets across install methods,
// so all four are tried. Two places consume it — operatorKind, which the full
// scan and the event path share, and the watch registration (startWatchers, one
// watcher per variant because K8s label selectors cannot express OR). Keeping
// separate copies produced a silent split-brain the moment one gained a
// variant: the operator is discovered by the scan but its delete emits no
// tombstone.
var rookOperatorSelectors = []string{
	"operator=rook",
	"app=rook-ceph-operator",
	"app.kubernetes.io/name=rook-ceph-operator",
	"app.kubernetes.io/component=operator,app.kubernetes.io/part-of=rook-ceph",
}

// rookOperatorMatchers is the parsed form of the list above, built once.
var rookOperatorMatchers = parseSelectors(rookOperatorSelectors)

// workloadNameHas is a small readability helper for the substring name tests the
// CSI rollups do.
func workloadNameHas(obj *unstructured.Unstructured, substr string) bool {
	return strings.Contains(strings.ToLower(obj.GetName()), substr)
}

// cephCSIWorkload reports whether a workload in the CSI operator's namespace is
// part of the Ceph-CSI fleet, so another provider's plugin or provisioner living
// there never moves the fleet verdict. Identity, not role words alone: the
// workload is owned by a ceph-csi-operator Driver, is named for a Ceph driver
// (rbd, cephfs, nfsplugin, or "<driver>.csi.ceph.com-ctrlplugin/-nodeplugin"),
// or carries the app label Rook's CSI workloads use.
func cephCSIWorkload(obj *unstructured.Unstructured) bool {
	for _, ref := range obj.GetOwnerReferences() {
		if ref.Kind == "Driver" && strings.HasPrefix(ref.APIVersion, "csi.ceph.io/") {
			return true
		}
	}
	name := strings.ToLower(obj.GetName())
	app := obj.GetLabels()["app"]
	for _, driver := range []string{"rbd", "cephfs", "nfs"} {
		legacy := "csi-" + driver + "plugin"
		if name == legacy || name == legacy+"-provisioner" || app == legacy || app == legacy+"-provisioner" {
			return true
		}
		if driver != "nfs" && name == driver+"-provisioner" {
			return true
		}
		for _, role := range []string{"ctrlplugin", "nodeplugin"} {
			canonical := driver + ".csi.ceph.com-" + role
			if name == canonical || strings.HasSuffix(name, "."+canonical) {
				return true
			}
		}
	}
	return false
}
