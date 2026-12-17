package eventbased

import (
	"errors"
	"maps"
	"sort"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// Watch resumption (scan-cycle spec, criterion 18).
//
// A watch that starts from "now" misses whatever changed since the last
// listing, so it used to queue a full scan on every connection. On a large
// cluster each of ~20 watchers is timed out by the apiserver every few minutes,
// which turned 12 scheduled scans an hour into about 60. A watch that resumes
// from a known resourceVersion misses nothing, so it needs no scan:
//
//   - a reconnect resumes from the last resourceVersion its previous watch
//     delivered (events and bookmarks);
//   - a first connection starts from the resourceVersion of the scan's
//     complete listing of the same collection, recorded here.
//
// Only a watch that cannot resume (no covering listing, an unknown version, or
// one the apiserver has compacted past: 410 Gone/Expired) starts from "now"
// and queues the reconciling scan, so a gap that cannot be resumed is still
// reconciled by a full scan.

// listingKey names a listed collection: a kind (any version; resourceVersions
// are shared by every version of a resource), a namespace ("" = all) and the
// selectors the listing used.
type listingKey struct {
	group, kind, namespace, label, field string
}

func newListingKey(gvk schema.GroupVersionKind, opts kube.ListOptions) listingKey {
	return listingKey{group: gvk.Group, kind: gvk.Kind, namespace: opts.Namespace, label: opts.LabelSelector, field: opts.FieldSelector}
}

// listingRecorder collects the listings one scan completed. It is owned by the
// scan goroutine, handed to each listing that records into it, and published
// only after every batch was emitted.
type listingRecorder struct {
	versions map[listingKey]string
	// absent is the kinds a source confirmed absent (listPresent), reported in
	// the full-scan trailer's kind availability.
	absent map[schema.GroupKind]struct{}
}

func newListingRecorder() *listingRecorder {
	return &listingRecorder{versions: map[listingKey]string{}}
}

// merge adds another recorder's listings: a scan source's, once the source
// succeeded.
func (r *listingRecorder) merge(o *listingRecorder) {
	maps.Copy(r.versions, o.versions)
	for gk := range o.absent {
		r.noteAbsent(gk)
	}
}

// noteAbsent records a kind whose CRD kube.ConfirmAbsent confirmed absent. A
// nil recorder records nothing.
func (r *listingRecorder) noteAbsent(gk schema.GroupKind) {
	if r == nil {
		return
	}
	if r.absent == nil {
		r.absent = map[schema.GroupKind]struct{}{}
	}
	r.absent[gk] = struct{}{}
}

// confirmedAbsent returns the recorded absent kinds sorted by group, then
// kind, each once.
func (r *listingRecorder) confirmedAbsent() []schema.GroupKind {
	if r == nil {
		return nil
	}
	out := make([]schema.GroupKind, 0, len(r.absent))
	for gk := range r.absent {
		out = append(out, gk)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Group != out[j].Group {
			return out[i].Group < out[j].Group
		}
		return out[i].Kind < out[j].Kind
	})
	return out
}

// note records that the collection was listed completely at version. A nil
// recorder (a listing no watch resumes from) records nothing, and a listing
// without a version (test fakes) covers nothing.
func (r *listingRecorder) note(gvk schema.GroupVersionKind, opts kube.ListOptions, version string) {
	if r == nil || version == "" {
		return
	}
	r.versions[newListingKey(gvk, opts)] = version
}

// publishListings makes a scan's completed listings available to watchers.
// A newer scan's listing replaces an older one of the same collection.
func (d *EventBasedCephDiscoverer) publishListings(r *listingRecorder) {
	if r == nil || len(r.versions) == 0 {
		return
	}
	d.listingMu.Lock()
	defer d.listingMu.Unlock()
	if d.listingVersions == nil {
		d.listingVersions = map[listingKey]string{}
	}
	for k, v := range r.versions {
		d.listingVersions[k] = v
	}
}

// coveringListingVersion returns the version of the latest published listing
// that holds every object the watch can see, or "" when none does. A listing
// covers a watch when it used the watch's exact selectors in its scope, or no
// selector in the watch's namespace or across all namespaces.
func (d *EventBasedCephDiscoverer) coveringListingVersion(gvk schema.GroupVersionKind, namespace, labelSelector, fieldSelector string) string {
	d.listingMu.Lock()
	defer d.listingMu.Unlock()
	candidates := []listingKey{
		{group: gvk.Group, kind: gvk.Kind, namespace: namespace, label: labelSelector, field: fieldSelector},
		{group: gvk.Group, kind: gvk.Kind, namespace: namespace},
		{group: gvk.Group, kind: gvk.Kind},
	}
	for _, k := range candidates {
		if v := d.listingVersions[k]; v != "" {
			return v
		}
	}
	return ""
}

// resumeExpired reports whether a watch error means its resourceVersion can no
// longer be resumed from (the apiserver compacted past it).
func resumeExpired(err error) bool {
	return err != nil && (apierrors.IsResourceExpired(err) || apierrors.IsGone(err))
}

// kindGone reports whether a watch failed because its kind is not served: the
// version it would resume from belongs to a collection that no longer exists.
func kindGone(err error) bool {
	var crdErr *kube.CRDNotFoundError
	return errors.As(err, &crdErr)
}

// eventResourceVersion returns the resourceVersion an event carries (every
// ADDED, MODIFIED, DELETED and BOOKMARK object has one), or "".
func eventResourceVersion(obj runtime.Object) string {
	if obj == nil {
		return ""
	}
	accessor, err := meta.Accessor(obj)
	if err != nil {
		return ""
	}
	return accessor.GetResourceVersion()
}

// watchResumeAfter returns the version to resume from after an event, and
// whether the watch must end. An ERROR event ends the watch; a version cannot
// be trusted after one, so the next connection starts over (and scans).
func watchResumeAfter(event watch.Event, current string) (string, bool) {
	if event.Type == watch.Error {
		return "", true
	}
	if v := eventResourceVersion(event.Object); v != "" {
		return v, false
	}
	return current, false
}
