package kube

import (
	"context"
	"errors"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Page is a page ForEachPage walks: a pointer, or another comparable value
// whose zero value means "no page", that carries the continue token of the
// next page. *unstructured.UnstructuredList and the typed lists qualify.
type Page interface {
	comparable
	GetContinue() string
}

var (
	// ErrNilPage is a list call that returned neither a page nor an error.
	ErrNilPage = errors.New("no page returned")
	// ErrRepeatedContinue is a continue token the walk has already followed.
	ErrRepeatedContinue = errors.New("continue token repeated")
)

// ForEachPage walks a paged list from opts: it lists a page, passes it to
// visit, and lists the next one with that page's continue token, until a
// page has none. It is the one place the paging protocol lives, for every
// walk the agent makes (the full scan, the paged ListResources, the capacity
// census, the mount maintenance inventory):
//
//   - ctx is checked before every page;
//   - a nil page is ErrNilPage, never an empty end;
//   - any continue token the walk already followed, or started from, is
//     ErrRepeatedContinue: a cursor that cycles (a, b, a) would otherwise be
//     listed again and again until the caller's deadline;
//   - ResourceVersion is cleared once a continue token is set: the token pins
//     the first page's snapshot, and the apiserver refuses the two together.
//
// An error from list or visit ends the walk and is returned as is; visit has
// seen every page before it. Each caller keeps its own bounds (bytes, items,
// a timeout per page) in list and visit.
func ForEachPage[P Page](ctx context.Context, opts metav1.ListOptions, list func(context.Context, metav1.ListOptions) (P, error), visit func(P) error) error {
	seen := map[string]bool{}
	if opts.Continue != "" {
		seen[opts.Continue] = true
		opts.ResourceVersion = ""
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := list(ctx, opts)
		if err != nil {
			return err
		}
		var none P
		if page == none {
			return ErrNilPage
		}
		if err := visit(page); err != nil {
			return err
		}
		next := page.GetContinue()
		if next == "" {
			return nil
		}
		if seen[next] {
			return ErrRepeatedContinue
		}
		seen[next] = true
		opts.Continue, opts.ResourceVersion = next, ""
	}
}

// IsPagingRefusal reports whether err is ForEachPage's own refusal of a
// walk: ErrNilPage or ErrRepeatedContinue.
func IsPagingRefusal(err error) bool {
	return errors.Is(err, ErrNilPage) || errors.Is(err, ErrRepeatedContinue)
}
