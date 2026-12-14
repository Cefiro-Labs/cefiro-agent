package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func pageOf(names []string, cont string) *unstructured.UnstructuredList {
	list := &unstructured.UnstructuredList{}
	for _, n := range names {
		list.Items = append(list.Items, unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "Pod",
			"metadata": map[string]interface{}{"name": n},
		}})
	}
	list.SetContinue(cont)
	return list
}

func TestListAllPages_FollowsContinueToken(t *testing.T) {
	var seenContinues []string
	lister := func(_ context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		seenContinues = append(seenContinues, opts.Continue)
		switch opts.Continue {
		case "":
			return pageOf([]string{"a", "b"}, "tok1"), nil
		case "tok1":
			return pageOf([]string{"c"}, "tok2"), nil
		case "tok2":
			return pageOf([]string{"d"}, ""), nil
		}
		return nil, fmt.Errorf("unexpected continue %q", opts.Continue)
	}

	out, err := listAllPages(context.Background(), lister, metav1.ListOptions{Limit: 2}, listBudget{}, "v1/Pod")
	require.NoError(t, err)
	require.Len(t, out.Items, 4, "all pages must be accumulated, not just the first")
	assert.Equal(t, []string{"", "tok1", "tok2"}, seenContinues)
	assert.Empty(t, out.GetContinue(), "the returned list must not leak a continue token")
}

func TestListAllPages_ErrorMidPagePropagates(t *testing.T) {
	boom := errors.New("boom")
	lister := func(_ context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		if opts.Continue == "" {
			return pageOf([]string{"a"}, "tok1"), nil
		}
		return nil, boom
	}
	_, err := listAllPages(context.Background(), lister, metav1.ListOptions{Limit: 1}, listBudget{}, "v1/Pod")
	require.ErrorIs(t, err, boom)
}

func TestListAllPagesRepeatedTokenFails(t *testing.T) {
	calls := 0
	lister := func(context.Context, metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		calls++
		return pageOf([]string{"p"}, "same"), nil
	}
	out, err := listAllPages(context.Background(), lister, metav1.ListOptions{}, listBudget{}, "Pod")
	require.ErrorContains(t, err, "repeated")
	require.Nil(t, out)
	require.Equal(t, 2, calls)
}
func TestListAllPagesLargeCompleteInventory(t *testing.T) {
	names := make([]string, 10001)
	for i := range names {
		names[i] = fmt.Sprint(i)
	}
	out, err := listAllPages(context.Background(), func(context.Context, metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		return pageOf(names, ""), nil
	}, metav1.ListOptions{}, listBudget{}, "Pod")
	require.NoError(t, err)
	require.Len(t, out.Items, 10001)
}
func TestListAllPagesByteBudget(t *testing.T) {
	t.Run("the default budget", func(t *testing.T) {
		huge := pageOf([]string{"huge"}, "next")
		huge.Items[0].Object["data"] = strings.Repeat("x", MaxPagedListBytes)
		requests := 0
		out, err := listAllPages(context.Background(), func(context.Context, metav1.ListOptions) (*unstructured.UnstructuredList, error) {
			requests++
			return huge, nil
		}, metav1.ListOptions{}, listBudget{}, "Pod")
		var budget *ListBudgetError
		require.ErrorAs(t, err, &budget)
		require.Equal(t, MaxPagedListBytes, budget.Limit)
		require.Equal(t, "Pod", budget.GVK)
		require.Nil(t, out, "a listing over its budget returns no items")
		require.Equal(t, 1, requests, "no page is requested after the budget ends the listing")
	})

	t.Run("the caller's MaxBytes", func(t *testing.T) {
		page := pageOf([]string{"a", "b"}, "")
		out, err := listAllPages(context.Background(), func(context.Context, metav1.ListOptions) (*unstructured.UnstructuredList, error) { return page, nil },
			metav1.ListOptions{}, listBudget{maxBytes: 100}, "Pod")
		var budget *ListBudgetError
		require.ErrorAs(t, err, &budget)
		require.Equal(t, 100, budget.Limit)
		require.Nil(t, out)
	})
}

// The whole walk, every page together, ends at its 45 s deadline when the
// apiserver stops answering.
func TestListAllPagesEndsAtItsWalkDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		out, err := listAllPages(context.Background(), func(ctx context.Context, _ metav1.ListOptions) (*unstructured.UnstructuredList, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}, metav1.ListOptions{}, listBudget{}, "Pod")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Nil(t, out)
		require.Equal(t, 45*time.Second, time.Since(start))
	})
}

// Without a Limit the apiserver answers a list in one response, so the
// continue-token paging (and the byte budget between pages) never runs: a
// caller that forgot the Limit got the whole collection in one allocation.
func TestListAllPagesAlwaysSendsALimit(t *testing.T) {
	var limits []int64
	lister := func(_ context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		limits = append(limits, opts.Limit)
		if opts.Continue == "" {
			return pageOf([]string{"a"}, "tok"), nil
		}
		return pageOf([]string{"b"}, ""), nil
	}
	_, err := listAllPages(context.Background(), lister, metav1.ListOptions{}, listBudget{}, "Pod")
	require.NoError(t, err)
	require.Equal(t, []int64{defaultListPageLimit, defaultListPageLimit}, limits)

	limits = nil
	_, err = listAllPages(context.Background(), lister, metav1.ListOptions{Limit: 7}, listBudget{}, "Pod")
	require.NoError(t, err)
	require.Equal(t, []int64{7, 7}, limits, "an explicit Limit is kept")
}

// The budget is an estimate of the retained bytes, not a re-serialization of
// every object; it never fails the listing on its own and still counts at
// least the JSON size, so the budget cannot be under-counted.
func TestRetainedPageBytesEstimatesWithoutSerializing(t *testing.T) {
	items := pageOf([]string{"a", "b"}, "").Items
	items[0].Object["data"] = map[string]interface{}{"k": strings.Repeat("v", 1000), "n": int64(5), "f": 1.5, "ok": true, "list": []interface{}{"x", nil}}
	items[1].Object["odd"] = make(chan int) // json.Marshal cannot encode it
	got := retainedPageBytes(items)
	raw, err := json.Marshal(items[0].Object)
	require.NoError(t, err)
	assert.Greater(t, got, len(raw), "the estimate covers at least the serialized size")
}

// The apiserver refuses a continue token sent with a resourceVersion (400
// "specifying resource version is not allowed when using continue"): the
// token already pins the snapshot, so later pages drop the caller's version,
// whatever it is (ListOptions.ResourceVersion).
func TestListAllPagesClearsResourceVersionOnContinue(t *testing.T) {
	var versions []string
	lister := func(_ context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		versions = append(versions, opts.ResourceVersion)
		if opts.Continue != "" && opts.ResourceVersion != "" {
			return nil, fmt.Errorf("specifying resource version is not allowed when using continue")
		}
		switch opts.Continue {
		case "":
			return pageOf([]string{"a"}, "tok1"), nil
		case "tok1":
			return pageOf([]string{"b"}, ""), nil
		}
		return nil, fmt.Errorf("unexpected continue %q", opts.Continue)
	}
	out, err := listAllPages(context.Background(), lister, metav1.ListOptions{ResourceVersion: "12345"}, listBudget{}, "Pod")
	require.NoError(t, err)
	require.Len(t, out.Items, 2)
	require.Equal(t, []string{"12345", ""}, versions, "the first page keeps the caller's version, the next one only the token")
}

// A listing with its own budget (a legacy list_resources: its answer's cap,
// counted by a hook that strips each page) stops at the page that takes the
// count past the budget, and reads no page after it. The hook trims before the
// page is retained, and what it drops is neither kept nor counted.
func TestLegacyListStopsPagingPastRefusalBudget(t *testing.T) {
	const pageItems, budget = 10, 1 << 20
	pages, retained := 0, 0
	lister := func(_ context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		pages++
		names := make([]string, pageItems)
		for i := range names {
			names[i] = fmt.Sprintf("p%d-%d", pages, i)
		}
		page := pageOf(names, fmt.Sprint(pages))
		for i := range page.Items {
			page.Items[i].Object["kept"] = strings.Repeat("k", 10<<10)
			page.Items[i].Object["dropped"] = strings.Repeat("d", 100<<10)
		}
		return page, nil
	}
	counted := 0
	trim := func(items []unstructured.Unstructured) int {
		n := 0
		for i := range items {
			delete(items[i].Object, "dropped")
			n += MinJSONBytes(items[i].Object)
		}
		counted += n
		retained += retainedPageBytes(items)
		return n
	}

	out, err := listAllPages(context.Background(), lister, metav1.ListOptions{Limit: pageItems}, listBudget{maxBytes: budget, pageBytes: trim}, "Pod")
	var budgetErr *ListBudgetError
	require.ErrorAs(t, err, &budgetErr)
	require.Equal(t, budget, budgetErr.Limit)
	require.Nil(t, out)
	// About 100 KiB counted per page: the eleventh crosses 1 MiB.
	perPage := counted / pages
	require.Equal(t, budget/perPage+1, pages, "pages read after the budget was passed")
	require.Less(t, retained, budget+2*perPage, "what was retained is the budget and one page, never the dropped field")
}
