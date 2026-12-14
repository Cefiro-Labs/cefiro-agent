package kube

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// scriptedPage is page n of a fuzzed walk: script[n]%7 picks its continue
// token, 0 ending the walk, 1-5 one of five tokens and 6 a nil page; the high
// bit of script[0] starts the walk from token t1. Past the script, pages end.
func scriptedPage(script []byte, n int) (token string, isNil bool) {
	if n >= len(script) {
		return "", false
	}
	switch b := script[n] % 7; b {
	case 0:
		return "", false
	case 6:
		return "", true
	default:
		return "t" + strconv.Itoa(int(b)), false
	}
}

// Scan-cycle criterion 33 and the protocol every paged walk shares: whatever
// continue tokens the apiserver hands out, ForEachPage ends; it never lists a
// token twice, and refuses the first one that repeats any token of the walk,
// its start included, not only the previous one; a nil page is refused, not
// read as the end; and only a first page without a continue token carries the
// caller's resourceVersion.
func FuzzForEachPageNeverRevisitsAToken(f *testing.F) {
	f.Add([]byte{1, 2, 0})       // two tokens, then the end
	f.Add([]byte{1, 2, 1, 0})    // a cycle: t1, t2, t1
	f.Add([]byte{1, 1})          // a token repeated at once
	f.Add([]byte{1, 6})          // a nil page
	f.Add([]byte{0x81, 2, 1, 0}) // started from t1, which comes back
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, script []byte) {
		start := ""
		if len(script) > 0 && script[0]&0x80 != 0 {
			start = "t1"
		}
		// The model: the pages visited and the refusal, if any.
		followed := map[string]bool{start: start != ""}
		var wantErr error
		wantPages := 0
		for n := 0; ; n++ {
			token, isNil := scriptedPage(script, n)
			if isNil {
				wantErr = ErrNilPage
				break
			}
			wantPages++
			if token == "" {
				break
			}
			if followed[token] {
				wantErr = ErrRepeatedContinue
				break
			}
			followed[token] = true
		}

		var calls []metav1.ListOptions
		visited := 0
		err := ForEachPage(context.Background(), metav1.ListOptions{Limit: 500, ResourceVersion: "42", Continue: start},
			func(_ context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
				calls = append(calls, opts)
				if len(calls) > len(script)+7 {
					t.Fatalf("the walk did not end: %d calls", len(calls))
				}
				token, isNil := scriptedPage(script, len(calls)-1)
				if isNil {
					return nil, nil
				}
				page := &unstructured.UnstructuredList{}
				page.SetContinue(token)
				return page, nil
			},
			func(*unstructured.UnstructuredList) error { visited++; return nil })

		if wantErr == nil {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, wantErr)
		}
		require.Equal(t, wantPages, visited)
		listed := map[string]bool{}
		for n, opts := range calls {
			require.EqualValues(t, 500, opts.Limit)
			if n == 0 {
				require.Equal(t, start, opts.Continue)
			} else {
				previous, _ := scriptedPage(script, n-1)
				require.Equal(t, previous, opts.Continue, "page %d continues from page %d", n, n-1)
			}
			require.False(t, listed[opts.Continue], "token %q listed twice", opts.Continue)
			listed[opts.Continue] = true
			if opts.Continue == "" {
				require.Equal(t, "42", opts.ResourceVersion)
			} else {
				require.Empty(t, opts.ResourceVersion, "a continued page carries no resourceVersion")
			}
		}
	})
}

// The walk checks its context before every page, and ends at the first
// error of list or visit, returned as is.
func TestForEachPageStopsAtContextAndErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	list := func(context.Context, metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		calls++
		page := &unstructured.UnstructuredList{}
		page.SetContinue("t" + strconv.Itoa(calls))
		return page, nil
	}
	require.ErrorIs(t, ForEachPage(ctx, metav1.ListOptions{}, list, func(*unstructured.UnstructuredList) error { return nil }), context.Canceled)
	require.Zero(t, calls)

	stop := errors.New("visit refused")
	visits := 0
	err := ForEachPage(context.Background(), metav1.ListOptions{}, list, func(*unstructured.UnstructuredList) error {
		visits++
		if visits == 2 {
			return stop
		}
		return nil
	})
	require.ErrorIs(t, err, stop)
	require.Equal(t, 2, calls)

	boom := errors.New("etcd timeout")
	err = ForEachPage(context.Background(), metav1.ListOptions{}, func(context.Context, metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		return nil, boom
	}, func(*unstructured.UnstructuredList) error { return nil })
	require.ErrorIs(t, err, boom)
}
