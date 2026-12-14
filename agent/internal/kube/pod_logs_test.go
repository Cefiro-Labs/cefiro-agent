package kube

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
)

func podLogMapper(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
	return &meta.RESTMapping{
		Resource: schema.GroupVersionResource{Version: "v1", Resource: "pods"},
		Scope:    meta.RESTScopeNamespace,
	}, nil
}

func newResourceManagerWithTypedClient(t *testing.T, typedCfg *rest.Config) *ResourceManager {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	dynamicClient := fake.NewSimpleDynamicClient(scheme.Scheme)
	typedClient, err := kubernetes.NewForConfig(typedCfg)
	require.NoError(t, err)
	apiExtClient := apiextensionsfake.NewSimpleClientset().ApiextensionsV1()
	rm, err := NewResourceManager(dynamicClient, typedClient, apiExtClient, podLogMapper, logger)
	require.NoError(t, err)
	return rm
}

func TestGetPodLogs(t *testing.T) {
	t.Run("returns log lines from pod", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Path, "/log") {
				_, _ = w.Write([]byte("hello\nworld\n"))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer ts.Close()

		cfg := &rest.Config{Host: ts.URL}
		rm := newResourceManagerWithTypedClient(t, cfg)

		logs, truncated, err := rm.GetPodLogs(context.Background(), "ns", "pod", PodLogOptions{Container: "app", TailLines: 10})
		require.NoError(t, err)
		assert.False(t, truncated)
		assert.Contains(t, logs, "hello")
	})

	// The read keeps a context margin past the answer bound, which the
	// handler applies after redaction (logtail.RedactLogTail).
	t.Run("truncates beyond the bound plus its context margin", func(t *testing.T) {
		big := strings.Repeat("x", MaxPodLogBytes+podLogContextBytes+100)
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Path, "/log") {
				_, _ = w.Write([]byte(big))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer ts.Close()

		cfg := &rest.Config{Host: ts.URL}
		rm := newResourceManagerWithTypedClient(t, cfg)

		logs, truncated, err := rm.GetPodLogs(context.Background(), "ns", "pod", PodLogOptions{})
		require.NoError(t, err)
		assert.True(t, truncated)
		assert.Len(t, logs, MaxPodLogBytes+podLogContextBytes)
	})

	// Someone reading a crash-looping pod's log wants how it ended, so a log over
	// the cap keeps its NEWEST bytes. Its partial first line is the handler's to
	// drop, before redaction (logtail.RedactLogTail).
	t.Run("keeps the newest bytes beyond the read bound", func(t *testing.T) {
		var b strings.Builder
		b.WriteString("OLDEST-LINE\n")
		for b.Len() < MaxPodLogBytes+podLogContextBytes+4096 {
			b.WriteString("filler line of a chatty container\n")
		}
		b.WriteString("NEWEST-LINE fatal error\n")
		body := b.String()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Path, "/log") {
				_, _ = w.Write([]byte(body))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer ts.Close()

		rm := newResourceManagerWithTypedClient(t, &rest.Config{Host: ts.URL})
		logs, truncated, err := rm.GetPodLogs(context.Background(), "ns", "pod", PodLogOptions{})
		require.NoError(t, err)
		assert.True(t, truncated)
		assert.Len(t, logs, MaxPodLogBytes+podLogContextBytes)
		assert.True(t, strings.HasSuffix(logs, "NEWEST-LINE fatal error\n"), "the newest line must be kept")
		assert.NotContains(t, logs, "OLDEST-LINE")
		assert.True(t, strings.HasSuffix(body, logs), "the kept bytes are the tail of the log")
	})

	t.Run("sanitizes invalid UTF-8", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Path, "/log") {
				_, _ = w.Write([]byte{0xff, 0xfe, 'o', 'k'})
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer ts.Close()

		cfg := &rest.Config{Host: ts.URL}
		rm := newResourceManagerWithTypedClient(t, cfg)

		logs, _, err := rm.GetPodLogs(context.Background(), "ns", "pod", PodLogOptions{})
		require.NoError(t, err)
		assert.True(t, strings.Contains(logs, "ok"))
		assert.NotContains(t, logs, "\xff")
	})

	t.Run("nil typedClient returns error", func(t *testing.T) {
		rm := &ResourceManager{}
		_, _, err := rm.GetPodLogs(context.Background(), "ns", "pod", PodLogOptions{})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "typedClient is nil")
	})
}

// Spec: docs/specs/agent-log-access.md criterion 12. The read sends
// tailLines only for a positive tail (0 or less reads the whole log) and
// passes the container, previous and timestamps through.
func TestGetPodLogsTailLinesQuery(t *testing.T) {
	for _, tc := range []struct {
		tail                int64
		container           string
		previous, timestamp bool
		wantTail            string // "" means absent
	}{
		{tail: 10, container: "mon", wantTail: "10"},
		{tail: 5000, previous: true, timestamp: true, wantTail: "5000"},
		{tail: 0, container: "osd"},
		{tail: -1, previous: true},
	} {
		var got url.Values
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/namespaces/ns/pods/pod/log") {
				got = r.URL.Query()
				_, _ = w.Write([]byte("ok\n"))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		rm := newResourceManagerWithTypedClient(t, &rest.Config{Host: ts.URL})
		_, _, err := rm.GetPodLogs(context.Background(), "ns", "pod", PodLogOptions{Container: tc.container, TailLines: tc.tail, Previous: tc.previous, Timestamps: tc.timestamp})
		ts.Close()
		require.NoError(t, err, tc.tail)
		require.NotNil(t, got, "the log endpoint was never read")
		if tc.wantTail == "" {
			assert.False(t, got.Has("tailLines"), "tail %d must read the whole log: %v", tc.tail, got)
		} else {
			assert.Equal(t, tc.wantTail, got.Get("tailLines"), "tail %d", tc.tail)
		}
		assert.Equal(t, tc.container, got.Get("container"), "tail %d", tc.tail)
		assert.Equal(t, tc.previous, got.Get("previous") == "true", "previous, tail %d", tc.tail)
		assert.Equal(t, tc.timestamp, got.Get("timestamps") == "true", "timestamps, tail %d", tc.tail)
	}
}

// Spec: docs/specs/agent-log-access.md criterion 25. A since time reaches
// Kubernetes as sinceTime (whole seconds, as the API serializes it); none
// sends no sinceTime.
func TestGetPodLogsSinceTime(t *testing.T) {
	since := time.Date(2026, 10, 8, 9, 30, 15, 987654321, time.UTC)
	for _, tc := range []struct {
		since time.Time
		want  string // "" means absent
	}{
		{since: since, want: "2026-10-08T09:30:15Z"},
		{since: since.In(time.FixedZone("CEST", 2*60*60)), want: "2026-10-08T09:30:15Z"},
		{},
	} {
		var got url.Values
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = r.URL.Query()
			_, _ = w.Write([]byte("ok\n"))
		}))
		rm := newResourceManagerWithTypedClient(t, &rest.Config{Host: ts.URL})
		_, _, err := rm.GetPodLogs(context.Background(), "ns", "pod", PodLogOptions{TailLines: -1, Timestamps: true, SinceTime: tc.since})
		ts.Close()
		require.NoError(t, err)
		require.NotNil(t, got)
		if tc.want == "" {
			assert.False(t, got.Has("sinceTime"), "no since time must read the whole log: %v", got)
			continue
		}
		assert.Equal(t, tc.want, got.Get("sinceTime"))
		assert.False(t, got.Has("tailLines"), "a negative tail reads every line since then")
	}
}

// FuzzReadTailKeepsNewest: for any input, limit and read chunking, the result
// is the whole input when that fits, and otherwise truncated, its last limit
// bytes.
func FuzzReadTailKeepsNewest(f *testing.F) {
	f.Add([]byte("a\nbb\nccc\n"), uint8(4), false)
	f.Add([]byte("no newline at all here"), uint8(5), true)
	f.Add([]byte(""), uint8(1), false)
	f.Add([]byte("exact"), uint8(5), true)
	f.Fuzz(func(t *testing.T, input []byte, limitHint uint8, oneByte bool) {
		limit := int64(limitHint%64) + 1
		var r io.Reader = bytes.NewReader(input)
		if oneByte {
			r = iotest.OneByteReader(r)
		}
		got, truncated, err := readTail(r, limit)
		require.NoError(t, err)
		require.True(t, bytes.HasSuffix(input, got), "result must be a suffix of the input")
		require.LessOrEqual(t, int64(len(got)), limit)
		if int64(len(input)) <= limit {
			require.False(t, truncated)
			require.Equal(t, input, got)
			return
		}
		require.True(t, truncated)
		require.Equal(t, input[int64(len(input))-limit:], got)
	})
}

func TestGetPodLogs_ReadAllError(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/log") {
			w.Header().Set("Content-Length", "16")
			_, _ = w.Write([]byte("ok\n"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ts.Close()
	rm := newResourceManagerWithTypedClient(t, &rest.Config{Host: ts.URL})
	logs, truncated, err := rm.GetPodLogs(context.Background(), "ns", "pod", PodLogOptions{})
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Empty(t, logs, "the bytes read before the break are not a log")
	require.False(t, truncated)
}

func TestGetPodLogs_RequestError(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ts.Close()
	rm := newResourceManagerWithTypedClient(t, &rest.Config{Host: ts.URL})
	logs, truncated, err := rm.GetPodLogs(context.Background(), "ns", "pod", PodLogOptions{})
	require.Error(t, err)
	require.True(t, k8serrors.IsInternalError(err), "the status of the refused request is surfaced: %v", err)
	require.Empty(t, logs)
	require.False(t, truncated)
}
