package logtail

import (
	"context"
	"fmt"
	"io"
	corev1 "k8s.io/api/core/v1"
	"strings"
	"testing"
	"time"
)

func TestReadSinceProgressesPastOverlapLargerThanOutputBudget(t *testing.T) {

	var raw strings.Builder
	for i := 0; i < 2000; i++ {
		fmt.Fprintf(&raw, "2026-09-05T12:00:00.100Z old-%04d\n", i)
	}
	raw.WriteString("2026-09-05T12:00:00.200Z pending\n")
	openLogs := func(ctx context.Context, _, _ string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
		if opts.LimitBytes != nil {
			t.Fatal("overlap must not spend output byte budget")
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("missing read deadline")
		}
		return io.NopCloser(strings.NewReader(raw.String())), nil
	}
	ts, _ := time.Parse(time.RFC3339Nano, "2026-09-05T12:00:00.100Z")
	s := &Service{}
	s.openLogs = openLogs
	entries, next, _, _, err := s.readSince(context.Background(), "rook", "pod", "mon", watermark{ts: ts, lineAtTS: 2000}, 4096)
	if err != nil || len(entries) != 1 || entries[0].Line != "pending" || !next.ts.After(ts) {
		t.Fatalf("failed to progress: entries=%v next=%v err=%v", entries, next, err)
	}
}
