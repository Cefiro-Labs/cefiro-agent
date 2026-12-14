package kube

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MaxPodLogBytes bounds a pod log answer to keep gRPC messages bounded. The
// caller applies it after redaction (logtail.RedactLogTail).
const MaxPodLogBytes = 1 << 20 // 1 MiB

// podLogContextBytes is read beyond MaxPodLogBytes, so the bound cuts text
// that was redacted whole: a credential cut at the start of the read lies in
// this margin.
const podLogContextBytes = 64 << 10

// PodLogOptions is what an on-demand pod log read asks Kubernetes for.
type PodLogOptions struct {
	// Container selects the container; empty selects the pod's default one.
	Container string
	// TailLines reads that many of the newest lines; 0 or less reads the
	// whole log.
	TailLines int64
	// Previous reads the previously terminated container instance.
	Previous bool
	// Timestamps prefixes each line with its RFC3339 timestamp.
	Timestamps bool
	// SinceTime, when set, reads only the lines at or after its second
	// (Kubernetes sinceTime has whole-second precision).
	SinceTime time.Time
}

// GetPodLogs streams up to opts.TailLines of logs from a pod container and
// returns the newest MaxPodLogBytes plus podLogContextBytes of them as valid
// UTF-8, reporting whether older bytes were cut (the first line is then
// partial).
func (rm *ResourceManager) GetPodLogs(ctx context.Context, namespace, podName string, opts PodLogOptions) (string, bool, error) {
	if rm.typedClient == nil {
		return "", false, fmt.Errorf("typedClient is nil")
	}

	podOpts := &corev1.PodLogOptions{
		Container:  opts.Container,
		Previous:   opts.Previous,
		Timestamps: opts.Timestamps,
	}
	if opts.TailLines > 0 {
		tailLines := opts.TailLines
		podOpts.TailLines = &tailLines
	}
	if !opts.SinceTime.IsZero() {
		since := metav1.NewTime(opts.SinceTime)
		podOpts.SinceTime = &since
	}

	stream, err := rm.typedClient.CoreV1().Pods(namespace).GetLogs(podName, podOpts).Stream(ctx)
	if err != nil {
		return "", false, err
	}
	defer stream.Close()

	data, truncated, err := readTail(stream, MaxPodLogBytes+podLogContextBytes)
	if err != nil {
		return "", false, err
	}
	// Container logs can carry non-UTF-8 bytes, and the truncation above can
	// split a multi-byte rune. GetLogsResponse.logs is a proto3 string, which
	// protoc-gen-go refuses to marshal when invalid — the reply would then be
	// dropped and the GetLogs command would hang until timeout. Sanitize so the
	// response is always sendable.
	return strings.ToValidUTF8(string(data), "\uFFFD"), truncated, nil
}

// readTail reads r to the end and returns its last limit bytes, in memory
// bounded by 2*limit. Logs are read for how they end (the crash, the last
// error), so the oldest bytes are the ones dropped.
func readTail(r io.Reader, limit int64) ([]byte, bool, error) {
	buf := make([]byte, 0, 64<<10)
	chunk := make([]byte, 32<<10)
	truncated := false
	for {
		n, err := r.Read(chunk)
		buf = append(buf, chunk[:n]...)
		if int64(len(buf)) > 2*limit {
			buf = append(buf[:0], buf[int64(len(buf))-limit:]...)
			truncated = true
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, false, err
		}
	}
	if int64(len(buf)) > limit {
		buf = buf[int64(len(buf))-limit:]
		truncated = true
	}
	return buf, truncated, nil
}
