package logtail

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Only Ceph CSI pods match the name and app-label fallbacks: another CSI
// driver deployed in a Ceph namespace is not shipped.
func TestIsCephPodSkipsOtherCSIDrivers(t *testing.T) {
	pod := func(name string, labels map[string]string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	}
	for _, p := range []*corev1.Pod{
		pod("csi-hostpathplugin-0", nil),
		pod("csi-nfs-node-7xk2p", map[string]string{"app": "csi-nfs-node"}),
		pod("ebs-csi-node-abcde", map[string]string{"app": "ebs-csi-node"}),
		pod("csi-snapshotter-0", map[string]string{"app": "csi-snapshotter"}),
		pod("smb-csi-controller-1", nil),
	} {
		assert.False(t, isCephPod(p), p.Name)
	}
	for _, p := range []*corev1.Pod{
		pod("csi-rbdplugin-8xz2k", nil),
		pod("csi-cephfsplugin-provisioner-5d8f-x", nil),
		pod("csi-nfsplugin-provisioner-77-y", map[string]string{"app": "csi-nfsplugin-provisioner"}),
		pod("ceph-csi-controller-manager-6c9-z", nil),
		pod("rbd.csi.ceph.com-nodeplugin-abc", nil),
	} {
		assert.True(t, isCephPod(p), p.Name)
	}
}

// Shipped lines never carry CephX keys, keyring entries, bearer tokens or
// JWTs; the surrounding text is kept.
func TestLogEntriesRedactCredentials(t *testing.T) {
	const cephx = "AQBkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw=="
	for _, tc := range []struct {
		line, keep string
		secret     string
	}{
		{"[client.admin]\n\tkey = " + cephx, "key = [REDACTED]", cephx},
		{"auth: loaded keyring with " + cephx + " for osd.3", "for osd.3", cephx},
		{`"key": "` + cephx + `"`, `"key": "[REDACTED]`, cephx},
		{"GET /api Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhZ2VudCJ9.c2lnbmF0dXJl", "Authorization: Bearer [REDACTED]", "eyJhbGciOiJIUzI1NiJ9"},
		{"rgw: access_key=EXAMPLEACCESSKEY01 secret_key=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY ok", " ok", "wJalrXUtnFEMI"},
		{"dashboard password: s3cr3t-Passw0rd! set", " set", "s3cr3t-Passw0rd!"},
		{"token=tk-16C7e42F292c6912E7710c838347Ae178B4a", "token=[REDACTED]", "tk-16C7e42F292c6912E7710c838347Ae178B4a"},
	} {
		entry, _ := logEntry(time.Now(), tc.line, "rook-ceph", "pod", "c")
		require.NotNil(t, entry)
		assert.NotContains(t, entry.Line, tc.secret, tc.line)
		assert.Contains(t, entry.Line, tc.keep, tc.line)
	}
	// Ordinary Ceph lines are untouched.
	for _, line := range []string{
		"osd.3 pg_epoch: 1203 pg[2.1f( v 1203'45 ] key=osd_pool_default_size",
		"mon.a@0(leader).paxos(paxos active c 1..300) is_readable = 1 - now=2026-10-03T10:00:00",
		"token renewal scheduled in 300s",
	} {
		entry, _ := logEntry(time.Now(), line, "rook-ceph", "pod", "c")
		assert.Equal(t, line, entry.Line)
	}
	long := strings.Repeat("a", maxLineBytes+10) + " key = " + cephx
	entry, _ := logEntry(time.Now(), long, "rook-ceph", "pod", "c")
	assert.LessOrEqual(t, len(entry.Line), maxLineBytes)
}

// Spec: docs/specs/agent-log-access.md criterion 5. Each isolated invalid
// byte becomes the 3-byte U+FFFD: replaced after the 64 KiB cut, a line of
// alternating valid and invalid bytes shipped as about 128 KiB, and a
// character split by the cut added bytes past the bound. The cut keeps whole
// characters.
func TestLineBoundHoldsWithInvalidUTF8(t *testing.T) {
	for name, text := range map[string]string{
		"alternating invalid bytes, under the bound raw": strings.Repeat("a\xff", 32000),
		"alternating invalid bytes, over the bound raw":  strings.Repeat("a\xff", maxLineBytes),
		"character across the cut":                       strings.Repeat("a", maxLineBytes-1) + "é tail",
		"four-byte character across the cut":             strings.Repeat("a", maxLineBytes-2) + "😀 tail",
	} {
		entry, consumed := logEntry(time.Now(), text, "rook-ceph", "pod", "c")
		require.NotNil(t, entry, name)
		assert.LessOrEqual(t, len(entry.Line), maxLineBytes, name)
		assert.True(t, utf8.ValidString(entry.Line), name)
		assert.Equal(t, len(entry.Line)+len("pod")+len("c")+len("rook-ceph")+16, consumed, name)
	}
	entry, _ := logEntry(time.Now(), strings.Repeat("a", maxLineBytes-1)+"é tail", "rook-ceph", "pod", "c")
	assert.Len(t, entry.Line, maxLineBytes-1, "the cut splits no character")
	assert.NotContains(t, entry.Line, "\uFFFD", "the cut splits no character")
	entry, _ = logEntry(time.Now(), "osd.3 dump \xff\xfe end", "rook-ceph", "pod", "c")
	assert.Equal(t, "osd.3 dump � end", entry.Line)

	// Through the reader: a raw line over the bound is cut there first.
	raw := "2026-07-08T10:00:00Z " + strings.Repeat("a\xff", maxLineBytes) + "\n2026-07-08T10:00:01Z after\n"
	openLogs := func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(raw)), nil
	}
	entries, _, _, _, err := (&Service{openLogs: openLogs}).readSince(context.Background(), "ns", "pod", "c", watermark{ts: ts("2026-07-08T09:00:00Z")}, 1<<20)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	assert.LessOrEqual(t, len(entries[0].Line), maxLineBytes)
	assert.True(t, utf8.ValidString(entries[0].Line))
	assert.Equal(t, "after", entries[1].Line)
}
