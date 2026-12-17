package changewire

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"crypto/sha256"
	"errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSendRejectsInvalidSourcesAndPropagatesCancellation(t *testing.T) {
	large := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: strings.Repeat("x", 4000)}}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name  string
		cs    *v1.ChangeSet
		limit int
		ctx   context.Context
	}{
		{"nil", nil, 2048, context.Background()},
		{"fragment", &v1.ChangeSet{Fragment: &v1.ChangeFragment{}}, 2048, context.Background()},
		{"small budget", large, 512, context.Background()},
		{"invalid UTF8", &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: strings.Repeat("\xff", 4000)}}, 2048, context.Background()},
		{"canceled", large, 2048, canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			err := Send(tc.ctx, tc.cs, tc.limit, func(context.Context, *v1.ChangeSet) error { calls++; return nil })
			require.Error(t, err)
			require.Zero(t, calls)
		})
	}
	failure := errors.New("transport unavailable")
	small := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: "receipt"}}
	require.ErrorIs(t, Send(context.Background(), small, 2048, func(_ context.Context, cs *v1.ChangeSet) error { require.Same(t, small, cs); return failure }), failure)
}

func transferFrame(raw []byte, count uint32, total uint64) *v1.ChangeSet {
	digest := sha256.Sum256(raw)
	return &v1.ChangeSet{Fragment: &v1.ChangeFragment{TransferId: "trial", Count: count, TotalBytes: total, Sha256: digest[:], Payload: raw}}
}

func TestAssemblerFailureNeverPublishesAndReleasesStaging(t *testing.T) {
	nested, err := proto.Marshal(&v1.ChangeSet{Fragment: &v1.ChangeFragment{TransferId: "nested"}})
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		frame *v1.ChangeSet
	}{
		{"nil", nil},
		{"mixed resources", &v1.ChangeSet{Fragment: &v1.ChangeFragment{}, Metadata: &v1.ChangeMetadata{}}},
		{"start at one", &v1.ChangeSet{Fragment: &v1.ChangeFragment{TransferId: "trial", Index: 1, Count: 2, TotalBytes: 2, Sha256: make([]byte, 32), Payload: []byte("x")}}},
		{"overrun", transferFrame([]byte("xx"), 1, 1)},
		{"truncated", transferFrame([]byte("x"), 1, 2)},
		{"invalid protobuf", transferFrame([]byte{0xff}, 1, 1)},
		{"nested transfer", transferFrame(nested, 1, uint64(len(nested)))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &Assembler{}
			defer a.Close()
			out, err := a.Accept(tc.frame)
			require.Error(t, err)
			require.Nil(t, out)
			require.Nil(t, a.file)
			require.False(t, a.slotHeld)
		})
	}
	for _, mode := range []string{"interleaved", "disk closed", "expired", "digest mismatch"} {
		t.Run(mode, func(t *testing.T) {
			a := &Assembler{}
			defer a.Close()
			first := transferFrame([]byte("x"), 2, 2)
			_, err := a.Accept(first)
			require.NoError(t, err)
			path := a.file.Name()
			next := proto.Clone(first).(*v1.ChangeSet)
			next.Fragment.Index = 1
			switch mode {
			case "interleaved":
				next = &v1.ChangeSet{}
			case "disk closed":
				require.NoError(t, a.file.Close())
			case "expired":
				a.started = time.Now().Add(-2 * TransferTimeout)
			}
			out, err := a.Accept(next)
			require.Error(t, err)
			require.Nil(t, out)
			require.NoFileExists(t, path)
			require.False(t, a.slotHeld)
		})
	}
}

func TestAssemblerEnforcesConcurrentTransferBudgetAndRecovers(t *testing.T) {
	assemblers := make([]*Assembler, cap(transferSlots))
	for i := range assemblers {
		a := &Assembler{}
		assemblers[i] = a
		t.Cleanup(a.Close)
		_, err := a.Accept(transferFrame([]byte("x"), 2, 2))
		require.NoError(t, err)
	}
	extra := &Assembler{}
	defer extra.Close()
	out, err := extra.Accept(transferFrame([]byte("x"), 2, 2))
	require.ErrorIs(t, err, ErrTransferBusy, "a full slot set is a distinct, retryable condition")
	require.Nil(t, out)
	assemblers[0].Close()
	_, err = extra.Accept(transferFrame([]byte("x"), 2, 2))
	require.NoError(t, err)
}

func TestStagingCreationFailureReleasesTransferSlot(t *testing.T) {
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "absent"))
	before := len(transferSlots)
	stagingGC.Lock()
	previous := stagingGC.last
	stagingGC.last = time.Time{}
	stagingGC.Unlock()
	t.Cleanup(func() { stagingGC.Lock(); stagingGC.last = previous; stagingGC.Unlock() })
	a := &Assembler{}
	defer a.Close()
	_, err := a.Accept(transferFrame([]byte("x"), 2, 2))
	require.Error(t, err)
	require.Equal(t, before, len(transferSlots))
	require.Nil(t, a.file)
}

func TestStagingGCOnlyRemovesExpiredPrivateRegularFiles(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	old := time.Now().Add(-2 * TransferTimeout)
	for _, name := range []string{"cefiro-report-old", "cefiro-report-current", "unrelated"} {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte("data"), 0600))
		if name != "cefiro-report-current" {
			require.NoError(t, os.Chtimes(path, old, old))
		}
	}
	require.NoError(t, os.Mkdir(filepath.Join(dir, "cefiro-report-directory"), 0700))
	stagingGC.Lock()
	previous := stagingGC.last
	stagingGC.last = time.Time{}
	stagingGC.Unlock()
	t.Cleanup(func() { stagingGC.Lock(); stagingGC.last = previous; stagingGC.Unlock() })
	cleanupAbandonedStaging()
	require.NoFileExists(t, filepath.Join(dir, "cefiro-report-old"))
	require.FileExists(t, filepath.Join(dir, "cefiro-report-current"))
	require.FileExists(t, filepath.Join(dir, "unrelated"))
	require.DirExists(t, filepath.Join(dir, "cefiro-report-directory"))
}
