// Package changewire implements negotiated, bounded full-ChangeSet transfers.
package changewire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

const Capability = "report-v2"
const MaxTransferBytes = 256 << 20
const FragmentBytes = 1 << 20
const TransferTimeout = 2 * time.Minute

// Bound aggregate staging and decoding across authenticated streams.
var transferSlots = make(chan struct{}, 4)

// ErrTransferBusy reports that every transfer slot of this process is held.
// It is a transient server condition, not a malformed transfer: the sender
// retries after backoff (docs/specs/agent-kinds-and-outbox.md).
var ErrTransferBusy = errors.New("report transfer concurrency exhausted")

// ErrLimitTooSmall reports a message limit too small to carry a fragment: a
// sender configuration fault, not a property of the ChangeSet.
var ErrLimitTooSmall = errors.New("fragment message limit too small")
var stagingGC struct {
	sync.Mutex
	last time.Time
}

// Send preserves the original message and its completion semantics. Receivers
// never observe a partial resource dump or a partial completion trailer.
func Send(ctx context.Context, cs *v1.ChangeSet, limit int, send func(context.Context, *v1.ChangeSet) error) error {
	if cs == nil || cs.Fragment != nil {
		return errors.New("invalid source changeset")
	}
	if proto.Size(cs) <= limit {
		return send(ctx, cs)
	}
	if limit < 1024 {
		return ErrLimitTooSmall
	}
	raw, err := proto.Marshal(cs)
	if err != nil {
		return err
	}
	if len(raw) > MaxTransferBytes {
		return fmt.Errorf("changeset exceeds transfer budget of %d bytes", MaxTransferBytes)
	}
	digest := sha256.Sum256(raw)
	size := min(FragmentBytes, limit-512)
	count := (len(raw) + size - 1) / size
	id := uuid.NewString()
	for i, offset := 0, 0; offset < len(raw); i, offset = i+1, offset+size {
		if err := ctx.Err(); err != nil {
			return err
		}
		part := &v1.ChangeSet{Fragment: &v1.ChangeFragment{TransferId: id, Index: uint32(i), Count: uint32(count), TotalBytes: uint64(len(raw)), Sha256: digest[:], Payload: raw[offset:min(offset+size, len(raw))]}}
		if err := send(ctx, part); err != nil {
			return err
		}
	}
	return nil
}

// Assembler belongs to one authenticated stream. No disk path or ownership is
// taken from the peer. Close removes staging on disconnect, failure or timeout.
type Assembler struct {
	file           *os.File
	id             string
	count, next    uint32
	total, written uint64
	digest         []byte
	hash           hash.Hash
	started        time.Time
	slotHeld       bool
}

func (a *Assembler) Close() {
	if a.slotHeld {
		<-transferSlots
	}
	if a.file != nil {
		name := a.file.Name()
		_ = a.file.Close()
		_ = os.Remove(name)
	}
	*a = Assembler{}
}
func (a *Assembler) Accept(cs *v1.ChangeSet) (out *v1.ChangeSet, err error) { // NOSONAR -- cohesive query/orchestration contract; splitting would obscure argument and failure invariants.
	defer func() {
		if err != nil {
			a.Close()
		}
	}()
	if cs == nil {
		return nil, errors.New("nil changeset")
	}
	f := cs.Fragment
	if f == nil {
		if a.file != nil {
			return nil, errors.New("interleaved incomplete transfer")
		}
		return cs, nil
	}
	if len(cs.Added)+len(cs.Updated)+len(cs.Deleted) != 0 || cs.Metadata != nil {
		return nil, errors.New("fragment mixed with resource changes")
	}
	if f.TransferId == "" || len(f.TransferId) > 128 || f.Count == 0 || f.Count > MaxTransferBytes/512 || f.Index >= f.Count || f.TotalBytes == 0 || f.TotalBytes > MaxTransferBytes || len(f.Sha256) != sha256.Size || len(f.Payload) == 0 || len(f.Payload) > FragmentBytes {
		return nil, errors.New("invalid transfer bounds")
	}
	if a.file == nil {
		if f.Index != 0 {
			return nil, errors.New("transfer must start at fragment zero")
		}
		select {
		case transferSlots <- struct{}{}:
			a.slotHeld = true
		default:
			return nil, ErrTransferBusy
		}
		cleanupAbandonedStaging()
		file, e := os.CreateTemp("", "cefiro-report-*")
		if e != nil {
			return nil, e
		}
		a.file = file
		a.id = f.TransferId
		a.count = f.Count
		a.total = f.TotalBytes
		a.digest = bytes.Clone(f.Sha256)
		a.hash = sha256.New()
		a.started = time.Now()
	}
	if time.Since(a.started) > TransferTimeout || f.TransferId != a.id || f.Count != a.count || f.TotalBytes != a.total || !bytes.Equal(f.Sha256, a.digest) || f.Index != a.next {
		return nil, errors.New("inconsistent or expired transfer")
	}
	if a.written+uint64(len(f.Payload)) > a.total {
		return nil, errors.New("transfer exceeds declared size")
	}
	if _, err = io.MultiWriter(a.file, a.hash).Write(f.Payload); err != nil {
		return nil, err
	}
	a.written += uint64(len(f.Payload))
	a.next++
	if a.next < a.count {
		return nil, nil
	}
	if a.written != a.total || !bytes.Equal(a.hash.Sum(nil), a.digest) {
		return nil, errors.New("transfer integrity check failed")
	}
	if _, err = a.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	raw, e := io.ReadAll(io.LimitReader(a.file, MaxTransferBytes+1))
	if e != nil {
		return nil, e
	}
	out = &v1.ChangeSet{}
	if err = proto.Unmarshal(raw, out); err != nil {
		return nil, err
	}
	if out.Fragment != nil {
		return nil, errors.New("nested transfer is forbidden")
	}
	a.Close()
	return out, nil
}

func (a *Assembler) Deadline() time.Time {
	if a.file == nil {
		return time.Time{}
	}
	return a.started.Add(TransferTimeout)
}

// A killed API process cannot run deferred cleanup. Reap only private regular
// staging files older than the maximum live transfer lifetime.
func cleanupAbandonedStaging() {
	stagingGC.Lock()
	defer stagingGC.Unlock()
	if time.Since(stagingGC.last) < TransferTimeout {
		return
	}
	stagingGC.last = time.Now()
	entries, err := os.ReadDir(os.TempDir())
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() || !strings.HasPrefix(entry.Name(), "cefiro-report-") {
			continue
		}
		info, err := entry.Info()
		if err != nil || time.Since(info.ModTime()) <= TransferTimeout {
			continue
		}
		_ = os.Remove(filepath.Join(os.TempDir(), entry.Name()))
	}
}
