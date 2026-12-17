package changewire

import (
	"bytes"
	"context"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"google.golang.org/protobuf/proto"
)

// FuzzFragmentRoundTrip: for any ChangeSet and message limit, Send followed by
// Assembler.Accept yields exactly the original ChangeSet, once, and only after
// the last fragment. When fragments are dropped, duplicated, reordered or corrupted on
// the way, the assembler yields an error or nothing, never a different
// ChangeSet and never a partial one.
func FuzzFragmentRoundTrip(f *testing.F) {
	f.Add([]byte("ceph"), uint16(0), uint16(9000), uint8(0), uint8(0), uint8(0))
	f.Add([]byte{0xff, 0x00}, uint16(500), uint16(40000), uint8(1), uint8(2), uint8(0))
	f.Add([]byte("osd"), uint16(3000), uint16(20000), uint8(2), uint8(0), uint8(0))
	f.Add([]byte("mon"), uint16(100), uint16(30000), uint8(3), uint8(0), uint8(3))
	f.Add([]byte("pg"), uint16(200), uint16(30000), uint8(4), uint8(1), uint8(5))
	f.Add([]byte("x"), uint16(9000), uint16(100), uint8(1), uint8(0), uint8(0))
	f.Fuzz(func(t *testing.T, seed []byte, limitHint, sizeHint uint16, op, i, j uint8) {
		if len(seed) == 0 {
			seed = []byte{0}
		}
		payload := bytes.Repeat(seed, int(sizeHint)/len(seed)+1)[:sizeHint]
		cs := &v1.ChangeSet{
			Metadata: &v1.ChangeMetadata{MessageId: "m", ScanType: "full", IsFinalBatch: op%2 == 1, TotalBatches: int32(i)},
			Added:    []*v1.ResourceChange{{Identifier: &v1.ResourceIdentifier{Kind: "K", Name: strings.ToValidUTF8(string(seed), "?")}, RawJson: payload}},
		}
		limit := 1024 + int(limitHint)%16384

		var frames []*v1.ChangeSet
		if err := Send(context.Background(), cs, limit, func(_ context.Context, c *v1.ChangeSet) error {
			if c.Fragment == nil && proto.Size(c) > limit {
				t.Fatalf("an unfragmented message exceeds the limit")
			}
			frames = append(frames, proto.Clone(c).(*v1.ChangeSet))
			return nil
		}); err != nil {
			t.Fatalf("send: %v", err)
		}
		for _, frame := range frames {
			if proto.Size(frame) > limit {
				t.Fatalf("frame of %d bytes exceeds the limit %d", proto.Size(frame), limit)
			}
		}

		// Clean delivery: one output, equal to the source, on the last frame.
		a := &Assembler{}
		for k, frame := range frames {
			out, err := a.Accept(frame)
			if err != nil {
				a.Close()
				t.Fatalf("clean delivery rejected fragment %d: %v", k, err)
			}
			if (out != nil) != (k == len(frames)-1) {
				a.Close()
				t.Fatalf("fragment %d of %d: output %v", k, len(frames), out != nil)
			}
			if out != nil && !proto.Equal(cs, out) {
				a.Close()
				t.Fatal("reassembled ChangeSet differs from the source")
			}
		}
		a.Close()

		// Perturbed delivery.
		n := len(frames)
		perturbed := append([]*v1.ChangeSet(nil), frames...)
		x, y := int(i)%n, int(j)%n
		mustYieldNothing := n > 1
		switch op % 5 {
		case 0:
			return
		case 4:
			// A corrupted payload byte. Only a fragmented transfer is checked.
			if n == 1 {
				return
			}
			corrupt := proto.Clone(perturbed[x]).(*v1.ChangeSet)
			p := corrupt.Fragment.Payload
			p[int(j)%len(p)] ^= 1 << (j % 8)
			perturbed[x] = corrupt
		case 1:
			perturbed = append(perturbed[:x:x], perturbed[x+1:]...)
		case 2:
			perturbed = append(perturbed[:x+1:x+1], perturbed[x:]...)
			mustYieldNothing = false // a duplicated last fragment follows a complete transfer
		case 3:
			if x == y {
				return
			}
			perturbed[x], perturbed[y] = perturbed[y], perturbed[x]
		}
		a = &Assembler{}
		defer a.Close()
		outputs := 0
		for _, frame := range perturbed {
			out, err := a.Accept(frame)
			if err != nil {
				return // the stream fails; the agent replays from its own copy
			}
			if out == nil {
				continue
			}
			outputs++
			if !proto.Equal(cs, out) {
				t.Fatal("perturbed transfer produced a different ChangeSet")
			}
			if mustYieldNothing {
				t.Fatalf("op %d produced a ChangeSet from an incomplete, reordered or corrupted transfer", op%5)
			}
		}
		if outputs > 1 && n > 1 {
			t.Fatalf("a transfer was delivered %d times", outputs)
		}
	})
}
