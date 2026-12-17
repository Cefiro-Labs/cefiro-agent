package changewire

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"os"
	"strings"
	"testing"
)

func TestFragmentedSnapshotOnlyPublishesAfterCompleteTransfer(t *testing.T) {
	cs := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: "receipt", IsFinalBatch: true}, Added: []*v1.ResourceChange{{Data: &structpb.Struct{Fields: map[string]*structpb.Value{"data": structpb.NewStringValue(strings.Repeat("x", 5000))}}}}}
	var frames []*v1.ChangeSet
	if err := Send(context.Background(), cs, 2048, func(_ context.Context, c *v1.ChangeSet) error { frames = append(frames, c); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(frames) < 2 {
		t.Fatal("not fragmented")
	}
	a := &Assembler{}
	defer a.Close()
	for i, f := range frames {
		out, err := a.Accept(f)
		if err != nil {
			t.Fatal(err)
		}
		if i < len(frames)-1 && out != nil {
			t.Fatal("partial snapshot escaped")
		}
		if i == len(frames)-1 && !proto.Equal(cs, out) {
			t.Fatal("payload changed")
		}
	}
}
func TestInvalidTransferRemovesStaging(t *testing.T) {
	a := &Assembler{}
	f := &v1.ChangeSet{Fragment: &v1.ChangeFragment{TransferId: "id", Index: 0, Count: 2, TotalBytes: 2, Sha256: make([]byte, 32), Payload: []byte("x")}}
	if _, err := a.Accept(f); err != nil {
		t.Fatal(err)
	}
	path := a.file.Name()
	if _, err := a.Accept(f); err == nil {
		t.Fatal("duplicate fragment accepted")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("staging leaked")
	}
}
func TestUnfinishedTransferIsRemovedOnDisconnect(t *testing.T) {
	a := &Assembler{}
	_, err := a.Accept(&v1.ChangeSet{Fragment: &v1.ChangeFragment{TransferId: "id", Count: 2, TotalBytes: 2, Sha256: make([]byte, 32), Payload: []byte("x")}})
	if err != nil {
		t.Fatal(err)
	}
	path := a.file.Name()
	a.Close()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("staging leaked")
	}
}
