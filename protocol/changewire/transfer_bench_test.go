package changewire

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"
	"context"
	"fmt"
	"google.golang.org/protobuf/proto"
	"strings"
	"testing"
)

// Exercises a full inventory larger than one default gRPC message. Run the
// compiled test binary under /usr/bin/time to measure RSS without compiler cost.
func BenchmarkInventoryTransfer(b *testing.B) {
	st, raw, err := resourcewire.Encode([]byte(`{"size":18446744073709551615,"payload":"` + strings.Repeat("x", 512) + `"}`))
	if err != nil {
		b.Fatal(err)
	}
	cs := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: "benchmark", IsFinalBatch: true}}
	for i := 0; i < 20000; i++ {
		cs.Added = append(cs.Added, &v1.ResourceChange{Identifier: &v1.ResourceIdentifier{Kind: "ConfigMap", Name: fmt.Sprint(i)}, Data: st, RawJson: raw})
	}
	b.SetBytes(int64(proto.Size(cs)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a := &Assembler{}
		var delivered *v1.ChangeSet
		err := Send(context.Background(), cs, 15<<20, func(_ context.Context, frame *v1.ChangeSet) error {
			out, err := a.Accept(frame)
			if out != nil {
				delivered = out
			}
			return err
		})
		a.Close()
		if err != nil || delivered == nil || len(delivered.Added) != 20000 {
			b.Fatalf("incomplete transfer: %v", err)
		}
	}
}
