package reporting

import (
	"context"
	"testing"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The status the API closes ReportChanges with when its transfer slots are full.
func transferBusy() error {
	return status.Error(codes.ResourceExhausted, "report transfer concurrency exhausted")
}

// Criterion 17 of docs/specs/agent-kinds-and-outbox.md: the agent treats a
// full set of API transfer slots as transient. It reconnects with backoff, and
// the watchdog does not restart the pod for it.
func TestTransferBusyIsRetriedWithBackoff(t *testing.T) {
	err := transferBusy()
	require.True(t, agenterrors.IsTransient(err), "retriers must not stop on it")
	require.True(t, agenterrors.ExternalConnectionFailure(err), "the watchdog must not restart the pod for it")
	require.False(t, streamutil.IsIdentityConflict(err))
	require.False(t, streamutil.IsExpectedDisconnect(err), "it is paced by the reconnector's cooldown, not retried at once")

	rh := testResponseHandler(t)
	reconnect := make(chan error, 1)
	rh.SetStreamErrorCallback(func(err error) { reconnect <- err })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go rh.HandleResponses(ctx, &mockReportChangesStream{recvErr: err})
	select {
	case got := <-reconnect:
		require.Equal(t, codes.ResourceExhausted, status.Code(got))
	case <-time.After(2 * time.Second):
		t.Fatal("the closed stream did not trigger a reconnection")
	}
}

// A report whose transfer is refused because the API's slots are full is
// dropped like any failed send and not queued again: the reconnection's full
// scan and RADOS resync send the state again.
func TestTransferBusyKeepsReportV2(t *testing.T) {
	qp := testQueueProcessor(4)
	cs := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: "large-dump", ScanType: "rados:full"}}
	require.NoError(t, qp.EnqueueChangeSet(context.Background(), cs, time.Second))
	queued := <-qp.changesQueue
	qp.queuedBytes.Add(-int64(proto.Size(queued)))

	keepRunning := qp.processQueuedChangeSet(context.Background(), queued, receiptSender(func(context.Context, *v1.ChangeSet) error { return transferBusy() }))
	require.True(t, keepRunning, "the response handler, not the send worker, reconnects the closed stream")
	require.Empty(t, qp.changesQueue, "the refused report is not queued again")
}
