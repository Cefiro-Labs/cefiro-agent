package reporting

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// recordingSender keeps every set it is asked to send.
type recordingSender struct {
	mu   sync.Mutex
	sent []*v1.ChangeSet
}

func (s *recordingSender) Send(_ context.Context, cs *v1.ChangeSet) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, cs)
	return nil
}

func (s *recordingSender) only(t *testing.T) *v1.ChangeSet {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Len(t, s.sent, 1)
	return s.sent[0]
}

func reportClusterStatus(svc *Service, collected time.Time) {
	svc.ReportRadosChange(cephcontract.CephResourceChange{Resource: "cluster_status", Namespace: "rook-ceph", Payload: []byte(`{"health":{"status":"HEALTH_OK"}}`), CollectedAt: collected, ScanType: "incremental", MessageID: "rados-1"})
}

// Criterion 42 of docs/specs/agent-kinds-and-outbox.md: a RADOS report
// queued in memory leaves with the time from its collection to its send. The
// node's wall clock reaches ScanTime only, so receipt minus the age is the
// collection instant on the API's clock however far the node's clock is off.
// Before, the report carried ScanTime alone, and the API stored the node's
// clock: 90 s ahead hid fresh telemetry, 6 minutes ahead closed the stream.
func TestObservationAgeCancelsAgentClockSkew(t *testing.T) {
	const wait = 2500 * time.Millisecond  // collection to send, queue wait included
	const latency = 40 * time.Millisecond // send to the API's receipt
	for _, skew := range []time.Duration{90 * time.Second, 6 * time.Minute} {
		t.Run("node clock "+skew.String()+" ahead", func(t *testing.T) {
			svc := testReportingService(t)
			svc.running = true
			qp := svc.queueProcessor
			trueCollection := time.Now()
			// The node's clock reads `skew` ahead, at the collection and at the send.
			nodeCollection := trueCollection.Round(0).Add(skew)
			reportClusterStatus(svc, nodeCollection)
			require.Len(t, qp.changesQueue, 1)
			qp.clock = func() time.Time { return nodeCollection.Add(wait) }
			sender := &recordingSender{}
			require.True(t, qp.processQueuedChangeSet(context.Background(), <-qp.changesQueue, acked(qp, sender)))

			md := sender.only(t).Metadata
			require.True(t, nodeCollection.Equal(md.ScanTime.AsTime()), "ScanTime keeps the node's reading")
			require.NotNil(t, md.ObservationAgeMillis, "a RADOS report sent from memory carries its age")
			require.EqualValues(t, wait.Milliseconds(), md.GetObservationAgeMillis())
			receipt := trueCollection.Add(wait + latency)
			observed := receipt.Add(-time.Duration(md.GetObservationAgeMillis()) * time.Millisecond)
			require.True(t, trueCollection.Add(latency).Equal(observed), "the API's instant does not depend on the skew: %s", observed.Sub(trueCollection))
		})
	}
	// A clock step between collection and send (NTP correcting a node that
	// ran 6 minutes ahead) leaves ScanTime with the old reading. The age is
	// measured on the monotonic clock, not from ScanTime.
	t.Run("node clock stepped back after the collection", func(t *testing.T) {
		svc := testReportingService(t)
		svc.running = true
		qp := svc.queueProcessor
		collected := time.Now()
		reportClusterStatus(svc, collected)
		require.Len(t, qp.changesQueue, 1)
		queued := <-qp.changesQueue
		queued.Metadata.ScanTime = timestamppb.New(collected.Add(6 * time.Minute))
		qp.clock = func() time.Time { return collected.Add(wait) }
		sender := &recordingSender{}
		require.True(t, qp.processQueuedChangeSet(context.Background(), queued, acked(qp, sender)))
		md := sender.only(t).Metadata
		require.NotNil(t, md.ObservationAgeMillis)
		require.EqualValues(t, wait.Milliseconds(), md.GetObservationAgeMillis())
	})
}

// Criterion 42: only a RADOS report queued in memory carries an age; no
// other report has one (the API caps an age-less ScanTime at receipt).
func TestOtherReportsCarryNoObservationAge(t *testing.T) {
	qp := testQueueProcessor(4)
	for _, scanType := range []string{"event", "full"} {
		cs := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{ScanType: scanType, ScanTime: timestamppb.Now()}, Updated: []*v1.ResourceChange{{Identifier: &v1.ResourceIdentifier{Kind: "KubernetesEvent", Name: "e"}}}}
		require.NoError(t, qp.EnqueueChangeSet(context.Background(), cs, enqueueTimeout))
		sender := &recordingSender{}
		require.True(t, qp.processQueuedChangeSet(context.Background(), <-qp.changesQueue, acked(qp, sender)))
		require.Nil(t, sender.only(t).Metadata.ObservationAgeMillis, scanType)
	}
}
