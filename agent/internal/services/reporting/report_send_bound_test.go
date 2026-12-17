package reporting

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// delayedSendStream accepts every set after delay, like a slow uplink taking
// its time over one report-v2 fragment.
type delayedSendStream struct {
	v1.AgentCommand_ReportChangesClient
	delay time.Duration
}

func (s *delayedSendStream) Send(*v1.ChangeSet) error {
	time.Sleep(s.delay)
	return nil
}

// Spec: agent-kinds-and-outbox Limits. Each ReportChanges Send (one fragment)
// is bounded by 30 s whatever discovery.event_send_timeout says: that knob is
// the change buffer's patience for a watch event, and a 1 s or 5 s bound per
// fragment failed every large transfer on a slow uplink as a stream error.
func TestReportSendBoundIgnoresEventSendTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A timed-out Send keeps running until the stream accepts it; let it
		// finish before the bubble ends, whatever the outcome.
		defer time.Sleep(2 * time.Minute)
		client := &mockAgentCommandClient{}
		svc := testReportingServiceOver(t, client)
		require.Equal(t, time.Second, testReportingConfig().Discovery.EventSendTimeout)
		ctx := context.Background()

		openStream(t, svc, client, &delayedSendStream{delay: 20 * time.Second})
		start := time.Now()
		require.NoError(t, svc.streamManager.Send(ctx, dataBatch()), "a fragment slower than event_send_timeout still goes through")
		assert.Equal(t, 20*time.Second, time.Since(start))

		openStream(t, svc, client, &delayedSendStream{delay: time.Minute})
		start = time.Now()
		err := svc.streamManager.Send(ctx, dataBatch())
		require.ErrorIs(t, err, context.DeadlineExceeded, "a wedged send still ends as a stream error")
		assert.Equal(t, 30*time.Second, time.Since(start))
	})
}
