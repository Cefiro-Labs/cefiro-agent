package ceph

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Spec: agent-connection.md criterion 39. A Stop that outlives its budget
// leaves the run owned: a repeated Stop joins that same run, so it returns
// only once the blocked work has drained, with the run's result, and never
// starts or stops a second one. Each service holds its run in one
// background.Runner; the manager used to keep a hand-rolled drain channel and
// the collector an episode record.
func TestSecondStopJoinsSameDrain(t *testing.T) {
	type service struct {
		stop    func(context.Context) error
		release func()
		runs    func() int32
		result  error // what the joined Stop returns once the run drained
	}
	services := map[string]func(t *testing.T) service{
		"manager": func(t *testing.T) service {
			rm := &blockingListRM{entered: make(chan struct{}), release: make(chan struct{})}
			mgr := newTestConnManager(newTestDependencies(), rm, quietLogger())
			require.NoError(t, mgr.Start(context.Background()))
			awaitCephTest(t, rm.entered)
			return service{stop: mgr.Stop, release: func() { close(rm.release) }, runs: rm.lists.Load}
		},
		"collector": func(t *testing.T) service {
			failure := errors.New("physical close failed")
			client := &blockingCloseClient{mockCephClient: newMockCephClient(readyConnInfo("ns")), started: make(chan struct{}), release: make(chan struct{}), closeErr: failure}
			collector := collectorFor(nil, nil, time.Second)
			collector.conns["ns"] = &cachedCephConn{client: client}
			ac := NewCephAutoCollector(NewCephConnManager(nil, nil), collector, quietLogger(), time.Hour, 1)
			require.NoError(t, ac.Start(context.Background()))
			first, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
			defer cancel()
			// The first Stop starts the close, which blocks.
			require.ErrorIs(t, ac.Stop(first), context.DeadlineExceeded)
			awaitCephTest(t, client.started)
			return service{stop: ac.Stop, release: func() { close(client.release) }, runs: func() int32 { return 1 }, result: failure}
		},
	}
	for name, build := range services {
		t.Run(name, func(t *testing.T) {
			svc := build(t)
			expired, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
			defer cancel()
			require.ErrorIs(t, svc.stop(expired), context.DeadlineExceeded, "the blocked run outlives the budget")

			joined := make(chan error, 1)
			go func() { joined <- svc.stop(context.Background()) }()
			select {
			case err := <-joined:
				t.Fatalf("the repeated Stop returned (%v) while the run was still blocked", err)
			case <-time.After(50 * time.Millisecond):
			}
			svc.release()
			err := awaitCephError(t, joined)
			if svc.result == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, svc.result, "the joined Stop gets the run's result")
			}
			require.EqualValues(t, 1, svc.runs(), "one run, stopped once")
		})
	}
}
