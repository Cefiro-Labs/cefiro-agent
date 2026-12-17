package logtail

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	"google.golang.org/grpc/metadata"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stest "k8s.io/client-go/testing"
)

type fakeAgentCommandClient struct {
	shipErr error
	shipN   int
	// metadata is what the last ShipLogs call carried.
	metadata metadata.MD
}

func (f *fakeAgentCommandClient) CommandStream(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[pb.CommandResult, pb.Command], error) {
	return nil, status.Error(codes.Unimplemented, "not used")
}
func (f *fakeAgentCommandClient) ReportChanges(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[pb.ChangeSet, pb.ChangeResponse], error) {
	return nil, status.Error(codes.Unimplemented, "not used")
}
func (f *fakeAgentCommandClient) SubmitCommandResult(context.Context, *pb.CommandResult, ...grpc.CallOption) (*pb.CommandResultReceipt, error) {
	return nil, status.Error(codes.Unimplemented, "not used")
}
func (f *fakeAgentCommandClient) ShipLogs(ctx context.Context, in *pb.LogBatch, _ ...grpc.CallOption) (*pb.ShipLogsAck, error) {
	f.shipN++
	f.metadata, _ = metadata.FromOutgoingContext(ctx)
	if f.shipErr != nil {
		return nil, f.shipErr
	}
	return &pb.ShipLogsAck{}, nil
}

func cephPod() *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rook-ceph-mon-a",
			Namespace: "rook-ceph",
			Labels:    map[string]string{"rook_cluster": "rook-ceph", "app": "rook-ceph-mon"},
		},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "mon"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

func newLogtailKube(listErr error) *fake.Clientset {
	cs := fake.NewSimpleClientset(cephPod())
	if listErr != nil {
		cs.PrependReactor("list", "pods", func(action k8stest.Action) (bool, runtime.Object, error) {
			return true, nil, listErr
		})
	}
	return cs
}

func newTestService(t testing.TB, kube *fake.Clientset, client *fakeAgentCommandClient) *Service {
	s := NewService(
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.LogsConfig{PollInterval: time.Hour, MaxBatchBytes: 1024 * 1024, StartupLookback: time.Minute},
		kube,
		func() []string { return []string{"rook-ceph"} },
		client,
	)
	t.Cleanup(s.pods.stop)
	return s
}

// watermarkOf is the committed watermark of a container: where its next read
// resumes.
func watermarkOf(s *Service, key string) (watermark, bool) {
	st, ok := s.sources[key]
	if !ok || !st.shipped {
		return watermark{}, false
	}
	return st.wm, true
}

// committed is watermarkOf without the presence flag.
func committed(s *Service, key string) watermark {
	wm, _ := watermarkOf(s, key)
	return wm
}

// setWatermark commits wm for key, as an acknowledged ship does.
func setWatermark(s *Service, key string, wm watermark) {
	s.commitWatermarks(map[string]watermark{key: wm})
}

// A pod installed while the agent was already running is read from its start,
// however late discovery hands us its namespace — that's the operator-install
// log. An older pod stays on the StartupLookback window.
func TestService_FirstReadSince(t *testing.T) {
	s := newTestService(t, fake.NewSimpleClientset(), &fakeAgentCommandClient{})
	s.startedAt = time.Now().Add(-time.Hour)

	installed := cephPod()
	started := metav1.NewTime(time.Now().Add(-12 * time.Minute)) // after startedAt, older than the 1m lookback
	installed.Status.StartTime = &started
	assert.Equal(t, started.Time, s.firstReadSince(installed))

	preexisting := cephPod()
	old := metav1.NewTime(time.Now().Add(-30 * 24 * time.Hour))
	preexisting.Status.StartTime = &old
	// StartupLookback (1m in the test config), not a 30-day backfill.
	assert.WithinDuration(t, time.Now().Add(-time.Minute), s.firstReadSince(preexisting), time.Second)

	// No StartTime reported yet: the lookback window is the only safe answer.
	assert.WithinDuration(t, time.Now().Add(-time.Minute), s.firstReadSince(cephPod()), time.Second)
}

func TestService_Tick_ShipFailureDoesNotAdvanceWatermark(t *testing.T) {
	kube := newLogtailKube(nil)
	client := &fakeAgentCommandClient{shipErr: errors.New("network down")}
	s := newTestService(t, kube, client)

	readLogs := func(_ context.Context, _, _, _ string, _ watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		return []*pb.LogEntry{{Line: "x"}}, watermark{ts: time.Now()}, 1, time.Time{}, nil
	}

	s.readLogs = readLogs

	s.tick(context.Background())
	_, ok := watermarkOf(s, "rook-ceph/rook-ceph-mon-a/mon")
	assert.False(t, ok, "watermark must not advance on ship failure")
}

// A container that only emits blank lines produces no shippable entries, but it
// DID consume a window. If that advance isn't committed the same window is
// re-read every tick forever. The real reader runs over the stream, not a fake.
func TestService_Tick_AdvancesWatermarkWithoutShippableLines(t *testing.T) {
	kube := newLogtailKube(nil)
	client := &fakeAgentCommandClient{}
	s := newTestService(t, kube, client)
	// Records of the kubelet's format, with a timestamp and blank text.
	blank := time.Now().Add(-time.Second).UTC().Format(time.RFC3339Nano) + " \n"
	s.openLogs = func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(blank + blank)), nil
	}

	s.tick(context.Background())
	assert.Equal(t, 0, client.shipN, "nothing shippable")
	wm, ok := watermarkOf(s, "rook-ceph/rook-ceph-mon-a/mon")
	require.True(t, ok, "watermark must advance past consumed-but-unshippable lines")
	assert.False(t, wm.ts.IsZero())
}

// Kubelet spec criterion 18: from no pause, Unimplemented pauses shipping for
// 10 minutes and ResourceExhausted for 1 minute; Unavailable or any other error
// leaves shipping unpaused. handleShipError never sees a capacity rejection:
// ship pauses for it itself, for 1 minute, and returns nil. Every pause is
// timed on the service clock, fixed here away from the wall clock, and a tick
// reads nothing until the pause ends.
func TestService_HandleShipError(t *testing.T) {
	cases := []struct {
		name  string
		err   error
		ship  bool          // the error answers ship's ShipLogs call instead of going to handleShipError
		pause time.Duration // 0: no pause
	}{
		{"unimplemented", status.Error(codes.Unimplemented, "nope"), false, 10 * time.Minute},
		{"resource exhausted", status.Error(codes.ResourceExhausted, "cap"), false, time.Minute},
		{"unavailable", status.Error(codes.Unavailable, "down"), false, 0},
		{"plain error", errors.New("other"), false, 0},
		{"capacity rejection", agentwire.CapacityPolicyRejectedError(), true, time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeAgentCommandClient{}
			s := newTestService(t, newLogtailKube(nil), client)
			now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
			s.clock = func() time.Time { return now }
			reads := 0
			s.readLogs = func(_ context.Context, _, _, _ string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
				reads++
				return nil, wm, 0, time.Time{}, nil
			}

			if tc.ship {
				client.shipErr = tc.err
				require.NoError(t, s.ship(context.Background(), []*pb.LogEntry{{Line: "x"}}))
				require.Equal(t, 1, client.shipN)
			} else {
				s.handleShipError(tc.err, 3)
			}
			if tc.pause == 0 {
				require.True(t, s.pausedUntil.IsZero(), "pausedUntil = %v", s.pausedUntil)
				s.tick(context.Background())
				assert.Equal(t, 1, reads, "an unpaused tick reads")
				return
			}
			require.Equal(t, now.Add(tc.pause), s.pausedUntil)
			now = s.pausedUntil.Add(-time.Nanosecond)
			s.tick(context.Background())
			assert.Equal(t, 0, reads, "a paused tick reads nothing")
			now = s.pausedUntil
			s.tick(context.Background())
			assert.Equal(t, 1, reads, "the pause ends on the service clock")
		})
	}
}

func TestService_Ship_Success(t *testing.T) {
	client := &fakeAgentCommandClient{}
	s := newTestService(t, fake.NewSimpleClientset(), client)
	require.NoError(t, s.ship(context.Background(), []*pb.LogEntry{{Line: "ok"}}))
	assert.Equal(t, 1, client.shipN)
	// The call says which capacity protocol it speaks: without it a restricted
	// subscription answers FailedPrecondition, which logtail retries every
	// tick, instead of the terminal agentwire.CapacityPolicyRejectedError. The
	// bearer token and the instance identity are the connection interceptors'
	// (saas.Dial, agent-connection criteria 56 and 64): the call sets neither.
	assert.Equal(t, []string{agentwire.CapacityProtocolV1}, client.metadata.Get(agentwire.CapacityProtocolHeader))
	assert.Empty(t, client.metadata.Get("authorization"))
}

// A panicking tick is recovered and counted once in cefiro_storage_agent_panics_total
// (logtail, tick), and the next tick still runs.
func TestService_Run_RecoversPanickingTick(t *testing.T) {
	panics := metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")

	s := newTestService(t, nil, nil)
	s.namespaces = func() []string { panic("boom") }
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); s.Run(ctx) }()
		time.Sleep(2*time.Hour + time.Millisecond) // two ticks of the test service's hourly poll
		cancel()
		<-done
	})

	assert.Equal(t, 2.0, panics.Added("component", "logtail", "operation", "tick"))
}

func TestService_Run_StopsOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newTestService(t, fake.NewSimpleClientset(), &fakeAgentCommandClient{})
		s.cfg.PollInterval = 20 * time.Millisecond
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			s.Run(ctx)
			close(done)
		}()
		time.Sleep(50 * time.Millisecond)
		// Every goroutine of the bubble is blocked: no tick is writing the map.
		synctest.Wait()
		require.NotEmpty(t, s.pods.caches, "the ticks started a pod cache")
		caches := make([]*podCache, 0, len(s.pods.caches))
		for _, pc := range s.pods.caches {
			caches = append(caches, pc)
		}
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("Run did not stop on cancel")
		}
		for _, pc := range caches {
			select {
			case <-pc.done:
			default:
				t.Fatal("Run returned before a pod cache stopped")
			}
		}
		assert.Empty(t, s.pods.caches)
	})
}

// shipServer is an API that accepts every ShipLogs call and counts them.
type shipServer struct {
	pb.UnimplementedAgentCommandServer
	ships atomic.Int32
}

func (s *shipServer) ShipLogs(context.Context, *pb.LogBatch) (*pb.ShipLogsAck, error) {
	s.ships.Add(1)
	return &pb.ShipLogsAck{}, nil
}

// The service ships every tick through the one client it was built with, over
// the agent's one API connection. Once that connection is closed, a tick's
// ship fails with codes.Canceled through the ordinary ship-failure path: it
// commits nothing and panics nowhere. (The client used to be resolved per
// call from the agent's connection, which after a close built a client over a
// nil connection, and every tick nil-dereferenced into safeTick's recover.)
func TestServiceUsesFixedClient(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	api := &shipServer{}
	srv := grpc.NewServer()
	pb.RegisterAgentCommandServer(srv, api)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	var logs bytes.Buffer
	s := NewService(slog.New(slog.NewTextHandler(&logs, nil)),
		config.LogsConfig{PollInterval: time.Hour, StartupLookback: time.Minute}, newLogtailKube(nil),
		func() []string { return []string{"rook-ceph"} }, pb.NewAgentCommandClient(conn))
	t.Cleanup(s.pods.stop)
	base := time.Now().Truncate(time.Second)
	reads := 0
	s.readLogs = func(_ context.Context, ns, pod, container string, _ watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		reads++
		ts := base.Add(time.Duration(reads) * time.Second)
		return []*pb.LogEntry{{Namespace: ns, Pod: pod, Container: container, TimestampNanos: ts.UnixNano(), Line: "x"}},
			watermark{ts: ts, lineAtTS: 1}, 64, time.Time{}, nil
	}
	const key = "rook-ceph/rook-ceph-mon-a/mon"

	s.tick(context.Background())
	s.tick(context.Background())
	require.EqualValues(t, 2, api.ships.Load(), "one ShipLogs per tick over the one connection")
	shipped := committed(s, key)
	require.Equal(t, base.Add(2*time.Second), shipped.ts)

	require.NoError(t, conn.Close())
	s.tick(context.Background())
	require.Equal(t, 3, reads)
	require.EqualValues(t, 2, api.ships.Load())
	require.Equal(t, shipped, committed(s, key), "a failed ship commits nothing")
	require.Contains(t, logs.String(), "ship failed")
	require.Contains(t, logs.String(), "Canceled")
}
