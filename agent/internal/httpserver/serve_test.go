package httpserver

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// loopbackListen listens on a free loopback port and sends its address on
// addr, for a server the test starts and then reaches.
func loopbackListen(addr chan<- string) func(string, string) (net.Listener, error) {
	return func(network, _ string) (net.Listener, error) {
		ln, err := net.Listen(network, "127.0.0.1:0")
		if err == nil {
			addr <- ln.Addr().String()
		}
		return ln, err
	}
}

// heldGatherer blocks every scrape until release is closed; Gather has no
// context, so only the test can end it.
type heldGatherer struct {
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (g *heldGatherer) Gather() ([]*dto.MetricFamily, error) {
	g.once.Do(func() { close(g.entered) })
	<-g.release
	return nil, nil
}

// Spec: agent-lifecycle.md criterion 5. Both HTTP servers stop the same way:
// a graceful shutdown within the budget; past it, the connections still open
// are closed, and Stop returns the timeout once Serve returned. The
// diagnostic server used to call Shutdown alone and never join Serve: a
// snapshot collection still running at the stop kept its connection and its
// context for up to snapshotTimeout, into the later shutdown phases.
func TestServersShareStopSemantics(t *testing.T) {
	type running struct {
		stop     func(context.Context) error
		served   func() <-chan struct{}
		path     string
		inFlight <-chan struct{} // closed once the request reached its handler
		// cancelled is closed once the handler saw its request context end;
		// nil when the handler cannot see it (a Prometheus gatherer).
		cancelled <-chan struct{}
		release   func()
	}
	servers := map[string]func(t *testing.T, addr chan<- string) running{
		"diagnostic": func(t *testing.T, addr chan<- string) running {
			entered, cancelled := make(chan struct{}), make(chan struct{})
			opts := testOptions()
			opts.Address = "127.0.0.1:0"
			opts.ExposeSensitive = true
			opts.CephSnapshots = snapshotSourceFunc(func(ctx context.Context, _ string) (cephcontract.CephStateSnapshot, error) {
				close(entered)
				<-ctx.Done()
				close(cancelled)
				return cephcontract.CephStateSnapshot{}, ctx.Err()
			})
			ds := NewDiagnosticServer(quietLogger(), opts)
			ds.listen = loopbackListen(addr)
			require.NoError(t, ds.Start())
			return running{stop: ds.Stop, served: func() <-chan struct{} { return ds.served }, path: "/ceph/rook-ceph/snapshot",
				inFlight: entered, cancelled: cancelled, release: func() {}}
		},
		"metrics": func(t *testing.T, addr chan<- string) running {
			gatherer := &heldGatherer{entered: make(chan struct{}), release: make(chan struct{})}
			ms := NewMetricsServer("127.0.0.1:0", quietLogger(), gatherer)
			ms.listen = loopbackListen(addr)
			require.NoError(t, ms.Start())
			return running{stop: ms.Stop, served: func() <-chan struct{} { return ms.served }, path: "/metrics",
				inFlight: gatherer.entered, release: func() { close(gatherer.release) }}
		},
	}
	for name, start := range servers {
		t.Run(name, func(t *testing.T) {
			addr := make(chan string, 1)
			srv := start(t, addr)
			defer srv.release()
			requestDone := make(chan error, 1)
			go func() {
				client := &http.Client{Timeout: 30 * time.Second}
				resp, err := client.Get("http://" + <-addr + srv.path)
				if err == nil {
					_, err = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
				requestDone <- err
			}()
			<-srv.inFlight

			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			require.ErrorIs(t, srv.stop(ctx), context.DeadlineExceeded, "the request outlived the graceful budget")
			select {
			case <-srv.served():
			default:
				t.Fatal("Stop returned before Serve did")
			}
			select {
			case err := <-requestDone:
				require.Error(t, err, "the stop closed the connection of the request still running")
			case <-time.After(5 * time.Second):
				t.Fatal("the request still running kept its connection after the stop")
			}
			if srv.cancelled != nil {
				select {
				case <-srv.cancelled:
				case <-time.After(5 * time.Second):
					t.Fatal("the handler's request context was not cancelled by the stop")
				}
			}
		})
	}
}

func TestMetricsServerListenErrorFailsStart(t *testing.T) {
	ms := NewMetricsServer("invalid://bad-address", quietLogger())
	err := ms.Start()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "metrics server listen")
}

// A Stop right after Start still waits for the Serve goroutine Start
// launched.
func TestServerStopWaitsForItsServe(t *testing.T) {
	for range 30 {
		ms := NewMetricsServer("127.0.0.1:0", quietLogger())
		require.NoError(t, ms.Start())
		served := ms.served
		require.NoError(t, ms.Stop(context.Background()))
		select {
		case <-served:
		default:
			t.Fatal("the metrics server's Serve escaped a completed Stop")
		}

		opts := testOptions()
		opts.Address = "127.0.0.1:0"
		ds := NewDiagnosticServer(quietLogger(), opts)
		require.NoError(t, ds.Start())
		served = ds.served
		require.NoError(t, ds.Stop(context.Background()))
		select {
		case <-served:
		default:
			t.Fatal("the diagnostic server's Serve escaped a completed Stop")
		}
	}
}
