package kubelet

// Spec: docs/specs/kubelet-and-node-telemetry.md, Fallback in auto mode
// (criteria 7, 8 and 48).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/nodefs"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

const (
	// specProbeWorkers is W in criterion 48: probes in flight at once.
	specProbeWorkers = 16
	// specProbeDialTimeout bounds a probe's connection attempt (criterion 8).
	specProbeDialTimeout = 5 * time.Second
	// specAttemptTimeout bounds every request attempt, direct or through the
	// API-server proxy (criterion 8).
	specAttemptTimeout = 15 * time.Second
	// specProbeTick is how often the prober looks for nodes to probe.
	specProbeTick = time.Minute
)

// droppingNetwork stands in for agent-to-kubelet traffic inside a synctest
// bubble: a connection to an address in refused fails at once (a closed port
// answers with a reset); any other is never answered, as where a firewall or
// NetworkPolicy drops the packets, and fails only when the dial gives up.
type droppingNetwork struct {
	refused map[string]bool

	mu      sync.Mutex
	dials   int
	pending int
}

func (n *droppingNetwork) dial(ctx context.Context, network, address string) (net.Conn, error) {
	n.mu.Lock()
	n.dials++
	n.pending++
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		n.pending--
		n.mu.Unlock()
	}()
	if n.refused[address] {
		return nil, &net.OpError{Op: "dial", Net: network, Err: syscall.ECONNREFUSED}
	}
	select {
	case <-ctx.Done():
		return nil, &net.OpError{Op: "dial", Net: network, Err: ctx.Err()}
	case <-time.After(2 * time.Minute): // the kernel's own SYN retries end
		return nil, &net.OpError{Op: "dial", Net: network, Err: syscall.ETIMEDOUT}
	}
}

func (n *droppingNetwork) inFlight() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.pending
}

// drain lets every dial the HTTP transport still runs give up before the
// bubble ends: the transport keeps dialing after the request that started
// it is abandoned.
func (n *droppingNetwork) drain(t *testing.T) {
	t.Helper()
	time.Sleep(3 * time.Minute)
	synctest.Wait()
	if p := n.inFlight(); p != 0 {
		t.Fatalf("%d dials still pending", p)
	}
}

// unreachableNodes are count nodes whose kubelets the network drops.
func unreachableNodes(count int) []runtime.Object {
	nodes := make([]runtime.Object, count)
	for i := range nodes {
		nodes[i] = nodeAt(fmt.Sprintf("n%03d", i), fmt.Sprintf("10.0.%d.%d", i/250, i%250+1), 10250)
	}
	return nodes
}

// Criteria 8 and 48: where the kubelet port drops packets every probe waits
// out its bound, so the first pass over N such nodes must not take N of them:
// it finishes within ceil(N/W) x 15 s, in fact within ceil(N/W) x 5 s since a
// probe's connection attempt gives up after 5 seconds, and leaves every node
// on the proxy.
func TestFirstPassOfUnreachableNodesIsConcurrent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const count = 40
		network := &droppingNetwork{}
		c, err := New(restWithCA(nil), fake.NewSimpleClientset(unreachableNodes(count)...), Options{Mode: ModeAuto, Token: agentTokenOptIn, dial: network.dial}, testLogger(io.Discard))
		if err != nil {
			t.Fatal(err)
		}
		stubProxy(c, summaryJSON, nil)
		t.Cleanup(func() { network.drain(t) })
		start := time.Now()
		c.probeOnce(t.Context())
		elapsed := time.Since(start)
		rounds := time.Duration((count + specProbeWorkers - 1) / specProbeWorkers)
		if bound := rounds * requestTimeout; elapsed > bound {
			t.Errorf("the first pass over %d unreachable nodes took %v, want at most %v", count, elapsed, bound)
		}
		if bound := rounds * specProbeDialTimeout; elapsed > bound {
			t.Errorf("the first pass took %v: a probe's connection attempt is not bounded by %v", elapsed, specProbeDialTimeout)
		}
		if got := len(c.ProxyNodes()); got != count || network.dials != count {
			t.Errorf("after the pass: %d nodes on the proxy and %d dials, want %d of each", got, network.dials, count)
		}
	})
}

// Criteria 8 and 48: a node that switches is re-applied (OnChange) while the
// rest of the pass still waits on unreachable kubelets, and the callbacks of
// later switches never overlap.
func TestSwitchReappliesBeforePassEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		objects := unreachableNodes(8)
		// The first node refuses at once: it falls back to the proxy
		// immediately; the other seven drop packets.
		network := &droppingNetwork{refused: map[string]bool{"10.0.0.1:10250": true}}
		c, err := New(restWithCA(nil), fake.NewSimpleClientset(objects...), Options{Mode: ModeAuto, Token: agentTokenOptIn, dial: network.dial}, testLogger(io.Discard))
		if err != nil {
			t.Fatal(err)
		}
		stubProxy(c, summaryJSON, nil)
		var calls, running atomic.Int32
		var overlapped atomic.Bool
		c.OnChange(func() {
			if running.Add(1) > 1 {
				overlapped.Store(true)
			}
			calls.Add(1)
			time.Sleep(time.Second) // a re-apply takes a while
			running.Add(-1)
		})
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(func() { stopProber(t, cancel, c); network.drain(t) })
		if err := c.Start(ctx); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if calls.Load() != 1 || network.inFlight() == 0 {
			t.Fatalf("with the pass still waiting on %d kubelets: %d re-applies, want 1 for the node that switched", network.inFlight(), calls.Load())
		}
		if got := c.ProxyNodes(); len(got) != 1 || got[0] != "n000" {
			t.Fatalf("ProxyNodes = %v, want [n000]", got)
		}
		// The dropped probes give up; their switches are re-applied too,
		// one callback at a time.
		time.Sleep(2 * requestTimeout)
		synctest.Wait()
		if got := len(c.ProxyNodes()); got != len(objects) || calls.Load() < 2 || overlapped.Load() {
			t.Fatalf("after the pass: %d nodes on the proxy, %d re-applies, overlapping %v", got, calls.Load(), overlapped.Load())
		}
	})
}

// Criterion 8: only auto runs the prober. In proxy, and in direct with or
// without a kubelet reader (whose Start does run the token refresher), no
// node is listed and no kubelet is dialled, however many probe ticks pass.
// auto, in the same harness, is the control: there the prober lists the node
// and dials its kubelet.
func TestProberNeverRunsOutsideAuto(t *testing.T) {
	for _, tc := range []struct {
		name  string
		mode  Mode
		token func(*testing.T) TokenOptions
	}{
		{"proxy", ModeProxy, func(*testing.T) TokenOptions { return TokenOptions{} }},
		{"direct with the agent's token", ModeDirect, func(*testing.T) TokenOptions { return agentTokenOptIn }},
		{"direct with a kubelet reader", ModeDirect, readerOptions},
		{"auto (control)", ModeAuto, readerOptions},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				api := &tokenAPI{tokens: []string{readerToken}}
				cs := api.clientset()
				if err := cs.Tracker().Add(nodeAt("n1", "10.0.0.1", 10250)); err != nil {
					t.Fatal(err)
				}
				var lists atomic.Int32
				cs.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
					lists.Add(1)
					return false, nil, nil // counted, then served from the tracker
				})
				// The kubelet refuses at once: a probe, if one ran, costs no time.
				network := &droppingNetwork{refused: map[string]bool{"10.0.0.1:10250": true}}
				c, err := New(restWithCA(nil), cs, Options{Mode: tc.mode, Token: tc.token(t), dial: network.dial}, testLogger(io.Discard))
				if err != nil {
					t.Fatal(err)
				}
				proxyCalls := stubProxy(c, summaryJSON, nil)
				ctx, cancel := context.WithCancel(t.Context())
				if err := c.Start(ctx); err != nil {
					t.Fatal(err)
				}
				time.Sleep(2*specProbeTick + time.Second) // past two probe ticks
				synctest.Wait()
				stopProber(t, cancel, c)
				network.mu.Lock()
				dials := network.dials
				network.mu.Unlock()
				if tc.mode == ModeAuto {
					if lists.Load() == 0 || dials == 0 {
						t.Fatalf("the control saw no prober: %d node lists, %d kubelet dials", lists.Load(), dials)
					}
					return
				}
				if lists.Load() != 0 || dials != 0 || proxyCalls.Load() != 0 {
					t.Fatalf("%s ran a prober: %d node lists, %d kubelet dials, %d proxy reads", tc.mode, lists.Load(), dials, proxyCalls.Load())
				}
			})
		})
	}
}

// Criterion 8: each request attempt, direct or through the API-server proxy,
// ends within 15 seconds when nothing answers (packets dropped, so only the
// kernel's own retries would end the dial, minutes later). direct and proxy
// return the error; auto falls back to the proxy after the one bounded
// direct attempt.
func TestEveryKubeletAttemptIsBounded(t *testing.T) {
	for _, mode := range []Mode{ModeDirect, ModeAuto, ModeProxy} {
		t.Run(string(mode), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				network := &droppingNetwork{}
				t.Cleanup(func() { network.drain(t) })
				var c *Client
				var err error
				if mode == ModeProxy {
					// The real proxy path: the REST client's transport dials an
					// API server that never answers.
					cs, cerr := kubernetes.NewForConfig(&rest.Config{Host: "https://apiserver.invalid", Dial: network.dial})
					if cerr != nil {
						t.Fatal(cerr)
					}
					c, err = New(nil, cs, Options{Mode: ModeProxy}, testLogger(io.Discard))
				} else {
					c, err = New(restWithCA(nil), fake.NewSimpleClientset(), Options{Mode: mode, Token: agentTokenOptIn, dial: network.dial}, testLogger(io.Discard))
				}
				if err != nil {
					t.Fatal(err)
				}
				var proxyCalls *atomic.Int32
				if mode == ModeAuto {
					proxyCalls = stubProxy(c, summaryJSON, nil)
				}
				start := time.Now()
				body, err := c.Get(t.Context(), nodeAt("n1", "10.0.0.1", 10250), "/stats/summary")
				if elapsed := time.Since(start); elapsed > specAttemptTimeout {
					t.Errorf("the request took %v, want at most %v", elapsed, specAttemptTimeout)
				}
				network.mu.Lock()
				dials := network.dials
				network.mu.Unlock()
				if dials == 0 {
					t.Fatal("nothing was dialled: the request never reached the dropping network")
				}
				switch mode {
				case ModeAuto:
					if err != nil || string(body) != summaryJSON || proxyCalls.Load() != 1 || len(c.ProxyNodes()) != 1 {
						t.Fatalf("auto: body %q, err %v, %d proxy reads, proxy nodes %v; want the proxy fallback", body, err, proxyCalls.Load(), c.ProxyNodes())
					}
				default:
					if err == nil {
						t.Fatalf("%s: no error from a kubelet that never answers", mode)
					}
				}
			})
		})
	}
}

// stopProber cancels and stops c inside a bubble.
func stopProber(t *testing.T, cancel context.CancelFunc, c *Client) {
	t.Helper()
	cancel()
	if err := c.Stop(context.Background()); err != nil {
		t.Error(err)
	}
}

// Criterion 7: while the prober runs, a request for a node whose fallback
// expired stays on the proxy and never pays a direct attempt; only a probe
// moves the node back to direct. Without the prober, the next request after
// the re-probe interval tries direct, as before.
func TestExpiredFallbackStaysOnProxyUntilProbe(t *testing.T) {
	ks := newKubeletServer(t, http.StatusOK)
	cs := fake.NewSimpleClientset()
	var lists atomic.Int32
	// The prober runs but lists nothing, so it neither probes nor prunes:
	// the test drives the one probe itself.
	cs.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		lists.Add(1)
		return true, nil, errors.New("list failed")
	})
	c, err := New(restWithCA(ks.caPEM()), cs, Options{Mode: ModeAuto, Token: agentTokenOptIn}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1_000_000, 0)
	var now atomic.Int64
	now.Store(start.UnixNano())
	c.now = func() time.Time { return time.Unix(0, now.Load()) }
	proxyCalls := stubProxy(c, summaryJSON, nil)
	node := nodeAt("n1", "127.0.0.1", ks.port(t))
	c.state["n1"] = &nodeState{useProxy: true, retryDirectAt: start.Add(reprobeInterval), warned: true}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); lists.Load() == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the prober never ran")
		}
	}
	now.Store(start.Add(reprobeInterval + time.Minute).UnixNano())
	for range 3 {
		if _, err := c.Get(ctx, node, "/stats/summary"); err != nil {
			t.Fatal(err)
		}
	}
	if ks.hits.Load() != 0 || proxyCalls.Load() != 3 {
		t.Fatalf("expired fallback with the prober running: %d direct attempts, %d proxy reads; want 0 and 3", ks.hits.Load(), proxyCalls.Load())
	}
	c.probe(ctx, node)
	if _, err := c.Get(ctx, node, "/stats/summary"); err != nil {
		t.Fatal(err)
	}
	if ks.hits.Load() != 2 || proxyCalls.Load() != 3 || len(c.ProxyNodes()) != 0 {
		t.Fatalf("after a successful probe: %d direct, %d proxy, nodes %v; want the request served directly", ks.hits.Load(), proxyCalls.Load(), c.ProxyNodes())
	}

	// Without the prober, the request itself retries direct after the
	// interval.
	cancel()
	if err := c.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	c.markProxy("n1", errors.New("refused"))
	now.Store(start.Add(2*reprobeInterval + 2*time.Minute).UnixNano())
	if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
		t.Fatal(err)
	}
	if ks.hits.Load() != 3 {
		t.Fatalf("without the prober: %d direct attempts, want the expired fallback retried directly", ks.hits.Load())
	}
}

// Criterion 7 and Node filesystem stats: a node-fs cycle over nodes whose
// fallback expired reads every one of them through the proxy, while the
// prober re-probes them, instead of spending its 45 s budget on direct
// attempts that the network drops.
func TestNodefsCycleNotDelayedByExpiredNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const count = 20
		objects := unreachableNodes(count)
		cs := fake.NewSimpleClientset(objects...)
		network := &droppingNetwork{}
		c, err := New(restWithCA(nil), cs, Options{Mode: ModeAuto, Token: agentTokenOptIn, dial: network.dial}, testLogger(io.Discard))
		if err != nil {
			t.Fatal(err)
		}
		stubProxy(c, summaryJSON, nil)
		for i := range count {
			c.state[fmt.Sprintf("n%03d", i)] = &nodeState{useProxy: true, retryDirectAt: time.Now().Add(-time.Second), warned: true}
		}
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(func() { stopProber(t, cancel, c); network.drain(t) })
		if err := c.Start(ctx); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // the prober is running (and re-probing every node)
		sent := make(chan *pb.CommandResult, 8)
		collector := nodefs.NewCollector(testLogger(io.Discard), cs, c, func(r *pb.CommandResult) error {
			sent <- r
			return nil
		})
		if err := collector.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := collector.Stop(context.Background()); err != nil {
				t.Error(err)
			}
		})
		first := <-sent
		read := map[string]bool{}
		for _, ts := range first.GetScrapedMetrics().GetTimeseries() {
			for _, l := range ts.GetLabels() {
				if l.GetName() == "cefiro_name" {
					read[l.GetValue()] = true
				}
			}
		}
		if len(read) != count {
			t.Errorf("the first node-fs cycle read %d of %d nodes on an expired fallback", len(read), count)
		}
	})
}
