package k8s

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"
)

// Reachability tells whether the Kubernetes API still answers the agent, so
// an agent that lost it can give its identity up to a replacement that has it
// (docs/specs/agent-self-termination.md, kubernetes_unreachable). Any answer
// from the API server, whatever its status (a 403 or a 5xx included), proves
// it reachable. Only a request that got no answer at all (dial, TLS, reset,
// timeout) is a failure; one its caller cancelled counts for nothing.
type Reachability struct {
	host string

	mu sync.Mutex
	// failingSince is the first failure since the last answer; zero while
	// the API answers.
	failingSince time.Time
	bound        time.Duration
	onLoss       func(detail string)
	fired        bool
}

// TrackReachability makes every client later built from cfg report to the
// returned Reachability. Its round tripper is the innermost wrapper, so it sees
// the API server's own answer before another wrapper turns it into an error (a
// refused redirect is still an answer).
func TrackReachability(cfg *rest.Config) *Reachability {
	r := &Reachability{}
	if u, err := url.Parse(cfg.Host); err == nil {
		r.host = u.Host
	}
	cfg.WrapTransport = transport.Wrappers(func(rt http.RoundTripper) http.RoundTripper {
		return reachabilityProbe{next: rt, reach: r}
	}, cfg.WrapTransport)
	return r
}

// OnSustainedLoss arms fn to run once, when requests to the Kubernetes API
// have failed without a single answer over at least bound: the first and the
// latest failure since the last answer are bound apart. A bound of 0 never
// arms it. fn runs on the goroutine of the request that crossed the bound.
func (r *Reachability) OnSustainedLoss(bound time.Duration, fn func(detail string)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if bound <= 0 {
		return
	}
	r.bound, r.onLoss = bound, fn
}

type reachabilityProbe struct {
	next  http.RoundTripper
	reach *Reachability
}

func (p reachabilityProbe) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := p.next.RoundTrip(req)
	if p.reach.host == "" || req.URL.Host == p.reach.host {
		p.reach.observe(req.Context(), err)
	}
	return resp, err
}

func (r *Reachability) observe(ctx context.Context, err error) {
	if err != nil && errors.Is(ctx.Err(), context.Canceled) {
		return // The caller gave up; the API may well have answered.
	}
	now := time.Now()
	r.mu.Lock()
	if err == nil {
		r.failingSince = time.Time{}
		r.mu.Unlock()
		return
	}
	if r.failingSince.IsZero() {
		r.failingSince = now
	}
	span, bound := now.Sub(r.failingSince), r.bound
	var fire func(string)
	if r.onLoss != nil && !r.fired && span >= bound {
		r.fired, fire = true, r.onLoss
	}
	r.mu.Unlock()
	if fire != nil {
		fire(fmt.Sprintf("the Kubernetes API answered no request for %s (limit %s); last error: %v", span.Round(time.Second), bound, err))
	}
}
