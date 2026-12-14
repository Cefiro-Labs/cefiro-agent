package httpserver

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"
)

// StartStartupProbe serves process liveness before remote dependencies are
// available. Readiness stays false until the operational diagnostic server
// takes over. No credentials or infrastructure errors are exposed here.
func StartStartupProbe(ctx context.Context, address string) (func(), error) {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health/live", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	notReady := func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "agent starting", http.StatusServiceUnavailable)
	}
	mux.HandleFunc("/health/ready", notReady)
	mux.HandleFunc("/health", notReady)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	return sync.OnceFunc(func() { _ = server.Close(); <-done }), nil
}
