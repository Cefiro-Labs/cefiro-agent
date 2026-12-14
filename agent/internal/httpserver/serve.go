package httpserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
)

// The agent's HTTP servers (diagnostic and metrics) start and stop the same
// way: serve binds and serves, shutdown stops.

// serve binds server's address with listen before it returns, so a bind
// failure (a port already held) reaches the caller, and serves on it in a
// goroutine. The returned channel is closed once Serve returned.
func serve(server *http.Server, listen func(string, string) (net.Listener, error), logger *slog.Logger, name string) (<-chan struct{}, error) {
	ln, err := listen("tcp", server.Addr)
	if err != nil {
		return nil, fmt.Errorf("%s listen on %s: %w", name, server.Addr, err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		if err := server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error(name+" error", "error", err)
		}
	}()
	return served, nil
}

// shutdown stops server gracefully within ctx. When ctx ends first, it closes
// the connections still open, which cancels their requests' contexts. It
// returns once Serve returned (served; nil for a server that never served),
// with the graceful shutdown's error.
func shutdown(ctx context.Context, server *http.Server, served <-chan struct{}) error {
	err := server.Shutdown(ctx)
	if err != nil {
		err = errors.Join(err, server.Close())
	}
	if served != nil {
		<-served
	}
	return err
}
