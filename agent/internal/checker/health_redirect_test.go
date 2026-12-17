package checker

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHealthNeverSendsCredentialsOrFollowsRedirects(t *testing.T) {
	for _, code := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			var redirected atomic.Int32
			destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Add(1) }))
			defer destination.Close()
			var auth atomic.Value
			source := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				auth.Store(r.Header.Get("Authorization"))
				http.Redirect(w, r, destination.URL, code)
			}))
			defer source.Close()
			host, port, err := net.SplitHostPort(source.Listener.Addr().String())
			require.NoError(t, err)
			n, err := strconv.Atoi(port)
			require.NoError(t, err)
			c := New(nil, nil, &fakeTM{token: "synthetic-test-token"}, config.APIConfig{Host: host, HTTP: config.HTTPConfig{Port: n, Scheme: "https"}, TLS: config.TLSConfig{InsecureSkipVerify: true}})
			require.Error(t, c.checkAPIConnectivity(t.Context()))
			require.Equal(t, "", auth.Load())
			require.Zero(t, redirected.Load(), "HTTPS to HTTP on the same hostname must not be followed")
		})
	}
}
