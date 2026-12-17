package checker

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPreflightHTTPFailureRetainsStatusAndRetryHint(t *testing.T) {
	for _, code := range []int{429, 500, 502, 503, 504, 400, 401, 403, 404} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Retry-After", "120")
				http.Error(w, "private diagnostic", code)
			}))
			defer server.Close()
			host, port, err := net.SplitHostPort(server.Listener.Addr().String())
			require.NoError(t, err)
			n, err := strconv.Atoi(port)
			require.NoError(t, err)
			checker := New(nil, nil, &fakeTM{token: "test-token"}, config.APIConfig{Host: host, HTTP: config.HTTPConfig{Port: n, Scheme: "http"}})
			started := time.Now()
			err = checker.checkAPIConnectivity(t.Context())
			require.Error(t, err)
			require.Equal(t, code == 429 || code >= 500, agenterrors.IsTransient(err))
			require.NotContains(t, err.Error(), "private diagnostic")
			if code == 401 {
				require.False(t, agenterrors.IsTransient(err), "a 401 is permanent")
				require.ErrorContains(t, err, "requires authorization")
			} else {
				var status *agenterrors.HTTPStatusError
				require.ErrorAs(t, err, &status)
				require.Equal(t, code, status.StatusCode)
				require.GreaterOrEqual(t, status.RetryAt.Sub(started), 120*time.Second)
			}
		})
	}
}
