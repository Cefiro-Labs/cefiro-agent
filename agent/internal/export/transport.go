package export

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"strconv"
	"syscall"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"
)

// errTargetRefused is a dial to an address the exporter never connects to (criterion 33).
var errTargetRefused = errors.New("refused target address")

// guardedControl refuses, when the socket connects, a loopback, link-local, unspecified or multicast address,
// whatever name resolved to it.
func guardedControl(_, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return errTargetRefused
	}
	if ip := net.ParseIP(host); ip == nil || telemetryexport.RefusedAddress(ip) {
		return errTargetRefused
	}
	return nil
}

// newClient is the HTTP client of one destination: its timeout and TLS settings, the guarded dial, no proxy and
// no redirect followed, so a credential never travels to another host (criterion 33).
func newClient(d telemetryexport.Destination, control func(string, string, syscall.RawConn) error) *http.Client {
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: d.TLS.InsecureSkipVerify} // #nosec G402 -- the destination's owner asked for it (D7)
	if d.TLS.CABundle != "" {
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		pool.AppendCertsFromPEM([]byte(d.TLS.CABundle))
		tlsConfig.RootCAs = pool
	}
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second, Control: control}
	return &http.Client{
		Timeout: time.Duration(d.Delivery.TimeoutSeconds) * time.Second,
		Transport: &http.Transport{
			Proxy:                 nil,
			DialContext:           dialer.DialContext,
			TLSClientConfig:       tlsConfig,
			TLSHandshakeTimeout:   10 * time.Second,
			MaxIdleConns:          2,
			MaxIdleConnsPerHost:   2,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: time.Duration(d.Delivery.TimeoutSeconds) * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// errorClass names a failed request without any text of the destination's: one of the classes of D9 (criterion 5).
func errorClass(err error) string {
	var certInvalid x509.CertificateInvalidError
	var unknownAuthority x509.UnknownAuthorityError
	var hostname x509.HostnameError
	var recordHeader tls.RecordHeaderError
	var alert tls.AlertError
	var netErr net.Error
	switch {
	case errors.Is(err, errTargetRefused):
		return telemetryexport.ErrorTarget
	case errors.As(err, &certInvalid), errors.As(err, &unknownAuthority), errors.As(err, &hostname), errors.As(err, &recordHeader), errors.As(err, &alert):
		return telemetryexport.ErrorTLS
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return telemetryexport.ErrorTimeout
	default:
		return telemetryexport.ErrorConnection
	}
}

// OTLP permits replay only for the four transient HTTP responses in its specification.
func retryable(kind string, status int) bool {
	if kind == telemetryexport.KindOTLP {
		return status == http.StatusTooManyRequests || status == http.StatusBadGateway || status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout
	}
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500
}

// maxRetryAfter bounds how long a destination can ask the sender to wait (D8).
const maxRetryAfter = 60 * time.Second

// Retry-After is either a delay in seconds or an HTTP date.
func retryAfter(h http.Header, now time.Time) time.Duration {
	value := h.Get("Retry-After")
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		return time.Duration(min(seconds, uint64(maxRetryAfter/time.Second))) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		return min(max(at.Sub(now), 0), maxRetryAfter)
	}
	return 0
}
