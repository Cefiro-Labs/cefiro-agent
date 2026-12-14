package grpcutil

import (
	"fmt"
	"testing"
)

// permanentText classifies a last connection error the way a dial timeout
// (NotReadyError.Permanent) and a failing channel (LastConnectionError) do.
func permanentText(msg string) bool {
	return (&NotReadyError{LastConnectionError: msg}).Permanent()
}

// Spec: docs/specs/agent-connection.md, criteria 14, 24 and 25. Only TLS text
// makes a connection error permanent; a host name in a DNS or refused
// connection error does not, whatever it spells. The live-server tests below
// cannot pin this: the TLS 1.3 client-certificate alert races a broken pipe,
// and no test server has a host name.
func TestPermanentConnectionErrorTable(t *testing.T) {
	const handshake = `connection error: desc = "transport: authentication handshake failed: `
	const dialing = `connection error: desc = "transport: Error while dialing: `
	for _, tc := range []struct {
		msg       string
		permanent bool
	}{
		{handshake + `tls: failed to verify certificate: x509: certificate signed by unknown authority"`, true},
		{handshake + `tls: failed to verify certificate: x509: certificate is valid for api.example, not certificate-gw.corp.example"`, true},
		{`x509: certificate signed by unknown authority`, true},
		{handshake + `remote error: tls: certificate required"`, true},
		{handshake + `remote error: tls: bad certificate"`, true},
		{handshake + `remote error: tls: handshake failure"`, true},
		{handshake + `remote error: tls: protocol version not supported"`, true},
		{handshake + `tls: first record does not look like a TLS handshake"`, true},

		{dialing + `dial tcp: lookup certificate-gw.corp.example on 10.96.0.10:53: no such host"`, false},
		{dialing + `dial tcp: lookup certificate-gw.corp.example: no such host"`, false},
		{dialing + `dial tcp: lookup x509: no such host"`, false},
		{dialing + `dial tcp: lookup api.x509: no such host"`, false},
		{dialing + `dial tcp: lookup certificate-tls: no such host"`, false},
		{dialing + `dial tcp: lookup remote-error.tls: i/o timeout"`, false},
		{dialing + `dial tcp x509:443: connect: connection refused"`, false},
		{dialing + `dial tcp 10.0.0.5:443: connect: connection refused"`, false},
		{dialing + `dial tcp 10.0.0.5:443: connect: connection reset by peer"`, false},
		{handshake + `write tcp 10.0.0.9:51234->10.0.0.5:443: write: broken pipe"`, false},
		{handshake + `EOF"`, false},
		{`net/http: TLS handshake timeout`, false},
		{``, false},
	} {
		if got := permanentText(tc.msg); got != tc.permanent {
			t.Errorf("Permanent(%q) = %t, want %t", tc.msg, got, tc.permanent)
		}
	}
}

// isHostName reports whether h is made of the bytes of a DNS name
// (underscores included, as in SRV-style labels). An IPv6 literal is hex
// digits and ':' only, so it cannot spell "x509" or "tls" at all.
func isHostName(h string) bool {
	if h == "" || len(h) > 253 {
		return false
	}
	for i := 0; i < len(h); i++ {
		switch c := h[i]; {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9', c == '.', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

// Spec: docs/specs/agent-connection.md, criteria 14 and 25. For every host
// name, the errors the dialer reports while resolving or connecting to it
// stay transient.
func FuzzHostNameNeverMakesAConnectionErrorPermanent(f *testing.F) {
	for _, host := range []string{
		"certificate-gw.corp.example", "x509", "api.x509", "tls", "certificate-tls",
		"remote-error.tls", "handshake-failure-tls", "first-record-does-not-look-like.tls",
		"cefiro-api.cefiro.svc", "TLS", "X509",
	} {
		f.Add(host)
	}
	f.Fuzz(func(t *testing.T, host string) {
		if !isHostName(host) {
			return
		}
		for _, form := range []string{
			`connection error: desc = "transport: Error while dialing: dial tcp: lookup %s on 10.96.0.10:53: no such host"`,
			`connection error: desc = "transport: Error while dialing: dial tcp: lookup %s: no such host"`,
			`connection error: desc = "transport: Error while dialing: dial tcp: lookup %s on 10.96.0.10:53: server misbehaving"`,
			`connection error: desc = "transport: Error while dialing: dial tcp: lookup %s: i/o timeout"`,
			`connection error: desc = "transport: Error while dialing: dial tcp %s:443: connect: connection refused"`,
			`connection error: desc = "transport: Error while dialing: dial tcp: address %s: missing port in address"`,
		} {
			msg := fmt.Sprintf(form, host)
			if permanentText(msg) {
				t.Fatalf("host %q made a dial failure permanent: %s", host, msg)
			}
		}
	})
}
