package grpcutil

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

func selfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "cefiro-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func serveTLS(t *testing.T, cfg *tls.Config) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

type permanent interface{ Permanent() bool }

func waitErr(t *testing.T, addr string, creds credentials.TransportCredentials) error {
	t.Helper()
	conn, err := grpc.NewClient(DialTarget(addr), grpc.WithTransportCredentials(creds))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	err = WaitForReady(ctx, conn)
	if err == nil {
		t.Fatal("WaitForReady succeeded; want a connection failure")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the timeout must stay in the chain: %v", err)
	}
	t.Logf("dial error: %v", err)
	return err
}

// Spec: docs/specs/agent-connection.md, error classification. A dial that
// times out because the TLS handshake fails names the handshake failure and
// declares itself permanent: retrying cannot fix a CA, certificate or mTLS
// configuration. It used to surface only as "context deadline exceeded" and
// redial forever.
func TestWaitForReadyReportsHandshakeFailureAsPermanent(t *testing.T) {
	addr := serveTLS(t, &tls.Config{Certificates: []tls.Certificate{selfSignedCert(t)}, MinVersion: tls.VersionTLS12})
	err := waitErr(t, addr, credentials.NewTLS(&tls.Config{RootCAs: x509.NewCertPool(), MinVersion: tls.VersionTLS12}))
	if !strings.Contains(err.Error(), "x509") {
		t.Fatalf("the last connection error is missing: %v", err)
	}
	var p permanent
	if !errors.As(err, &p) || !p.Permanent() {
		t.Fatalf("a certificate failure must be permanent: %v", err)
	}
}

// A server that requires a client certificate the agent does not present
// (mTLS misconfiguration) is permanent when the client reads the server's
// alert. Under TLS 1.3 the alert follows the client's completed handshake, so
// a write can lose the race and surface as a broken pipe; that attempt stays
// transient, and the error still names it.
func TestWaitForReadyReportsMissingClientCertificate(t *testing.T) {
	cert := selfSignedCert(t)
	addr := serveTLS(t, &tls.Config{Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAnyClientCert, MinVersion: tls.VersionTLS12})
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	err = waitErr(t, addr, credentials.NewTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}))
	var p permanent
	if !errors.As(err, &p) {
		t.Fatalf("the last connection error is missing: %v", err)
	}
	if strings.Contains(err.Error(), "certificate required") && !p.Permanent() {
		t.Fatalf("a rejected client certificate must be permanent: %v", err)
	}
}

// A plaintext client against a TLS server (or the reverse) is a configuration
// error too.
func TestWaitForReadyReportsPlaintextAgainstTLSAsPermanent(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer() // plaintext server
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	err = waitErr(t, lis.Addr().String(), credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12}))
	var p permanent
	if !errors.As(err, &p) || !p.Permanent() {
		t.Fatalf("TLS against a plaintext server must be permanent: %v", err)
	}
}

// A refused connection is an outage: the error names it and stays transient.
func TestWaitForReadyReportsRefusalAsTransient(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	err = waitErr(t, addr, insecure.NewCredentials())
	if !strings.Contains(err.Error(), "connection refused") {
		t.Fatalf("the last connection error is missing: %v", err)
	}
	var p permanent
	if errors.As(err, &p) && p.Permanent() {
		t.Fatalf("a refused connection must stay transient: %v", err)
	}
}

// Spec: docs/specs/agent-self-termination.md (API TLS failure after
// connect). A channel that is failing reports its last connection error
// with the dial's classification: a certificate failure is permanent, a
// refused connection is not.
func TestLastConnectionErrorClassifiesLikeTheDial(t *testing.T) {
	failing := func(addr string, creds credentials.TransportCredentials) (string, bool) {
		conn, err := grpc.NewClient(DialTarget(addr), grpc.WithTransportCredentials(creds))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
		defer cancel()
		_ = WaitForReady(ctx, conn)
		return LastConnectionError(context.Background(), conn)
	}
	addr := serveTLS(t, &tls.Config{Certificates: []tls.Certificate{selfSignedCert(t)}, MinVersion: tls.VersionTLS12})
	last, permanent := failing(addr, credentials.NewTLS(&tls.Config{RootCAs: x509.NewCertPool(), MinVersion: tls.VersionTLS12}))
	if !permanent || !strings.Contains(last, "x509") {
		t.Fatalf("a certificate failure must be permanent: %q %t", last, permanent)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	refused := lis.Addr().String()
	_ = lis.Close()
	last, permanent = failing(refused, insecure.NewCredentials())
	if permanent || !strings.Contains(last, "connection refused") {
		t.Fatalf("a refused connection must stay transient: %q %t", last, permanent)
	}
}
