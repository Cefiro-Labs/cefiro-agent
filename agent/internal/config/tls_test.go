package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTLSPathsAreBoundFromEnvironment(t *testing.T) {
	// Binding must reach Unmarshal even though these optional keys have no default.
	t.Setenv("AGENT_API_CLIENT_ID", "test")
	t.Setenv("AGENT_API_CLIENT_SECRET", "test")
	t.Setenv("AGENT_API_TLS_CLIENT_CERT_FILE", "/missing/client.pem")
	_, err := LoadConfig()
	require.ErrorContains(t, err, "certificate and key must be configured together")
}

// testCA is a self-signed CA that issues server certificates for one name.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newTestCA(t *testing.T, name string) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return testCA{cert: cert, key: key}
}

func (ca testCA) pemFile(t *testing.T) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw}), 0o600))
	return file
}

// keyPairFiles writes the CA's own certificate and key as PEM files, a usable
// client key pair.
func (ca testCA) keyPairFiles(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	der, err := x509.MarshalECPrivateKey(ca.key)
	require.NoError(t, err)
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw}), 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}), 0o600))
	return certFile, keyFile
}

func (ca testCA) serverCert(t *testing.T, host string) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: host}, DNSNames: []string{host},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return cert
}

// Spec: docs/specs/agent-connection.md criterion 45. With
// AGENT_API_TLS_CA_FILE the API is pinned to that CA: the token endpoint, gRPC
// and the pre-flight all use this configuration, and a certificate for the API
// host that another CA signed fails verification, even when the system trusts
// that CA. Appending the system roots needs AGENT_API_TLS_CA_APPEND_SYSTEM=true.
// The CA file used to be appended to the system roots, so any publicly trusted
// certificate for the host was accepted next to the private CA.
func TestTLSConfigWithCAFileTrustsOnlyThatCA(t *testing.T) {
	const host = "api.cefiro.internal"
	private, public := newTestCA(t, "private API CA"), newTestCA(t, "publicly trusted CA")
	saved := systemCertPool
	t.Cleanup(func() { systemCertPool = saved })
	systemCertPool = func() (*x509.CertPool, error) {
		pool := x509.NewCertPool()
		pool.AddCert(public.cert)
		return pool, nil
	}
	caFile := private.pemFile(t)
	own, foreign := private.serverCert(t, host), public.serverCert(t, host)
	verify := func(cfg *tls.Config, cert *x509.Certificate) error {
		_, err := cert.Verify(x509.VerifyOptions{Roots: cfg.RootCAs, DNSName: host})
		return err
	}

	pinned, err := TLSConfig{CAFile: caFile}.Load()
	require.NoError(t, err)
	require.NotNil(t, pinned.RootCAs)
	require.NoError(t, verify(pinned, own))
	require.Error(t, verify(pinned, foreign), "a certificate from a system-trusted CA must not verify against a pinned private CA")

	appended, err := TLSConfig{CAFile: caFile, CAAppendSystem: true}.Load()
	require.NoError(t, err)
	require.NoError(t, verify(appended, own))
	require.NoError(t, verify(appended, foreign), "the opt-in adds the system roots")

	// Without a CA file the transports use the system roots (RootCAs nil).
	system, err := TLSConfig{}.Load()
	require.NoError(t, err)
	require.Nil(t, system.RootCAs)
}

// The opt-in is reachable from the environment.
func TestCAAppendSystemIsBoundFromEnvironment(t *testing.T) {
	setTestCredentials(t)
	cfg, err := LoadConfig()
	require.NoError(t, err)
	require.False(t, cfg.API.TLS.CAAppendSystem, "pinned by default")
	t.Setenv("AGENT_API_TLS_CA_APPEND_SYSTEM", "true")
	cfg, err = LoadConfig()
	require.NoError(t, err)
	require.True(t, cfg.API.TLS.CAAppendSystem)
}

// Spec: agent-connection.md criterion 45. LoadConfig reads the API's TLS
// files once: every ClientTLS is a copy of that generation, so the token
// endpoint, the gRPC channel and each pre-flight round trust the same CA and
// present the same certificate even when the files rotate on disk, and a
// change to one copy never reaches the next. They used to read the files four
// times, the pre-flight once per round.
func TestAPIClientTLSIsOneGeneration(t *testing.T) {
	first := newTestCA(t, "first")
	caFile := first.pemFile(t)
	certFile, keyFile := first.keyPairFiles(t)
	setTestCredentials(t)
	t.Setenv("AGENT_API_TLS_CA_FILE", caFile)
	t.Setenv("AGENT_API_TLS_CLIENT_CERT_FILE", certFile)
	t.Setenv("AGENT_API_TLS_CLIENT_KEY_FILE", keyFile)
	cfg, err := LoadConfig()
	require.NoError(t, err)
	before := cfg.API.ClientTLS()

	// The kubelet updates the mounted files: another CA and key pair.
	rotated := newTestCA(t, "rotated")
	rotatedCert, rotatedKey := rotated.keyPairFiles(t)
	for dst, src := range map[string]string{caFile: rotated.pemFile(t), certFile: rotatedCert, keyFile: rotatedKey} {
		data, err := os.ReadFile(src)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(dst, data, 0o600))
	}
	fresh, err := cfg.API.TLS.Load()
	require.NoError(t, err)
	require.False(t, fresh.RootCAs.Equal(before.RootCAs), "the files did rotate")

	after := cfg.API.ClientTLS()
	require.True(t, before.RootCAs.Equal(after.RootCAs), "one CA generation")
	require.Len(t, after.Certificates, 1)
	require.Equal(t, first.cert.Raw, after.Certificates[0].Certificate[0], "one client certificate generation")
	require.Equal(t, uint16(tls.VersionTLS12), after.MinVersion)

	before.InsecureSkipVerify = true
	require.False(t, cfg.API.ClientTLS().InsecureSkipVerify, "each use gets its own copy")
}

// An APIConfig that LoadConfig did not build (a test's) reads its files at
// each use, and one whose files are unusable fails every handshake naming the
// setting instead of falling back to the system roots.
func TestClientTLSOfAnUnloadedConfigFailsClosed(t *testing.T) {
	cfg := APIConfig{TLS: TLSConfig{CAFile: filepath.Join(t.TempDir(), "missing.pem")}}
	got := cfg.ClientTLS()
	require.NotNil(t, got.VerifyConnection)
	require.ErrorContains(t, got.VerifyConnection(tls.ConnectionState{}), "AGENT_API_TLS_CA_FILE")

	insecure := APIConfig{TLS: TLSConfig{InsecureSkipVerify: true}}.ClientTLS()
	require.True(t, insecure.InsecureSkipVerify)
	require.Nil(t, insecure.VerifyConnection)
}
