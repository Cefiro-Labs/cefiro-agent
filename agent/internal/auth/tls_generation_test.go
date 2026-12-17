package auth

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// selfSignedCAPEM is a fresh self-signed CA certificate in PEM.
func selfSignedCAPEM(t *testing.T, name string) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// Spec: agent-connection.md criterion 45. The token client uses the TLS
// generation the configuration read at startup: a CA file rotated on disk
// afterwards (the kubelet updates mounted Secrets and ConfigMaps on its own)
// is read only by a restarted agent, so the token endpoint never trusts
// another CA than the gRPC channel. It used to read the files again when it
// was built.
func TestTokenManagerUsesTheLoadedTLSGeneration(t *testing.T) {
	first, second := selfSignedCAPEM(t, "first CA"), selfSignedCAPEM(t, "rotated CA")
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caFile, first, 0o600))
	t.Setenv("AGENT_API_CLIENT_ID", "id")
	t.Setenv("AGENT_API_CLIENT_SECRET", "secret")
	t.Setenv("AGENT_API_TLS_CA_FILE", caFile)
	cfg, err := config.LoadConfig()
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(caFile, second, 0o600))
	tm := newTokenManager(slog.New(slog.DiscardHandler), cfg.API)
	transport, ok := tm.httpClient.Transport.(*http.Transport)
	require.True(t, ok)
	loaded := x509.NewCertPool()
	require.True(t, loaded.AppendCertsFromPEM(first))
	assert.True(t, loaded.Equal(transport.TLSClientConfig.RootCAs), "the token client trusts the CA read at startup, not the rotated one")
}
