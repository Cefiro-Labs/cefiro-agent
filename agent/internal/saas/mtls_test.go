package saas

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func TestOAuthAndGRPCUseConfiguredMutualTLS(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "local TLS fixture"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	require.NoError(t, err)
	key, err := x509.MarshalPKCS8PrivateKey(private)
	require.NoError(t, err)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certPath, certPEM, 0600))
	require.NoError(t, os.WriteFile(keyPath, keyPEM, 0600))
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(certPEM))
	serverTLS := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}
	apiCfg := config.APIConfig{Host: "127.0.0.1", ClientID: "test", ClientSecret: "test", TLS: config.TLSConfig{CAFile: certPath, ClientCertFile: certPath, ClientKeyFile: keyPath}}
	loaded, err := apiCfg.TLS.Load()
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS.Clone())))
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	client, err := Dial(listener.Addr().String(), true, loaded, testTokens)
	require.NoError(t, err)
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	require.NoError(t, client.WaitForReady(ctx))
	for name, clientTLS := range map[string]*tls.Config{
		"missing client certificate": {MinVersion: tls.VersionTLS12, RootCAs: roots},
		"untrusted server":           {MinVersion: tls.VersionTLS12, RootCAs: x509.NewCertPool(), Certificates: []tls.Certificate{cert}},
	} {
		t.Run(name, func(t *testing.T) {
			rejected, err := Dial(listener.Addr().String(), true, clientTLS, testTokens)
			require.NoError(t, err)
			defer rejected.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 700*time.Millisecond)
			defer cancel()
			err = rejected.WaitForReady(ctx)
			require.Error(t, err)
			// Spec: docs/specs/agent-connection.md, error classification. The
			// dial names the TLS failure and the runner stops instead of
			// redialling forever on a bare "context deadline exceeded".
			require.Contains(t, err.Error(), "last connection error")
			if name == "untrusted server" {
				require.False(t, agenterrors.IsTransient(err), "%v", err)
			}
		})
	}
	endpoint := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.TLS.PeerCertificates) == 0 {
			t.Error("OAuth request missing client certificate")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"ory_at_mutual_tls_token","expires_in":3600,"token_type":"Bearer"}`)
	}))
	endpoint.TLS = serverTLS.Clone()
	endpoint.StartTLS()
	defer endpoint.Close()
	apiCfg.HTTP = config.HTTPConfig{Scheme: "https", Port: endpoint.Listener.Addr().(*net.TCPAddr).Port, TokenPath: "/oauth2/token"}
	tokens := auth.NewTokenManager(slog.New(slog.NewTextHandler(io.Discard, nil)), apiCfg)
	defer func() { _ = tokens.StopContext(context.Background()) }()
	token, err := tokens.GetToken(ctx)
	require.NoError(t, err)
	require.Equal(t, "ory_at_mutual_tls_token", token)
}
