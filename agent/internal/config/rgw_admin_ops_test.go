package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testCertPEM(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestRGWAdminOpsDefaultsOffAndTheCAFileIsChecked(t *testing.T) {
	setTestCredentials(t)
	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.False(t, cfg.RGWAdminOpsEnabled, "the binary's default is off")
	assert.Empty(t, cfg.RGWAdminOpsCAFile)

	dir := t.TempDir()
	good := filepath.Join(dir, "ca.crt")
	require.NoError(t, os.WriteFile(good, testCertPEM(t), 0o600))
	empty := filepath.Join(dir, "empty.crt")
	require.NoError(t, os.WriteFile(empty, nil, 0o600))

	for name, tc := range map[string]struct {
		enabled, file string
		ok            bool
	}{
		"on with a good bundle": {"true", good, true},
		"on without a bundle":   {"true", "", true},
		"on with a missing one": {"true", filepath.Join(dir, "missing.crt"), false},
		"on with an empty one":  {"true", empty, false},
		"off ignores the file":  {"false", empty, true},
	} {
		t.Run(name, func(t *testing.T) {
			setTestCredentials(t)
			t.Setenv("AGENT_RGW_ADMIN_OPS_ENABLED", tc.enabled)
			t.Setenv("AGENT_RGW_ADMIN_OPS_CA_FILE", tc.file)
			cfg, err := LoadConfig()
			if tc.ok {
				require.NoError(t, err)
				assert.Equal(t, tc.enabled == "true", cfg.RGWAdminOpsEnabled)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), "AGENT_RGW_ADMIN_OPS_CA_FILE")
		})
	}
}
