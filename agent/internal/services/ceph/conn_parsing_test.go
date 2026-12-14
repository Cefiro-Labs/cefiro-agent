package ceph

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func secretWithData(data map[string]interface{}) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "rook-ceph-mon", "namespace": "rook"},
		"data":     data,
	}}
}

// Secret data is base64 on the wire and decoded strictly: plaintext is
// rejected (the old "decode if it parses" heuristic double-decoded
// base64-shaped Ceph keys), and both fields must be present and non-empty.
func TestParseMonSecret(t *testing.T) {
	cases := []struct {
		name      string
		secret    *unstructured.Unstructured
		user, key string
		wantErr   bool
	}{
		{name: "base64 user and key", secret: secretWithData(map[string]interface{}{"ceph-username": b64("client.admin"), "ceph-secret": b64("very-secret-key")}), user: "client.admin", key: "very-secret-key"},
		{name: "base64-shaped key survives intact", secret: secretWithData(map[string]interface{}{"ceph-username": b64("client.admin"), "ceph-secret": b64("AQABCD==")}), user: "client.admin", key: "AQABCD=="},
		{name: "no data", secret: &unstructured.Unstructured{Object: map[string]interface{}{}}, wantErr: true},
		{name: "plaintext values", secret: secretWithData(map[string]interface{}{"ceph-username": "client.rook", "ceph-secret": "plainsecret"}), wantErr: true},
		{name: "username not base64", secret: secretWithData(map[string]interface{}{"ceph-username": "!!!", "ceph-secret": b64("k")}), wantErr: true},
		{name: "key not base64", secret: secretWithData(map[string]interface{}{"ceph-username": b64("client.admin"), "ceph-secret": "!!!"}), wantErr: true},
		{name: "missing username", secret: secretWithData(map[string]interface{}{"ceph-secret": b64("AQABCD==")}), wantErr: true},
		{name: "missing key", secret: secretWithData(map[string]interface{}{"ceph-username": b64("client.admin")}), wantErr: true},
		{name: "empty username", secret: secretWithData(map[string]interface{}{"ceph-username": b64(""), "ceph-secret": b64("key")}), wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			user, key, err := parseMonSecret(tc.secret)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.user, user)
			assert.Equal(t, tc.key, key)
		})
	}
}

// Criteria 4 and 7 (ceph-connection-and-collection), property: whatever the
// Secret holds, the parse either fails or returns the trimmed, non-empty user
// and key that strict base64 decoding of both values yields. A value that is
// not strict base64 always fails, and no error carries the key, encoded or
// decoded.
func FuzzParseMonSecret(f *testing.F) {
	f.Add(b64("client.admin"), b64("AQABCD=="), true, true)
	f.Add("client.rook", "plainsecret", true, true)
	f.Add(b64(" client.admin\n"), b64(" AQAB "), true, true)
	f.Add(b64(""), b64("AQABCD=="), true, true)
	f.Add(b64("client.admin"), "QUFBQUFBQUFBQUFBQUFBQUFBQUFB!", true, true)
	f.Add(b64("client.admin"), b64("AQABCD=="), true, false)
	f.Fuzz(func(t *testing.T, userEnc, keyEnc string, withUser, withKey bool) {
		data := map[string]interface{}{}
		if withUser {
			data["ceph-username"] = userEnc
		}
		if withKey {
			data["ceph-secret"] = keyEnc
		}
		user, key, err := parseMonSecret(secretWithData(data))
		userRaw, userErr := base64.StdEncoding.DecodeString(userEnc)
		keyRaw, keyErr := base64.StdEncoding.DecodeString(keyEnc)
		if err != nil {
			require.Empty(t, user)
			require.Empty(t, key)
			for _, secret := range []string{keyEnc, strings.TrimSpace(string(keyRaw))} {
				if len(secret) >= 8 {
					require.NotContains(t, err.Error(), secret, "the parse error carries the key")
				}
			}
			return
		}
		require.True(t, withUser && withKey, "a Secret without both keys parsed")
		require.NoError(t, userErr, "a username that is not strict base64 parsed")
		require.NoError(t, keyErr, "a key that is not strict base64 parsed")
		require.NotEmpty(t, user)
		require.NotEmpty(t, key)
		require.Equal(t, strings.TrimSpace(string(userRaw)), user)
		require.Equal(t, strings.TrimSpace(string(keyRaw)), key)
	})
}

func TestParseMonEndpoints(t *testing.T) {
	configMap := func(data map[string]interface{}) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "rook-ceph-mon-endpoints", "namespace": "rook"},
			"data":     data,
		}}
	}
	cases := []struct {
		name string
		cm   *unstructured.Unstructured
		want []string
	}{
		{name: "data key with mon names", cm: configMap(map[string]interface{}{"data": "a=10.0.0.1:6789,b=10.0.0.2:6789"}), want: []string{"10.0.0.1:6789", "10.0.0.2:6789"}},
		{name: "mon_host key", cm: configMap(map[string]interface{}{"mon_host": "10.0.0.3:6789, 10.0.0.4:6789"}), want: []string{"10.0.0.3:6789", "10.0.0.4:6789"}},
		{name: "blank entries dropped", cm: configMap(map[string]interface{}{"data": "mon-a:6789, mon-b:6789, , mon-c:6789"}), want: []string{"mon-a:6789", "mon-b:6789", "mon-c:6789"}},
		{name: "blank data", cm: configMap(map[string]interface{}{"data": "   "})},
		{name: "no data", cm: &unstructured.Unstructured{Object: map[string]interface{}{}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, parseMonEndpoints(tc.cm))
		})
	}
}

// Criterion 4 (ceph-connection-and-collection): the monitor hosts are a sorted
// list, so a reordered endpoint list is the same material, while a duplicate
// endpoint is kept (and so is different material, criterion 6).
func TestNormalizeMonHosts(t *testing.T) {
	cases := map[string][]string{
		"": nil,
		"a=10.1.1.1:6789, b=10.1.1.2:6789,10.1.1.3:6789":  {"10.1.1.1:6789", "10.1.1.2:6789", "10.1.1.3:6789"},
		"a=10.0.0.1:6789,,b=10.0.0.2:6789":                {"10.0.0.1:6789", "10.0.0.2:6789"},
		"b=10.0.0.2:6789,a=10.0.0.1:6789":                 {"10.0.0.1:6789", "10.0.0.2:6789"},
		"c=10.0.0.2:6789,a=10.0.0.1:6789,b=10.0.0.1:6789": {"10.0.0.1:6789", "10.0.0.1:6789", "10.0.0.2:6789"},
	}
	for raw, want := range cases {
		assert.Equal(t, want, normalizeMonHosts(raw), "raw %q", raw)
	}
}

func TestParseCephClusterName(t *testing.T) {
	named := &unstructured.Unstructured{}
	named.SetName("rook-ceph")
	assert.Equal(t, "rook-ceph", parseCephClusterName(named))
	assert.Empty(t, parseCephClusterName(&unstructured.Unstructured{}))
	assert.Empty(t, parseCephClusterName(nil))
}

func drainAutoCollectorChanges(ac *CephAutoCollector) func() {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case _, open := <-ac.Changes():
				if !open {
					return
				}
			case <-stop:
				return
			}
		}
	}()
	return func() { close(stop); <-done }
}
