package logtail

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	corev1 "k8s.io/api/core/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every credential shape a Ceph, Rook or CSI component prints loses its value,
// whatever the name's prefix or suffix and whatever the separator; the
// surrounding text is kept.
func TestRedactCredentialShapes(t *testing.T) {
	for _, tc := range []struct {
		line, secret, keep string
	}{
		{"connecting with db_password=Sup3rS3cret!", "Sup3rS3cret!", "db_password="},
		{"oauth access_token=ya29.a0AfH6SMBx", "ya29.a0AfH6SMBx", "access_token="},
		{"env AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMIK7MDENGbPxRfiCY", "wJalrXUtnFEMIK7MDENGbPxRfiCY", "AWS_SECRET_ACCESS_KEY="},
		{"oidc client_secret=c1i3nt-s3cr3t used", "c1i3nt-s3cr3t", " used"},
		{"ROOK_CEPH_SECRET=hunter22 exported", "hunter22", "ROOK_CEPH_SECRET="},
		{"mon_password: m0nPass loaded", "m0nPass", "mon_password: "},
		{"GET / Authorization: Basic dXNlcjpodW50ZXIy", "dXNlcjpodW50ZXIy", "Authorization: Basic "},
		{`headers={"authorization": "Digest username=admin"}`, "username=admin", `"authorization": "Digest `},
		{"login password=hunter2 ok", "hunter2", " ok"},
		{"radosgw-admin --password xyz --uid admin", "xyz", "--uid admin"},
		{"run --access-key AKIAEXAMPLE1 next", "AKIAEXAMPLE1", " next"},
		{`{"x_secret": "a value with spaces", "name": "rgw"}`, "a value with spaces", `"name": "rgw"`},
		{`{"api_key":"k-123456"}`, "k-123456", `"api_key":`},
		{"secret.key = 'quoted single'", "quoted single", "secret.key = "},
		{"s3 endpoint https://admin:pa55word@rgw.local/bucket", "pa55word", "@rgw.local/bucket"},
		{"osd_key = AQBkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw==", "AQBkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw==", "osd_key = "},
		{"keyring:AQBkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw== mon", "AQBkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw==", " mon"},
		{"prefixAQBkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw==", "BkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw", "prefix"},
		{"jwt_eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhZ2VudCJ9.c2lnbmF0dXJl", "eyJzdWIiOiJhZ2VudCJ9", "jwt_"},
		// Header dumps: Go's %v of http.Header or gRPC metadata, JSON lists,
		// and a CGI environment, where "_" precedes the name.
		{"request headers map[Authorization:[Basic dXNlcjpodW50ZXIy] User-Agent:[x]]", "dXNlcjpodW50ZXIy", "Authorization:[Basic "},
		{"req headers: map[authorization:[Bearer hvs.CAESIJlU9JMYEhOPYv4igdhm9PnZDrabYTob] user-agent:[grpc-go]]", "hvs.CAESIJlU9JMYEhOPYv4igdhm9PnZDrabYTob", " user-agent:[grpc-go]]"},
		{`headers={"Authorization":["Basic dXNlcjpodW50ZXIy"],"Host":["rgw"]}`, "dXNlcjpodW50ZXIy", `"Host":["rgw"]`},
		{"HTTP_AUTHORIZATION=Basic dXNlcjpodW50ZXIy", "dXNlcjpodW50ZXIy", "HTTP_AUTHORIZATION=Basic "},
		{"X_AUTHORIZATION: Digest c2VjcmV0LWRpZ2VzdA", "c2VjcmV0LWRpZ2VzdA", "X_AUTHORIZATION: Digest "},
		{"connecting to redis://:hunter2pw@redis:6379/0", "hunter2pw", "@redis:6379/0"},
		{"s3 endpoint https://admin:pa/ss:w0rd@rgw.local/bucket", "pa/ss:w0rd", "@rgw.local/bucket"},
		// S3 and Swift signatures: presigned URLs in RGW's access log, and
		// AWS Authorization values.
		{`beast: 0x7f "GET /bucket/report.pdf?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIDEXAMPLE%2F20261006%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Expires=604800&X-Amz-SignedHeaders=host&X-Amz-Signature=5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7 HTTP/1.1" 200`, "5d672d79c15b", ` HTTP/1.1" 200`},
		{"GET /bucket/o?AWSAccessKeyId=AKIDEXAMPLE&Expires=1791000000&Signature=vjbyPxybdZaNmGa%2ByT272YEAiv4%3D HTTP/1.1", "vjbyPxybdZaNmGa", "&Expires=1791000000&Signature="},
		{"GET /v1/AUTH_test/c/o?temp_url_sig=da39a3ee5e6b4b0d3255bfef95601890afd80709&temp_url_expires=1791000000", "da39a3ee5e6b", "&temp_url_expires=1791000000"},
		{"Authorization: AWS AKIDEXAMPLE:frJIUN8DYpKDtOLCwo//yllqDzg=", "frJIUN8DYpKDtOLCwo", "Authorization: "},
		{`{"Authorization":"AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261006/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=fe5f80f77d5fa3beca038a248ff027d0445342fe2855ddc963176630326f1024","Host":"rgw"}`, "fe5f80f77d5f", `"Host":"rgw"`},
		{"rgw: v4 client signature=fe5f80f77d5fa3beca038a248ff027d0445342fe2855ddc963176630326f1024", "fe5f80f77d5f", "client signature="},
		// A CephX-shaped run inside a token is redacted first; the token
		// around it still loses the rest, and the scheme is kept.
		{"Authorization: Bearer hvs.AQBkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw-tail.of.the.token", "tail.of.the.token", "Authorization: Bearer "},
	} {
		got := RedactCredentials(tc.line)
		assert.NotContains(t, got, tc.secret, tc.line)
		assert.Contains(t, got, tc.keep, tc.line)
		assert.Contains(t, got, "[REDACTED]", tc.line)
	}
	for _, line := range []string{
		"osd.3 pg_epoch: 1203 pg[2.1f( v 1203'45 ] key=osd_pool_default_size",
		"mon.a@0(leader).paxos(paxos active c 1..300) is_readable = 1 - now=2026-10-03T10:00:00",
		"token renewal scheduled in 300s",
		"cephx: verify_authorizer could not get service secret for service osd secret_id=2",
		"auth: rotating secrets: 3 keys loaded",
		"op-mon: secretName rook-ceph-mon found, max_token_count 1000",
		"basic health check passed for 3 daemons",
		"pgmap v1201: 129 pgs: 129 active+clean; 2.1 GiB data, 6.4 GiB used",
		"--keyring /etc/ceph/keyring --name client.admin",
		"auth: authorization denied for client.rgw",
		"s3 auth: signature mismatch, SignedHeaders=host;x-amz-date",
		"osd.1 received signal: Hangup from killall",
	} {
		assert.Equal(t, line, RedactCredentials(line))
	}
}

// credentialAlphabet makes the fuzzed secrets: token68 (Basic, Bearer,
// base64 signatures) and ':', which URL passwords and SigV2 values hold.
const credentialAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/=._~-:"

// credentialLines renders one secret in every shape and encoding a Ceph,
// Rook or CSI component prints it in: Authorization values (listed schemes,
// AWS, AWS4, no scheme) under two header names in eight encodings, and
// signed or credentialed URLs in three kinds of log line.
var credentialLines = func() []func(secret string) string {
	values := []func(string) string{
		func(s string) string { return "Basic " + s },
		func(s string) string { return "Bearer " + s },
		func(s string) string { return "Digest " + s },
		func(s string) string { return "Negotiate " + s },
		func(s string) string { return "token " + s },
		func(s string) string { return "AWS AKIDEXAMPLE:" + s },
		func(s string) string {
			return "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261006/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=" + s
		},
		func(s string) string { return s },
	}
	headers := []func(name, value string) string{
		func(n, v string) string { return n + ": " + v },
		func(n, v string) string { return fmt.Sprint(http.Header{n: {v}, "User-Agent": {"rgw"}}) },
		func(n, v string) string { return fmt.Sprint(metadata.Pairs(n, v, "user-agent", "grpc-go/1.83")) },
		func(n, v string) string { b, _ := json.Marshal(http.Header{n: {v}, "Host": {"rgw"}}); return string(b) },
		func(n, v string) string {
			b, _ := json.Marshal(map[string]string{n: v, "Host": "rgw"})
			return string(b)
		},
		func(n, v string) string { return "{'" + n + "': ['" + v + "'], 'Host': ['rgw']}" },
		func(n, v string) string { return n + "=" + fmt.Sprintf("%q", v) + " host=rgw" },
		func(n, v string) string { return "HTTP_" + strings.ToUpper(strings.ReplaceAll(n, "-", "_")) + "=" + v },
	}
	urls := []func(string) string{
		func(s string) string { return "https://admin:" + s + "@rgw.local/bucket" },
		func(s string) string { return "redis://:" + s + "@redis:6379/0" },
		func(s string) string {
			return "/bucket/o?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIDEXAMPLE%2F20261006%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Expires=604800&X-Amz-SignedHeaders=host&X-Amz-Signature=" + s
		},
		func(s string) string {
			return "/bucket/o?AWSAccessKeyId=AKIDEXAMPLE&Expires=1791000000&Signature=" + s
		},
		func(s string) string { return "/v1/AUTH_test/c/o?temp_url_sig=" + s + "&temp_url_expires=1791000000" },
		func(s string) string { return "/b/o?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Signature=" + s },
		func(s string) string { return "/c/b?sv=2022-11-02&sr=b&sig=" + s },
	}
	lines := []func(url string) string{
		func(u string) string { return `beast: 0x7f "GET ` + u + ` HTTP/1.1" 200 1024 - "aws-sdk-go"` },
		func(u string) string {
			b, _ := json.Marshal(map[string]string{"uri": u, "op": "get_obj"})
			return string(b)
		},
		func(u string) string { return fmt.Sprintf("request url=%q status=200", u) },
	}
	var out []func(string) string
	for _, header := range headers {
		for _, name := range []string{"Authorization", "Proxy-Authorization"} {
			for _, value := range values {
				out = append(out, func(s string) string { return header(name, value(s)) })
			}
		}
	}
	for _, line := range lines {
		for _, url := range urls {
			out = append(out, func(s string) string { return line(url(s)) })
		}
	}
	return out
}()

// For every secret, every credential shape and every encoding above, inside
// any surrounding text: no 8-character fragment of the secret survives
// redaction of the whole line, nor of a line cut inside the secret (the
// 64 KiB read cut: the cut-tail patterns, then the full ones), nor of an
// on-demand answer whose head was cut anywhere before the secret's end (the
// read cut: RedactLogTail).
func FuzzCredentialShapesAcrossEncodings(f *testing.F) {
	for i := range credentialLines {
		f.Add(uint16(i), []byte("dXNlcjpodW50ZXIy-hunter2.pw"), uint8(i), "GET /api", "done", uint16(i*7))
	}
	f.Add(uint16(0), []byte("AQBkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw-tail.after.cephx"), uint8(40), "", "", uint16(45))
	f.Add(uint16(1), []byte("eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhZ2VudCJ9.c2lnbmF0dXJl"), uint8(30), "x", "y", uint16(3))
	// A head cut just after "Basic": redaction turns the CephX run of the
	// value into "[REDACTED]" and leaves ".0000000"; the head drop must not
	// stop inside the marker.
	f.Add(uint16(0), []byte("AQ000000000000000000000000000000.0000000"), uint8('('), "", "", uint16(21))
	f.Fuzz(func(t *testing.T, sel uint16, material []byte, cut uint8, before, after string, head uint16) {
		if len(material) < 8 {
			return
		}
		secret := make([]byte, min(len(material), 64))
		for i := range secret {
			secret[i] = material[i]
			if strings.IndexByte(credentialAlphabet, material[i]) < 0 {
				secret[i] = credentialAlphabet[int(material[i])%len(credentialAlphabet)]
			}
		}
		render := credentialLines[int(sel)%len(credentialLines)]
		noNewline := strings.NewReplacer("\n", " ", "\r", " ")
		before, after = noNewline.Replace(before), noNewline.Replace(after)
		line := before + " " + render(string(secret)) + " " + after
		// Text the line holds without the secret: a fragment found there
		// proves nothing.
		without := before + " " + render("") + " " + after + "[REDACTED]"
		at := strings.Index(line, string(secret))
		if at < 0 || strings.Contains(before+after, string(secret)) {
			return
		}
		leaked := func(out string, kept []byte) string {
			for i := 0; i+8 <= len(kept); i++ {
				frag := string(kept[i : i+8])
				if !strings.Contains(without, frag) && strings.Contains(out, frag) {
					return frag
				}
			}
			return ""
		}
		if out := RedactCredentials(line); leaked(out, secret) != "" {
			t.Fatalf("fragment %q of %q shipped:\n in:  %s\n out: %s", leaked(out, secret), secret, line, out)
		}
		k := 1 + int(cut)%(len(secret)-1)
		cutLine := line[:at+k]
		if out := RedactCredentials(redactCutTail(cutLine)); leaked(out, secret[:k]) != "" {
			t.Fatalf("fragment %q of %q shipped from a cut line:\n in:  %s\n out: %s", leaked(out, secret[:k]), secret[:k], cutLine, out)
		}
		c := int(head) % (at + len(secret))
		kept := secret[max(0, c-at):]
		if out, _ := RedactLogTail(line[c:], true, len(line)+1); leaked(out, kept) != "" {
			t.Fatalf("fragment %q of %q returned from a cut head:\n in:  %s\n out: %s", leaked(out, kept), kept, line[c:], out)
		}
	})
}

// For every line, a CephX key at any offset, inside a line of any length up
// to and past the 64 KiB read cut, never ships a recognizable fragment.
func FuzzRedactedLineNeverContainsCephxKey(f *testing.F) {
	f.Add([]byte("key = "), []byte(" for osd.3"), []byte("0123456789abcdefghijklmnopqrstuvwxyz0123"), uint32(0), byte('x'))
	f.Add([]byte("auth: "), []byte(""), []byte("seed-for-a-different-key-material......"), uint32(maxLineBytes-40), byte('a'))
	f.Add([]byte(""), []byte("=="), []byte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMN"), uint32(maxLineBytes-60), byte(' '))
	f.Add([]byte("_"), []byte("_"), []byte("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"), uint32(maxLineBytes-25), byte('A'))
	f.Add([]byte("k"), []byte("k"), []byte("0000000000000000000000000000000000000000"), uint32(maxLineBytes+500), byte('Q'))
	// No padding, and an on-demand head cut 10 characters into the key: the
	// answer starts with a CephX key that lost its "AQ".
	f.Add([]byte("key = "), []byte(" for osd.3"), []byte("0123456789abcdefghijklmnopqrstuvwxyz0123"), uint32(maxLineBytes+200), byte('x'))
	f.Fuzz(func(t *testing.T, prefix, suffix, material []byte, pad uint32, padChar byte) {
		blob := make([]byte, 28)
		copy(blob, material)
		blob[0], blob[1] = 1, 0 // CephX secrets start with type 1, little-endian: "AQ"
		key := base64.StdEncoding.EncodeToString(blob)
		clean := func(b []byte) string {
			return strings.Map(func(r rune) rune {
				if r == '\n' || r == '\r' {
					return ' '
				}
				return r
			}, string(b))
		}
		if padChar == '\n' || padChar == '\r' {
			padChar = ' '
		}
		before := strings.Repeat(string([]byte{padChar}), int(pad%(maxLineBytes+200))) + clean(prefix)
		after := clean(suffix)
		raw := "2026-07-08T10:00:00Z " + before + key + after + "\n"

		openLogs := func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(raw)), nil
		}
		entries, _, _, _, err := (&Service{openLogs: openLogs}).readSince(context.Background(), "ns", "pod", "c", watermark{ts: time.Unix(0, 0)}, 4<<20)
		require.NoError(t, err)
		const window = 12
		for _, e := range entries {
			for i := 0; i+window <= len(key); i++ {
				frag := key[i : i+window]
				if strings.Contains(before, frag) || strings.Contains(after, frag) {
					continue
				}
				if strings.Contains(e.Line, frag) {
					t.Fatalf("key fragment %q shipped (pad %d)", frag, pad%(maxLineBytes+200))
				}
			}
		}
		// The on-demand path redacts the same way, also when the read cut
		// the head anywhere before the key's end.
		whole := before + key + after
		cutAt := int(pad/3) % (len(before) + len(key))
		headCut, _ := RedactLogTail(whole[cutAt:], true, len(whole)+1)
		for _, answer := range []string{RedactLog(whole), headCut} {
			for i := 0; i+window <= len(key); i++ {
				frag := key[i : i+window]
				if !strings.Contains(before, frag) && !strings.Contains(after, frag) && strings.Contains(answer, frag) {
					t.Fatalf("key fragment %q returned on demand (head cut at %d)", frag, cutAt)
				}
			}
		}
	})
}

// A line cut at 64 KiB while being read loses the credential prefix at the
// cut: the pattern needs the whole value, so the partial one used to ship.
func TestRedactionSurvivesRawLineCut(t *testing.T) {
	const tsPrefix = "2026-07-08T10:00:00Z "
	read := func(raw string) []string {
		t.Helper()
		openLogs := func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(raw)), nil
		}
		entries, _, _, _, err := (&Service{openLogs: openLogs}).readSince(context.Background(), "ns", "pod", "c", watermark{ts: time.Unix(0, 0)}, 4<<20)
		require.NoError(t, err)
		var lines []string
		for _, e := range entries {
			lines = append(lines, e.Line)
		}
		return lines
	}
	for _, tc := range []struct{ tail, leak string }{
		{"key = AQBkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw==", "AQBkA2Vm1B"},
		{"auth AQBkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw==", "AQBkA2Vm1B"},
		{"password=hunter2hunter2", "hunter"},
		{"Authorization: Basic dXNlcjpodW50ZXIy", "dXNlcjpo"},
		{"Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhZ2VudCJ9", "eyJhbGciOi"},
		{`"client_secret": "abc def ghi jkl"`, "abc def"},
		{"--password s3cr3tvalue", "s3cr3t"},
		{"https://admin:pa55word@rgw", "pa55w"},
		{"map[Authorization:[Basic dXNlcjpodW50ZXIy] User-Agent:[x]]", "dXNlcjpo"},
		{"HTTP_AUTHORIZATION=Basic dXNlcjpodW50ZXIy", "dXNlcjpo"},
		{"Authorization: AWS AKIDEXAMPLE:frJIUN8DYpKDtOLCwo//yllqDzg=", "frJIUN8DYp"},
		{`"GET /b/o?X-Amz-Signature=5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7 HTTP/1.1"`, "5d6"},
		{"redis://:hunter2pw@redis", "hunter2"},
		{"https://admin:pa/ss/w0rd@rgw", "pa/ss/w"},
	} {
		// Cut inside the value: keep 10 characters of the tail past the cut.
		cutAt := strings.Index(tc.tail, tc.leak) + len(tc.leak)
		pad := maxLineBytes - len(tsPrefix) - cutAt
		raw := tsPrefix + strings.Repeat("x", pad-1) + " " + tc.tail + " trailing\n"
		lines := read(raw)
		require.Len(t, lines, 1, tc.tail)
		assert.NotContains(t, lines[0], tc.leak, tc.tail)
		assert.LessOrEqual(t, len(lines[0]), maxLineBytes)
	}
	// A long line without credentials still ships, truncated.
	lines := read(tsPrefix + strings.Repeat("x", maxLineBytes+100) + "\n")
	require.Len(t, lines, 1)
	assert.Greater(t, len(lines[0]), maxLineBytes-100)
}

// docs/specs/object-storage.md criterion 215: RGW's ops log (rgw_enable_ops_log)
// carries the request URI and echoes the Authorization header; the signatures
// leave redacted by the existing rules, the rest of the line is kept.
func TestRedactLogRedactsRGWOpsLogLines(t *testing.T) {
	sig := "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
	opsLog := `{"bucket":"b","uri":"/b/key?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIDEXAMPLE%2F20261006%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=` + sig + `","http_status":"200","user":"app"}`
	echoed := `rgw ops: GET /b/key Authorization: AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261006/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=` + sig + ` status=200`
	out := RedactLog(opsLog + "\n" + echoed)
	assert.NotContains(t, out, sig)
	assert.Contains(t, out, `"http_status":"200","user":"app"}`)
	assert.Contains(t, out, "rgw ops: GET /b/key Authorization: ")
}
