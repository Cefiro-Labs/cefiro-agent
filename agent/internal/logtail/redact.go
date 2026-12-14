package logtail

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

// Credentials a Ceph component may print (keyrings, debug dumps, HTTP
// traces, environment dumps) never leave the cluster in shipped or returned
// log lines. The patterns favour recall on credential shapes and keep the
// surrounding text, so a line stays useful after redaction. Contract:
// docs/specs/agent-log-access.md.
//
// Go's regexp has no lookbehind, and `\b` treats `_` as a word character, so
// `\bsecret` missed `client_secret` and `ROOK_CEPH_SECRET`. Names are matched
// with an explicit left boundary group and any `[A-Za-z0-9_.-]` prefix.
const (
	nameBoundary = `(^|[^A-Za-z0-9_.\-])`
	// credentialName is a name whose value is a credential: any prefix, a
	// credential word at the end, optionally a _key/_value/_data suffix.
	credentialName = `[A-Za-z0-9_.\-]*(?:password|passwd|passphrase|secret|token|api[_.\-]?key|access[_.\-]?key|private[_.\-]?key|auth[_.\-]?key)(?:[_.\-]?(?:key|value|data))?`
	// keyName is a keyring-style name ("key", "osd_key"); only base64 values.
	keyName   = `[A-Za-z0-9_.\-]*key`
	separator = `(["']?\s*[=:]\s*)`
	// authHeader is an Authorization header name, whatever its prefix
	// (Proxy-Authorization, HTTP_AUTHORIZATION in a CGI environment), its
	// separator and what opens the value: nothing, a quote, or the "[" of a
	// Go %v dump of http.Header or gRPC metadata (map[Authorization:[Basic
	// x]]) or of a JSON or Python list. The bare form is tried first, so an
	// already redacted value ("Authorization: [REDACTED]") stays as it is.
	authHeader = nameBoundary + `([A-Za-z0-9_.\-]*authorization["']?\s*[:=](?:\s*|\s*\[?\s*["']?))`
	// authScheme is a scheme whose credential is one token: the scheme is
	// kept, the token redacted. Any other value (AWS, AWS4-HMAC-SHA256, no
	// scheme) is redacted whole.
	authScheme = `((?:basic|bearer|digest|negotiate|token)\s+)`
	// redactedMark is text already redacted (by the CephX pattern, which runs
	// first, or a cut tail): it counts as part of the value around it.
	redactedMark = `\[REDACTED\]`
	authToken    = `(?:` + redactedMark + `|[^\s"',;\]])+`
	authRest     = `(?:` + redactedMark + `|[^\s"'\[\]])(?:(?:` + redactedMark + `|[^"'\]\r\n])*(?:` + redactedMark + `|[^\s"'\]]))?`
	// urlUserinfo is "scheme://user:", the user possibly empty.
	urlUserinfo  = `\b([a-z][a-z0-9+.\-]*://[^\s/:@"']*:)`
	flagBoundary = `(^|\s)(-{1,2}` + credentialName + `)(\s+)`
	// sigName is a request signature in a query string or an AWS4 value:
	// X-Amz-Signature (SigV4), Signature (SigV2), X-Goog-Signature, Swift's
	// temp_url_sig, sig.
	sigName = `[A-Za-z0-9_.\-]*sig(?:nature)?`
)

// pattern is one credential shape. It runs only when the line holds one of
// its hints (searched lowercase, or as-is when exact): Go's regexp is an NFA,
// and running every pattern on every line cost tens of nanoseconds per byte,
// too much for the log volume of a large cluster.
type pattern struct {
	re    *regexp.Regexp
	with  string
	hints []string
	exact bool
}

var (
	nameHints   = []string{"pass", "secret", "token", "key"}
	keyHints    = []string{"key"}
	authHints   = []string{"authorization"}
	bearerHints = []string{"bearer"}
	urlHints    = []string{"://"}
	sigHints    = []string{"signature", "sig="}
	cephxHints  = []string{"AQ"}
	jwtHints    = []string{"eyJ"}
)

var credentialPatterns = []pattern{
	// CephX secrets anywhere, first, so no other pattern can take part of
	// one: base64 of a 28-byte blob, always starting "AQ", whatever precedes.
	{regexp.MustCompile(`AQ[A-Za-z0-9+/]{30,}={0,2}`), "[REDACTED]", cephxHints, true},
	// Authorization headers of any scheme (Basic, Bearer, Digest, AWS…), in
	// any of the encodings authHeader opens.
	{regexp.MustCompile(`(?i)` + authHeader + `(?:` + authScheme + authToken + `|` + authRest + `)`), "${1}${2}${3}[REDACTED]", authHints, false},
	// Bearer tokens in HTTP traces.
	{regexp.MustCompile(`(?i)\b(bearer)\s+[A-Za-z0-9\-._~+/]{8,}=*`), "${1} [REDACTED]", bearerHints, false},
	// JWTs anywhere.
	{regexp.MustCompile(`eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*`), "[REDACTED]", jwtHints, true},
	// Passwords in URLs ("scheme://user:pass@host", "redis://:pass@host"); a
	// password may hold "/" and ":".
	{regexp.MustCompile(`(?i)` + urlUserinfo + `[^\s@"']+@`), "${1}[REDACTED]@", urlHints, false},
	// Request signatures: S3 presigned URLs (RGW's access log prints the
	// whole query), Swift temp URLs, and Signature= in an AWS4 value.
	{regexp.MustCompile(`(?i)` + nameBoundary + `(` + sigName + `=)[^\s"',;&]{4,}`), "${1}${2}[REDACTED]", sigHints, false},
	// Quoted credential values, spaces included (JSON "x_secret": "…").
	{regexp.MustCompile(`(?i)` + nameBoundary + `(` + credentialName + `)` + separator + `"(?:[^"\\]|\\.)*"`), `${1}${2}${3}"[REDACTED]"`, nameHints, false},
	{regexp.MustCompile(`(?i)` + nameBoundary + `(` + credentialName + `)` + separator + `'[^']*'`), `${1}${2}${3}'[REDACTED]'`, nameHints, false},
	// Unquoted credential assignments ("db_password=x", "token: x").
	{regexp.MustCompile(`(?i)` + nameBoundary + `(` + credentialName + `)` + separator + `[^\s"',;&]{4,}`), "${1}${2}${3}[REDACTED]", nameHints, false},
	// Command-line flags ("--password xyz").
	{regexp.MustCompile(`(?i)` + flagBoundary + `(?:"(?:[^"\\]|\\.)*"|'[^']*'|[^\s"',;&]+)`), "${1}${2}${3}[REDACTED]", nameHints, false},
	// Keyring entries ("key = <base64>", `"osd_key": "<base64>"`).
	{regexp.MustCompile(`(?i)` + nameBoundary + `(` + keyName + `)(["']?\s*[=:]\s*["']?)[A-Za-z0-9+/]{16,}={0,2}`), "${1}${2}${3}[REDACTED]", keyHints, false},
}

// cutTailPatterns redact a credential cut short at the end of a truncated
// line: the full patterns need the whole value, so a prefix of one would
// otherwise ship. Each is anchored at the end of the line.
var cutTailPatterns = []pattern{
	{regexp.MustCompile(`AQ[A-Za-z0-9+/]*=*$`), "[REDACTED]", cephxHints, true},
	{regexp.MustCompile(`eyJ[A-Za-z0-9_.\-]*$`), "[REDACTED]", jwtHints, true},
	{regexp.MustCompile(`(?i)` + authHeader + authScheme + `?\S*$`), "${1}${2}${3}[REDACTED]", authHints, false},
	{regexp.MustCompile(`(?i)\b(bearer|basic)\s+\S*$`), "${1} [REDACTED]", []string{"bearer", "basic"}, false},
	{regexp.MustCompile(`(?i)` + urlUserinfo + `[^\s@"']*$`), "${1}[REDACTED]", urlHints, false},
	{regexp.MustCompile(`(?i)` + nameBoundary + `(` + sigName + `=)[^\s"',;&]*$`), "${1}${2}[REDACTED]", sigHints, false},
	{regexp.MustCompile(`(?i)` + nameBoundary + `(` + credentialName + `)` + separator + `[^\s"']*$`), "${1}${2}${3}[REDACTED]", nameHints, false},
	{regexp.MustCompile(`(?i)` + nameBoundary + `(` + credentialName + `)` + separator + `(["'])[^"']*$`), "${1}${2}${3}${4}[REDACTED]", nameHints, false},
	{regexp.MustCompile(`(?i)` + flagBoundary + `\S*$`), "${1}${2}${3}[REDACTED]", nameHints, false},
	{regexp.MustCompile(`(?i)` + nameBoundary + `(` + keyName + `)(["']?\s*[=:]\s*["']?)[A-Za-z0-9+/]*=*$`), "${1}${2}${3}[REDACTED]", keyHints, false},
}

// Parts of the cut-head patterns: a quoted value, the partial token a cut
// leaves (no separator), and a value token. Text already redacted counts as
// part of the token around it.
const (
	quotedValue = `(?:"(?:[^"\\]|\\.)*"|'[^']*')`
	headPart    = `(?:` + redactedMark + `|[^\s"',;&:=\[\]])*`
	headToken   = `(?:` + redactedMark + `|[^\s"',;&\]])*`
)

// cutHeadPatterns match what a cut at the head of a log line may leave of a
// credential construct whose start was cut off. Its name is lost, so the
// patterns cannot tell a credential from other text and recall wins:
// trimCutHead drops the longest match. Each matches leftmost-longest, so a
// shorter alternative never ends the match early (the optional list bracket
// taking the "[" of "[REDACTED]" and stopping at its "]").
var cutHeadPatterns = longestMatch([]*regexp.Regexp{
	// The partial token, then a separator and its value (quoted, or a token
	// after an optional scheme word, in an optional list bracket), or else
	// whitespace and the next one or two tokens (the value of a flag; a
	// scheme and its credential).
	regexp.MustCompile(`^\s*\[?` + headPart + `(?:["']?\s*[=:]\s*\[?\s*(?:` + quotedValue + `|["']?(?:[A-Za-z0-9\-]+\s+)?` + headToken + `)|\s+(?:[A-Za-z0-9\-]+\s+)?` + headToken + `)?`),
	// A quoted value the cut left whole, possibly in a list.
	regexp.MustCompile(`^\s*\[?\s*` + quotedValue),
	// The rest of a quoted value the cut started inside, escaped quotes
	// included, up to its closing quote before whitespace, a delimiter or the
	// end.
	regexp.MustCompile(`^(?:[^"\\\n]|\\.)*"(?:\s|[,;)}\]]|$)`),
	regexp.MustCompile(`^(?:[^'\\\n]|\\.)*'(?:\s|[,;)}\]]|$)`),
})

// longestMatch switches patterns to leftmost-longest matching.
func longestMatch(patterns []*regexp.Regexp) []*regexp.Regexp {
	for _, re := range patterns {
		re.Longest()
	}
	return patterns
}

// trimCutHead drops the partial first line of a redacted log whose oldest
// bytes were cut, so it never starts inside a credential the patterns could
// not recognize without its start. A log that is one cut line (no line
// boundary before its last byte) loses the longest cut-head match instead.
// Redaction runs first: a complete credential the drop runs into is already
// redacted, so dropping its name exposes nothing.
func trimCutHead(text string) string {
	if i := strings.IndexByte(text, '\n'); i >= 0 && i < len(text)-1 {
		return text[i+1:]
	}
	drop := 0
	for _, re := range cutHeadPatterns {
		drop = max(drop, len(re.FindString(text)))
	}
	return text[drop:]
}

// RedactLogTail redacts the newest part of a pod log read on demand and
// bounds it to limit bytes. When the read cut the log's oldest bytes
// (truncated), the partial head goes after redaction (trimCutHead). The bound
// applies to the redacted text, so neither redaction nor replaced invalid
// bytes can take the answer past it; a cut there starts at the first line
// boundary of the newest limit bytes, or is trimmed the same way. It reports
// whether anything was cut.
func RedactLogTail(text string, truncated bool, limit int) (string, bool) {
	text = RedactLog(text)
	if truncated {
		text = trimCutHead(text)
	}
	if len(text) <= limit {
		return text, truncated
	}
	start := len(text) - limit
	if text[start-1] == '\n' {
		return text[start:], true
	}
	for start < len(text) && !utf8.RuneStart(text[start]) {
		start++
	}
	return trimCutHead(text[start:]), true
}

// apply runs the patterns whose hints the line holds. Replacements only
// remove text and add "[REDACTED]", which holds no hint, so the hints of the
// original line cover those of every intermediate one.
func apply(patterns []pattern, line string) string {
	lower := strings.ToLower(line)
	for _, p := range patterns {
		haystack := lower
		if p.exact {
			haystack = line
		}
		for _, hint := range p.hints {
			if strings.Contains(haystack, hint) {
				line = p.re.ReplaceAllString(line, p.with)
				break
			}
		}
	}
	return line
}

// RedactCredentials replaces every credential value in one log line.
func RedactCredentials(line string) string {
	return apply(credentialPatterns, line)
}

// RedactLog redacts a multi-line log, line by line.
func RedactLog(text string) string {
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		lines[i] = RedactCredentials(line)
	}
	return strings.Join(lines, "\n")
}

// redactCutTail drops any credential prefix left at the end of a line that
// was cut short.
func redactCutTail(line string) string {
	return apply(cutTailPatterns, line)
}
