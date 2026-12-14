package agentwire

// OAuthErrorCode returns code when it has the shape of an RFC 6749 error code
// (lowercase ASCII letters and underscores, at most 64 bytes, such as
// invalid_client), else "". The API's token proxy passes agents only such
// codes, never a provider's description; an agent reads any other "error"
// text, such as the prose an older proxy sent, as no code.
func OAuthErrorCode(code string) string {
	if code == "" || len(code) > 64 {
		return ""
	}
	for i := 0; i < len(code); i++ {
		if c := code[i]; (c < 'a' || c > 'z') && c != '_' {
			return ""
		}
	}
	return code
}
