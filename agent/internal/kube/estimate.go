package kube

import "unicode/utf8"

// EstimateJSONBytes approximates the JSON-serialized size of a decoded
// unstructured value without serializing it. List and watch results only hold
// the JSON scalar types plus map[string]interface{} and []interface{}; anything
// else gets a pessimistic default.
//
// It never under-counts the encoding json.Marshal produces: a string is
// charged for the escapes the encoder writes (two bytes for a quote or a
// backslash, six for a control character, an HTML-sensitive character or a
// byte that is not valid UTF-8), an integer for its digits and a float for
// the longest form the encoder prints. For ordinary objects it stays within a
// few percent. The paged-list byte budget and the full-scan batch cap both
// rest on that bound: a json.Marshal of every object, only to throw the bytes
// away, was pure redundant CPU.
func EstimateJSONBytes(v interface{}) int {
	switch t := v.(type) {
	case nil:
		return 4 // null
	case bool:
		return 5
	case string:
		return escapedJSONLen(t) + 2 // quotes
	case float64:
		return maxFloatJSONBytes
	case int64:
		return intJSONBytes(t)
	case int:
		return intJSONBytes(int64(t))
	case []interface{}:
		n := 2
		for _, e := range t {
			n += EstimateJSONBytes(e) + 1
		}
		return n
	case map[string]interface{}:
		n := 2
		for k, e := range t {
			n += escapedJSONLen(k) + 4 + EstimateJSONBytes(e) // "k":  + ,
		}
		return n
	default:
		return 64 * 1024 // pessimistic fallback for unexpected types
	}
}

// maxFloatJSONBytes is the longest text encoding/json prints for a float64,
// such as -1.2345678901234567e-308.
const maxFloatJSONBytes = 24

// intJSONBytes is the number of bytes of n in decimal, sign included.
func intJSONBytes(n int64) int {
	size := 1
	magnitude := uint64(n)
	if n < 0 {
		size++
		magnitude = -magnitude // two's complement: exact for the minimum too
	}
	for magnitude >= 10 {
		magnitude /= 10
		size++
	}
	return size
}

// escapedJSONLen is an upper bound of the bytes s takes inside the quotes of a
// JSON string, as encoding/json writes it.
func escapedJSONLen(s string) int {
	n := 0
	for _, r := range s {
		switch {
		case r == '"' || r == '\\':
			n += 2
		case r < 0x20 || r == '<' || r == '>' || r == '&' || r == 0x2028 || r == 0x2029:
			n += 6
		case r == utf8.RuneError:
			n += 6 // an invalid byte becomes \ufffd; a real U+FFFD (3 bytes) fits
		default:
			n += utf8.RuneLen(r)
		}
	}
	return n
}

// MinJSONBytes is a lower bound of the JSON encoding of a decoded unstructured
// value, without serializing it: every number at its shortest (one digit),
// every string unescaped, the structure exact. A value whose bound passes a
// size cap is certain to pass it once marshalled; EstimateJSONBytes, which can
// over-count, cannot tell that.
func MinJSONBytes(v interface{}) int {
	switch t := v.(type) {
	case nil:
		return 4 // null
	case bool:
		return 4 // true; false is longer
	case string:
		return len(t) + 2 // quotes; escaping only adds
	case []interface{}:
		n := 2 + max(len(t)-1, 0) // brackets and commas
		for _, e := range t {
			n += MinJSONBytes(e)
		}
		return n
	case map[string]interface{}:
		n := 2 + max(len(t)-1, 0) // braces and commas
		for k, e := range t {
			n += len(k) + 3 + MinJSONBytes(e) // "k":
		}
		return n
	default:
		return 1 // a number, or any other value: valid JSON is never empty
	}
}
