package resourcepolicy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

// ErrInvalidPatch marks a patch with more than one possible reading, or
// none. Kubernetes' JSON Patch library (gopkg.in/evanphx/json-patch.v4)
// reads exact member names, takes the last of two equal members and drops
// the first segment of a pointer without checking that it is empty, while a
// Go struct decoder folds case. No guard may judge such a patch and nothing
// may forward it (docs/specs/kubernetes-writes.md, criterion 49).
var ErrInvalidPatch = errors.New("invalid patch")

// JSONPatchOperation is one RFC 6902 operation as Kubernetes reads it.
type JSONPatchOperation struct {
	Op   string
	Path string
	// From is the source of a move or a copy; empty for the other operations.
	From string
	// Value is the canonical JSON value of an add, a replace or a test; nil
	// for the other operations.
	Value json.RawMessage
}

// jsonPatchMembers lists, per RFC 6902 operation, whether it reads from and
// value. Every operation reads op and path.
var jsonPatchMembers = map[string]struct{ from, value bool }{
	"add": {value: true}, "remove": {}, "replace": {value: true},
	"move": {from: true}, "copy": {from: true}, "test": {value: true},
}

// maxPatchDepth bounds nesting well below encoding/json's own limit, so the
// decoder never accepts a document Kubernetes' decoder refuses as too deep.
const maxPatchDepth = 1000

// DecodeJSONPatch decodes an RFC 6902 patch strictly: an array of
// operations whose members are exactly op, path, from and value, each at
// most once (a case variant or any other member is refused), an op RFC 6902
// defines, the members that op requires, and pointers that are "" (the whole
// document) or start with "/" and escape only "~0" and "~1". No member
// repeats at any depth of a value. Members an operation does not use are
// validated and then dropped, as RFC 6902 ignores them.
func DecodeJSONPatch(data string) ([]JSONPatchOperation, error) {
	d, err := newPatchDecoder(data)
	if err != nil {
		return nil, err
	}
	if err := d.expect('['); err != nil {
		return nil, err
	}
	ops := []JSONPatchOperation{}
	for d.dec.More() {
		op, err := d.operation(len(ops))
		if err != nil {
			return nil, err
		}
		ops = append(ops, op)
	}
	if err := d.expect(']'); err != nil {
		return nil, err
	}
	return ops, d.end()
}

// EncodeJSONPatch is the canonical form of decoded operations: compact, each
// operation with only the members it uses, in the order op, from, path,
// value.
func EncodeJSONPatch(ops []JSONPatchOperation) string {
	var out bytes.Buffer
	out.WriteByte('[')
	for i, op := range ops {
		if i > 0 {
			out.WriteByte(',')
		}
		out.WriteString(`{"op":`)
		writeJSONString(&out, op.Op)
		if jsonPatchMembers[op.Op].from {
			out.WriteString(`,"from":`)
			writeJSONString(&out, op.From)
		}
		out.WriteString(`,"path":`)
		writeJSONString(&out, op.Path)
		if jsonPatchMembers[op.Op].value {
			out.WriteString(`,"value":`)
			if len(op.Value) == 0 {
				out.WriteString("null")
			}
			out.Write(op.Value)
		}
		out.WriteByte('}')
	}
	out.WriteByte(']')
	return out.String()
}

// DecodePatchObject decodes a merge or strategic merge patch strictly: one
// JSON object with no repeated member at any depth. It returns the top-level
// members, each as its canonical JSON value.
func DecodePatchObject(data string) (map[string]json.RawMessage, error) {
	canonical, err := canonicalPatchObject(data)
	if err != nil {
		return nil, err
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal([]byte(canonical), &members); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPatch, err)
	}
	return members, nil
}

// CanonicalPatch is the canonical re-encoding of a patch of the given type
// ("json", "merge", or "strategic", which "" also means): what every guard
// judges and the only form the API and the agent forward. It is compact;
// object members keep their order and numbers their literal text; strings are
// re-encoded as encoding/json writes them.
func CanonicalPatch(patchType, data string) (string, error) {
	switch patchType {
	case "json":
		ops, err := DecodeJSONPatch(data)
		if err != nil {
			return "", err
		}
		return EncodeJSONPatch(ops), nil
	case "merge", "strategic", "":
		return canonicalPatchObject(data)
	}
	return "", fmt.Errorf("%w: unknown patch type %q", ErrInvalidPatch, patchType)
}

func canonicalPatchObject(data string) (string, error) {
	d, err := newPatchDecoder(data)
	if err != nil {
		return "", err
	}
	var out bytes.Buffer
	if err := d.expect('{'); err != nil {
		return "", fmt.Errorf("%w (a merge patch must be one JSON object)", err)
	}
	if err := d.object(&out, 1); err != nil {
		return "", err
	}
	return out.String(), d.end()
}

// patchDecoder walks the tokens of one JSON document.
type patchDecoder struct{ dec *json.Decoder }

func newPatchDecoder(data string) (*patchDecoder, error) {
	if !utf8.ValidString(data) {
		return nil, fmt.Errorf("%w: not UTF-8", ErrInvalidPatch)
	}
	dec := json.NewDecoder(strings.NewReader(data))
	dec.UseNumber()
	return &patchDecoder{dec: dec}, nil
}

func (d *patchDecoder) token() (json.Token, error) {
	tok, err := d.dec.Token()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPatch, err)
	}
	return tok, nil
}

func (d *patchDecoder) expect(delim json.Delim) error {
	tok, err := d.token()
	if err != nil {
		return err
	}
	if tok != delim {
		return fmt.Errorf("%w: expected %q", ErrInvalidPatch, delim)
	}
	return nil
}

// end refuses anything after the document but whitespace.
func (d *patchDecoder) end() error {
	if _, err := d.dec.Token(); err != io.EOF {
		return fmt.Errorf("%w: data after the patch", ErrInvalidPatch)
	}
	return nil
}

func (d *patchDecoder) operation(index int) (JSONPatchOperation, error) {
	invalid := func(reason string) error {
		return fmt.Errorf("%w: operation %d: %s", ErrInvalidPatch, index+1, reason)
	}
	if err := d.expect('{'); err != nil {
		return JSONPatchOperation{}, invalid("not an object")
	}
	members := map[string]json.RawMessage{}
	for d.dec.More() {
		tok, err := d.token()
		if err != nil {
			return JSONPatchOperation{}, err
		}
		name, _ := tok.(string)
		switch name {
		case "op", "path", "from", "value":
		default:
			return JSONPatchOperation{}, invalid(fmt.Sprintf("member %q is not op, path, from or value", name))
		}
		if _, repeated := members[name]; repeated {
			return JSONPatchOperation{}, invalid(fmt.Sprintf("member %q repeats", name))
		}
		var value bytes.Buffer
		if err := d.value(&value, 2); err != nil {
			return JSONPatchOperation{}, err
		}
		members[name] = value.Bytes()
	}
	if err := d.expect('}'); err != nil {
		return JSONPatchOperation{}, err
	}
	var op JSONPatchOperation
	var isString bool
	if op.Op, isString = jsonString(members["op"]); !isString {
		return op, invalid("op must be a string")
	}
	uses, known := jsonPatchMembers[op.Op]
	if !known {
		return op, invalid(fmt.Sprintf("op %q is not add, remove, replace, move, copy or test", op.Op))
	}
	var err error
	if op.Path, err = patchPointer(members, "path"); err != nil {
		return op, invalid(err.Error())
	}
	from, err := patchPointer(members, "from")
	if _, present := members["from"]; (present || uses.from) && err != nil {
		return op, invalid(err.Error())
	}
	if uses.from {
		op.From = from
	}
	if uses.value {
		if _, present := members["value"]; !present {
			return op, invalid("value is required (use null for a null value)")
		}
		op.Value = members["value"]
	}
	return op, nil
}

// patchPointer reads a JSON Pointer member: "" (the whole document) or
// "/"-rooted, escaping only "~0" and "~1".
func patchPointer(members map[string]json.RawMessage, name string) (string, error) {
	if _, present := members[name]; !present {
		return "", fmt.Errorf("%s is required", name)
	}
	pointer, isString := jsonString(members[name])
	if !isString {
		return "", fmt.Errorf("%s must be a string", name)
	}
	if pointer != "" && pointer[0] != '/' {
		return "", fmt.Errorf("%s %q must start with /", name, pointer)
	}
	for i := 0; i < len(pointer); i++ {
		if pointer[i] == '~' && (i+1 == len(pointer) || pointer[i+1] != '0' && pointer[i+1] != '1') {
			return "", fmt.Errorf("%s %q escapes only ~0 and ~1", name, pointer)
		}
	}
	return pointer, nil
}

// jsonString decodes a canonical JSON value that must be a string (null is
// not one).
func jsonString(raw json.RawMessage) (string, bool) {
	var s string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &s) != nil {
		return "", false
	}
	return s, true
}

// value writes the canonical form of the next JSON value.
func (d *patchDecoder) value(out *bytes.Buffer, depth int) error {
	tok, err := d.token()
	if err != nil {
		return err
	}
	switch t := tok.(type) {
	case json.Delim:
		if depth > maxPatchDepth {
			return fmt.Errorf("%w: nested too deeply", ErrInvalidPatch)
		}
		if t == '{' {
			return d.object(out, depth+1)
		}
		if t == '[' {
			return d.array(out, depth+1)
		}
		return fmt.Errorf("%w: unexpected %q", ErrInvalidPatch, t)
	case string:
		writeJSONString(out, t)
	case json.Number:
		out.WriteString(t.String())
	case bool:
		if t {
			out.WriteString("true")
		} else {
			out.WriteString("false")
		}
	case nil:
		out.WriteString("null")
	}
	return nil
}

// object writes an object whose opening brace was read, refusing a member
// that repeats.
func (d *patchDecoder) object(out *bytes.Buffer, depth int) error {
	seen := map[string]bool{}
	out.WriteByte('{')
	for d.dec.More() {
		tok, err := d.token()
		if err != nil {
			return err
		}
		name, _ := tok.(string)
		if name == "" {
			return fmt.Errorf("%w: a member has an empty name", ErrInvalidPatch)
		}
		if seen[name] {
			return fmt.Errorf("%w: member %q repeats", ErrInvalidPatch, name)
		}
		if len(seen) > 0 {
			out.WriteByte(',')
		}
		seen[name] = true
		writeJSONString(out, name)
		out.WriteByte(':')
		if err := d.value(out, depth); err != nil {
			return err
		}
	}
	out.WriteByte('}')
	return d.expect('}')
}

func (d *patchDecoder) array(out *bytes.Buffer, depth int) error {
	out.WriteByte('[')
	for first := true; d.dec.More(); first = false {
		if !first {
			out.WriteByte(',')
		}
		if err := d.value(out, depth); err != nil {
			return err
		}
	}
	out.WriteByte(']')
	return d.expect(']')
}

// writeJSONString writes s as encoding/json does, which is how Kubernetes
// encodes the objects a JSON Patch test compares byte for byte.
func writeJSONString(out *bytes.Buffer, s string) {
	encoded, _ := json.Marshal(s)
	out.Write(encoded)
}
