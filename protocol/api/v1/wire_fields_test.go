package v1

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

var updateWireFields = flag.Bool("update-wire-fields", false, "add the fields agent.proto declares to testdata/wire_fields.txt")

// wireField is one line of the ledger: a field, or a oneof payload, of a
// message of agent.proto, with the shape a peer decodes it by.
type wireField struct {
	message protoreflect.FullName
	number  protoreflect.FieldNumber
	name    protoreflect.Name
	shape   wireShape
}

// wireShape is what a peer of another release relies on besides the number:
// the type (the kind, or the full name of a message or enum), the cardinality
// and the oneof ("-" when none).
type wireShape struct {
	kind        string
	cardinality string
	oneof       string
}

func shapeOf(field protoreflect.FieldDescriptor) wireShape {
	shape := wireShape{kind: field.Kind().String(), cardinality: field.Cardinality().String(), oneof: "-"}
	if field.HasOptionalKeyword() {
		shape.cardinality = "explicit_optional"
	}
	switch {
	case field.Message() != nil:
		shape.kind = string(field.Message().FullName())
	case field.Enum() != nil:
		shape.kind = string(field.Enum().FullName())
	}
	if oneof := field.ContainingOneof(); oneof != nil && !oneof.IsSynthetic() {
		shape.oneof = string(oneof.Name())
	}
	return shape
}

// key identifies the field regardless of its shape.
func (f wireField) key() wireField {
	return wireField{message: f.message, number: f.number, name: f.name}
}

func (f wireField) String() string {
	return fmt.Sprintf("%s %d %s %s %s %s", f.message, f.number, f.name, f.shape.kind, f.shape.cardinality, f.shape.oneof)
}

// Spec: docs/specs/agent-commands.md criterion 29 (Wire fields). The ledger,
// testdata/wire_fields.txt, lists every field agent.proto has declared since
// it was recorded, payloads included, one "<message> <number> <name> <type>
// <cardinality> <oneof>" line each. It only grows: -update-wire-fields adds the fields the proto declares
// and never drops a line. A field the proto no longer declares keeps its line,
// which then holds only while its message reserves both its number and its
// name, so a later field reuses neither and misreads what a peer of another
// release still sends. A message that left the proto entirely is skipped: the
// field that carried it is a line of its own message. A declared field keeps
// the type, cardinality and oneof of its line: changing any of them breaks a
// peer of another release as surely as reusing the number, so it fails unless
// the line is edited by hand, the explicit exception for a change known to be
// wire compatible.
//
// After adding a field: go test ./pkg/api/v1/ -run '^TestRetiredWireFieldsStayReserved$' -update-wire-fields
func TestRetiredWireFieldsStayReserved(t *testing.T) {
	messages := map[protoreflect.FullName]protoreflect.MessageDescriptor{}
	var declared []wireField
	var walk func(protoreflect.MessageDescriptors)
	walk = func(all protoreflect.MessageDescriptors) {
		for i := range all.Len() {
			message := all.Get(i)
			if message.IsMapEntry() {
				continue // a map field is a line of its own message
			}
			messages[message.FullName()] = message
			for j := range message.Fields().Len() {
				field := message.Fields().Get(j)
				declared = append(declared, wireField{message.FullName(), field.Number(), field.Name(), shapeOf(field)})
			}
			walk(message.Messages())
		}
	}
	walk(File_api_pkg_api_v1_agent_proto.Messages())
	require.NotEmpty(t, declared)

	path := filepath.Join("testdata", "wire_fields.txt")
	ledger := readWireLedger(t, path)
	if *updateWireFields {
		ledger = writeWireLedger(t, path, ledger, declared)
	}
	recorded := map[wireField]wireShape{}
	for _, field := range ledger {
		recorded[field.key()] = field.shape
	}
	for _, field := range declared {
		shape, ok := recorded[field.key()]
		require.True(t, ok, "%s is not in %s: add it with -update-wire-fields", field, path)
		require.Equal(t, shape, field.shape,
			"%s %s changed its type, cardinality or oneof: a peer of another release still decodes the old shape", field.message, field.name)
	}

	for _, field := range ledger {
		message, ok := messages[field.message]
		if !ok {
			continue
		}
		if live := message.Fields().ByNumber(field.number); live != nil && live.Name() == field.name {
			continue
		}
		require.True(t, message.ReservedRanges().Has(field.number),
			"%s left %s without reserving its number %d", field.name, field.message, field.number)
		require.True(t, message.ReservedNames().Has(field.name),
			"%s left %s without reserving its name %q", field.name, field.message, field.name)
	}
}

func readWireLedger(t *testing.T, path string) []wireField {
	t.Helper()
	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()
	var ledger []wireField
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		parts := strings.Fields(scanner.Text())
		require.Len(t, parts, 6, "%s: %q is not \"<message> <number> <name> <type> <cardinality> <oneof>\"", path, scanner.Text())
		number, err := strconv.Atoi(parts[1])
		require.NoError(t, err, "%s: %q", path, scanner.Text())
		ledger = append(ledger, wireField{protoreflect.FullName(parts[0]), protoreflect.FieldNumber(number), protoreflect.Name(parts[2]),
			wireShape{kind: parts[3], cardinality: parts[4], oneof: parts[5]}})
	}
	require.NoError(t, scanner.Err())
	return ledger
}

// writeWireLedger writes the ledger with the declared fields added, sorted by
// message and number, and returns it. A line already present keeps its shape.
func writeWireLedger(t *testing.T, path string, ledger, declared []wireField) []wireField {
	t.Helper()
	for _, field := range declared {
		if !slices.ContainsFunc(ledger, func(line wireField) bool { return line.key() == field.key() }) {
			ledger = append(ledger, field)
		}
	}
	slices.SortFunc(ledger, func(a, b wireField) int {
		if c := strings.Compare(string(a.message), string(b.message)); c != 0 {
			return c
		}
		if a.number != b.number {
			return int(a.number) - int(b.number)
		}
		return strings.Compare(string(a.name), string(b.name))
	})
	var out strings.Builder
	for _, field := range ledger {
		out.WriteString(field.String() + "\n")
	}
	require.NoError(t, os.WriteFile(path, []byte(out.String()), 0o644))
	return ledger
}

// A peer decodes a field by its type, cardinality and oneof as well as its
// number, so the ledger records all three: a field that kept its number and
// name but changed any of them must read differently.
func TestWireShapeNamesTypeCardinalityAndOneof(t *testing.T) {
	command := (&Command{}).ProtoReflect().Descriptor()
	require.Equal(t, wireShape{"string", "optional", "-"}, shapeOf(command.Fields().ByName("id")))
	require.Equal(t, wireShape{"v1.PingRequest", "optional", "payload"}, shapeOf(command.Fields().ByName("ping_request")))
	capabilities := (&CapabilitiesResponse{}).ProtoReflect().Descriptor()
	require.Equal(t, wireShape{"string", "repeated", "-"}, shapeOf(capabilities.Fields().ByName("capabilities")))
}

func TestWireShapeRecordsScalarPresence(t *testing.T) {
	const name = "observation_age_millis"
	actual := (&ChangeMetadata{}).ProtoReflect().Descriptor().Fields().ByName(name)
	// Build an otherwise identical scalar in an independent proto3 message.
	field := protodesc.ToFieldDescriptorProto(actual)
	field.Proto3Optional, field.OneofIndex = nil, nil
	control, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: proto.String("control.proto"), Syntax: proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Control"), Field: []*descriptorpb.FieldDescriptorProto{field}}},
	}, nil)
	require.NoError(t, err)
	implicit := control.Messages().Get(0).Fields().ByName(name)
	require.True(t, actual.HasPresence())
	require.False(t, implicit.HasPresence())
	require.NotEqual(t, shapeOf(actual), shapeOf(implicit))
}
