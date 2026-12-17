// Package reporting provides the converters component for the reporting service.
//
// The converters are organized into multiple files by responsibility:
//   - converters.go: Main struct and constructor (this file)
//   - converters_types.go: CephResourceChange, the collector's change
//   - converters_proto.go: Protobuf conversion functions (ConvertToProtoChangeSet, ConvertToProtoResourceChange)
//   - converters_rados.go: RADOS ChangeSet builder (BuildChangeSetFromRadosChange)
//   - converters_ceph_resources.go: the per-pool builder (buildRadosPoolChanges)
package reporting

import (
	"crypto/sha256"
	"encoding/hex"
	"log/slog"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"

	"google.golang.org/protobuf/types/known/structpb"
)

// Converters is responsible for converting between internal and protobuf types
type Converters struct {
	logger *slog.Logger
	// rawJSONOnly reports whether the API negotiated raw_json-only resources
	// (resourcewire.RawJSONOnlyCapability). Nil means never.
	rawJSONOnly func() bool
}

// withStruct reports whether resources carry the legacy Struct: unless the
// API negotiated raw_json only.
func (c *Converters) withStruct() bool {
	return c.rawJSONOnly == nil || !c.rawJSONOnly()
}

// encode is the wire form of one resource document: always the exact JSON,
// and the legacy Struct unless the API negotiated raw_json only.
func (c *Converters) encode(raw []byte) (*structpb.Struct, []byte, error) {
	if !c.withStruct() {
		exact, err := resourcewire.EncodeExact(raw)
		return nil, exact, err
	}
	return resourcewire.Encode(raw)
}

// encodeExact is encode for a document that is already exact JSON
// (core.ResourceChange.Encoded, a fixed point of resourcewire.EncodeExact):
// raw_json-only sends those very bytes, and otherwise the Struct is built
// from them.
func (c *Converters) encodeExact(exact []byte) (*structpb.Struct, []byte, error) {
	if !c.withStruct() {
		return nil, exact, nil
	}
	return resourcewire.Encode(exact)
}

// change is the wire change of one document of a RADOS set (always UPDATED):
// doc encoded (encode), under its identity and version. An empty doc is the
// empty object.
func (c *Converters) change(kind, namespace, name, version string, doc []byte) (*v1.ResourceChange, error) {
	data, exact, err := c.encode(doc)
	if err != nil {
		return nil, err
	}
	return wireChange(kind, namespace, name, agentwire.ChangeUpdated, version, data, exact), nil
}

// wireChange is the one place a wire ResourceChange is assembled, from both
// forms of its document at once: once the API negotiated raw_json only, a
// change built without its raw_json would carry no document at all. A change
// without a document (a deletion) has neither.
func wireChange(kind, namespace, name, changeType, version string, data *structpb.Struct, exact []byte) *v1.ResourceChange {
	return &v1.ResourceChange{
		Identifier:      &v1.ResourceIdentifier{Kind: kind, Namespace: namespace, Name: name},
		Data:            data,
		RawJson:         exact,
		ChangeType:      changeType,
		ResourceVersion: version,
	}
}

// NewConverters creates a new Converters instance
func NewConverters(logger *slog.Logger) *Converters {
	return &Converters{
		logger: logger,
	}
}

// digestJSON is the ResourceVersion of a RADOS-derived resource: the hex
// SHA-256 of its JSON document. Every caller hashes json.Marshal output,
// which is never empty.
func digestJSON(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
