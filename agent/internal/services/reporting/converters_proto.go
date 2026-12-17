// Package reporting provides protobuf conversion functions.
package reporting

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"
)

// ErrEmptyAfterConversion reports a non-empty batch whose resources were ALL
// skipped as unconvertible. Such a batch must never be enqueued: the trailer
// declared TotalBatches counting the batches discovery emitted, but the API
// counts a batch toward that total only when it carries at least one resource
// (len(Added)+len(Updated)+len(Deleted) > 0). One all-skipped batch therefore
// leaves the count short and the API refuses cleanup (scanCycle.complete), so phantom
// resources survive that cycle; the API resets the counters on every completion
// signal (api/internal/grpcserver/report_changes.go), so the damage is bounded
// to one extra cycle rather than permanent. The caller drops the batch and
// poisons the cycle instead, so the trailer is discarded too and the next scan
// starts clean. Failing closed like this is the point: skipping a cleanup costs
// a stale row for one cycle, running one on a short count deletes live rows.
var ErrEmptyAfterConversion = errors.New("every resource in the changeset was unconvertible")

// ErrPartialConversion reports a full-scan batch that lost SOME (not all) of its
// resources to conversion. The batch is still worth shipping — the survivors are
// upserts — but the cycle must be broken: the API counts this batch toward
// TotalBatches, the counts then match, the API authorizes cleanup, and
// CleanupStaleResourcesForAgent deletes every row with last_reported_at <
// sessionStart — including the skipped resource, which is alive in the cluster.
// Only "full" batches carry that trailer, so only they get this error.
var ErrPartialConversion = errors.New("some resources in the changeset were unconvertible")

// protoMetadata is the wire metadata of a discovery set: the one place the
// scan's identity is mapped, for the converter and for the listener's poison
// of a scan whose set could not be converted (both must name the same key).
// A set without a scan time carries no ScanTime, never the zero instant: nil is
// what the agent's poison and the API's scan accounting read as unattributed,
// while year 1 would be one attributable scan whose trailer could authorize the
// stale sweep (scan-cycle criteria 7, 8, 15). MessageId dedup is not produced by
// discovery; it stays zero. TotalBatches (set only on the full-scan trailer)
// tells the API how many ChangeSets the cycle comprises so it can gate
// stale-cleanup on receiving them all, and the trailer is bound to its data
// batches by SequenceNum == TotalBatches.
func protoMetadata(md core.ChangeMetadata) *v1.ChangeMetadata {
	out := &v1.ChangeMetadata{
		ScanType:     md.ScanType,
		TotalChanges: int32(md.TotalChanges),
		IsFinalBatch: md.IsFinalBatch,
		TotalBatches: int32(md.TotalBatches),
	}
	if ka := md.KindAvailability; ka != nil {
		avail := &v1.KindAvailability{CollectionMembershipV1: ka.CollectionMembership, ConfirmedAbsent: make([]*v1.GroupKind, 0, len(ka.ConfirmedAbsent))}
		for _, gk := range ka.ConfirmedAbsent {
			avail.ConfirmedAbsent = append(avail.ConfirmedAbsent, &v1.GroupKind{Group: gk.Group, Kind: gk.Kind})
		}
		out.KindAvailability = avail
	}
	if !md.ScanTime.IsZero() {
		out.ScanTime = timestamppb.New(md.ScanTime)
	}
	if md.IsFinalBatch && md.TotalBatches > 0 {
		out.SequenceNum = int32(md.TotalBatches)
	}
	return out
}

// ConvertToProtoChangeSet converts an internal ChangeSet to protobuf format
func (c *Converters) ConvertToProtoChangeSet(changeSet *core.ChangeSet) (*v1.ChangeSet, error) {
	protoChangeSet := &v1.ChangeSet{
		Added:    make([]*v1.ResourceChange, 0, len(changeSet.Added)),
		Updated:  make([]*v1.ResourceChange, 0, len(changeSet.Updated)),
		Deleted:  make([]*v1.ResourceChange, 0, len(changeSet.Deleted)),
		Metadata: protoMetadata(changeSet.Metadata),
	}

	// One unconvertible resource (unexpected Data type, non-UTF-8 string in an
	// annotation, ...) must not abort the whole batch: that would permanently
	// freeze the inventory slice containing it, since every full scan re-sends
	// the same resource. Log and skip the offender, convert the rest.
	skipped := 0
	convert := func(resources []core.ResourceChange, dst *[]*v1.ResourceChange, listName string) {
		for _, resource := range resources {
			protoResource, err := c.ConvertToProtoResourceChange(resource)
			if err != nil {
				skipped++
				c.logger.Warn("Skipping unconvertible resource in changeset",
					"list", listName,
					"kind", resource.Identifier.Kind,
					"name", resource.Identifier.Name,
					"namespace", resource.Identifier.Namespace,
					"error", err)
				continue
			}
			*dst = append(*dst, protoResource)
		}
	}
	convert(changeSet.Added, &protoChangeSet.Added, "added")
	convert(changeSet.Updated, &protoChangeSet.Updated, "updated")
	convert(changeSet.Deleted, &protoChangeSet.Deleted, "deleted")

	// ...but a batch left with NOTHING after that skipping must not be shipped:
	// the API would not count it, so this cycle's trailer would not clean (the
	// next trailer starts a new cycle, scan-cycle criterion 11). See
	// ErrEmptyAfterConversion.
	if len(protoChangeSet.Added)+len(protoChangeSet.Updated)+len(protoChangeSet.Deleted) == 0 &&
		len(changeSet.Added)+len(changeSet.Updated)+len(changeSet.Deleted) > 0 {
		return protoChangeSet, ErrEmptyAfterConversion
	}

	// A full-scan batch that lost resources still ships, but its cycle must not
	// be allowed to run stale-cleanup — the skipped resources are alive and the
	// sweep would delete them. See ErrPartialConversion.
	if skipped > 0 && changeSet.Metadata.ScanType == agentwire.ScanFull {
		return protoChangeSet, ErrPartialConversion
	}

	return protoChangeSet, nil
}

// ConvertToProtoResourceChange converts an internal ResourceChange to its wire form.
func (c *Converters) ConvertToProtoResourceChange(change core.ResourceChange) (*v1.ResourceChange, error) {
	// Convert data to structpb.Struct
	var dataStruct *structpb.Struct
	var exact []byte
	switch {
	case change.RawJSON != nil:
		// Already the exact document (core.ResourceChange.Encoded, as the full
		// scan keeps its changes): the very raw_json bytes.
		var err error
		dataStruct, exact, err = c.encodeExact(change.RawJSON)
		if err != nil {
			return nil, fmt.Errorf("error converting data to struct: %w", err)
		}
	case change.Data != nil:
		dataMap, ok := change.Data.(map[string]interface{})
		if !ok {
			return nil, fmt.Errorf("resource %s data is %T, want map[string]interface{}", change.Identifier.Kind, change.Data)
		}
		// Marshalled once: an unstructured document's JSON is already its
		// exact raw_json (resourcewire.EncodeValue).
		var err error
		dataStruct, exact, err = resourcewire.EncodeValue(dataMap, c.withStruct())
		if err != nil {
			return nil, fmt.Errorf("error converting data to struct: %w", err)
		}
	}

	// Encoded here, not by change: an exact document is sent as it is, and an
	// unstructured one is marshalled once (EncodeValue).
	return wireChange(change.Identifier.Kind, change.Identifier.Namespace, change.Identifier.Name, change.ChangeType, change.ResourceVersion, dataStruct, exact), nil
}
