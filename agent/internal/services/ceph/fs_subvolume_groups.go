package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
)

// fs_subvolume_groups: the subvolume groups of every CephFS filesystem the
// snapshot walk lists, with their usage, quota, data pool and subvolume count
// (docs/specs/rados-namespaces-and-subvolume-groups.md, criterion 25). The
// walk reads them with the commands it already runs for its own listing, so
// they ride its cadence and budget, and are published with its inventory. The
// JSON tags are the wire contract with the API's ceph_fs_subvolume_groups row.

// dropFSSubvolumeGroupsIncomplete is the collection failure counter reason of
// a group whose info could not be read.
const dropFSSubvolumeGroupsIncomplete = "fs_subvolume_groups_incomplete"

// fsGroupEntry is the walk's read of one subvolume group. The group is
// complete once its info was read and its subvolumes were listed; an entry
// whose info could not be read stays incomplete, and carries no counts.
type fsGroupEntry struct {
	group string
	// infoRead is set once `fs subvolumegroup info` was tried; info is nil
	// when it failed or did not decode.
	infoRead bool
	info     *fsGroupInfo
	// listed is set once `fs subvolume ls` answered; subvolumes is the count
	// of every subvolume it listed, CSI ones or not.
	listed     bool
	subvolumes int
}

// fsGroupInfo is what `fs subvolumegroup info` reports of a group. A quota or
// a percentage Ceph says is `infinite` or `undefined` is nil.
type fsGroupInfo struct {
	bytesUsed  uint64
	bytesQuota *uint64
	bytesPcent *float64
	dataPool   string
}

// fsGroupsDocument is the ceph_fs_subvolume_groups payload.
type fsGroupsDocument struct {
	// CollectedAt is when the walk that produced the document started: a consumer reads an older
	// document as unknown, never as fresh.
	CollectedAt string               `json:"collected_at"`
	Filesystems []fsGroupsFilesystem `json:"filesystems"`
}

// fsGroupsFilesystem is one filesystem of the walk. ListingComplete is true
// only for a filesystem whose group listing succeeded in this walk; a group
// whose info or subvolume listing did not is reported incomplete, without counts.
type fsGroupsFilesystem struct {
	Filesystem      string        `json:"filesystem"`
	ListingComplete bool          `json:"listing_complete"`
	Groups          []fsGroupWire `json:"groups"`
}

// fsGroupWire is one group on the wire: every field on a complete group, with
// a quota or percentage Ceph does not give as null, and only the name on an
// incomplete one.
type fsGroupWire struct {
	entry *fsGroupEntry
}

type fsGroupComplete struct {
	Group      string   `json:"group"`
	BytesUsed  uint64   `json:"bytes_used"`
	BytesQuota *uint64  `json:"bytes_quota"`
	BytesPcent *float64 `json:"bytes_pcent"`
	DataPool   string   `json:"data_pool"`
	Subvolumes int      `json:"subvolumes"`
	Complete   bool     `json:"complete"`
}

type fsGroupIncomplete struct {
	Group    string `json:"group"`
	Complete bool   `json:"complete"`
}

func (g fsGroupWire) MarshalJSON() ([]byte, error) {
	e := g.entry
	if e.info == nil || !e.listed {
		return json.Marshal(fsGroupIncomplete{Group: e.group})
	}
	return json.Marshal(fsGroupComplete{
		Group:      e.group,
		BytesUsed:  e.info.bytesUsed,
		BytesQuota: e.info.bytesQuota,
		BytesPcent: e.info.bytesPcent,
		DataPool:   e.info.dataPool,
		Subvolumes: e.subvolumes,
		Complete:   true,
	})
}

// groupsPayload is the ceph_fs_subvolume_groups blob of the walk as it stands
// (complete, held back or interrupted): the filesystems in listing order, each
// with its groups as listed. Nil when marshalling fails.
func (w *snapshotWalk) groupsPayload() json.RawMessage {
	doc := fsGroupsDocument{CollectedAt: w.started.UTC().Format(time.RFC3339), Filesystems: make([]fsGroupsFilesystem, 0, len(w.filesystems))}
	for _, f := range w.filesystems {
		fs := fsGroupsFilesystem{Filesystem: f.fs, ListingComplete: f.listed, Groups: make([]fsGroupWire, 0, len(f.entries))}
		for _, e := range f.entries {
			fs.Groups = append(fs.Groups, fsGroupWire{entry: e})
		}
		doc.Filesystems = append(doc.Filesystems, fs)
	}
	b, err := json.Marshal(doc)
	if err != nil {
		return nil
	}
	return b
}

// entry returns the walk's entry of a group of the filesystem, or nil.
func (f *cephfsPass) entry(group string) *fsGroupEntry {
	for _, e := range f.entries {
		if e.group == group {
			return e
		}
	}
	return nil
}

// readGroupInfo reads a group's `fs subvolumegroup info` once per walk. It
// reports read=false when the round's budget ended first, so the group is read
// again on the next round; any other failure leaves the group incomplete and
// is counted, never retried: the walk's own listing does not depend on it.
func (c *CephStateCollector) readGroupInfo(ctx context.Context, client CephReader, fs string, e *fsGroupEntry) (read bool) {
	if e.infoRead {
		return true
	}
	res, _, err := cephCommand(ctx, client, map[string]any{"prefix": "fs subvolumegroup info", "vol_name": fs, "group_name": e.group})
	if err != nil && ctx.Err() != nil {
		return false
	}
	var info *fsGroupInfo
	if err == nil {
		info, err = parseGroupInfo(res)
	}
	if err != nil {
		metrics.LogDrop(c.logger, metrics.DropCeph, dropFSSubvolumeGroupsIncomplete, "cephfs subvolume group incomplete: 'fs subvolumegroup info' could not be read", "fs", fs, "group", e.group, "error", err)
	}
	e.infoRead, e.info = true, info
	return true
}

// parseGroupInfo decodes `fs subvolumegroup info`: bytes_used is required, a
// quota of `infinite` and a percentage of `undefined` are nil. A reply without
// bytes_used is an error, never a group of zero bytes.
func parseGroupInfo(res []byte) (*fsGroupInfo, error) {
	var raw struct {
		BytesUsed  json.RawMessage `json:"bytes_used"`
		BytesQuota json.RawMessage `json:"bytes_quota"`
		BytesPcent json.RawMessage `json:"bytes_pcent"`
		DataPool   string          `json:"data_pool"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(res), &raw); err != nil {
		return nil, fmt.Errorf("%w: %w", errMgrDecode, err)
	}
	used, ok := jsonUint(raw.BytesUsed)
	if !ok {
		return nil, fmt.Errorf("%w: no bytes_used", errMgrDecode)
	}
	info := &fsGroupInfo{bytesUsed: used, dataPool: raw.DataPool}
	if quota, ok := jsonUint(raw.BytesQuota); ok {
		info.bytesQuota = &quota
	}
	if pcent, ok := jsonFloat(raw.BytesPcent); ok {
		info.bytesPcent = &pcent
	}
	return info, nil
}

// jsonUint reads a JSON number, or a string holding one, as an unsigned
// integer; anything else (`infinite`, `undefined`, null, absent) is not one.
func jsonUint(raw json.RawMessage) (uint64, bool) {
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return 0, false
	}
	var n uint64
	if json.Unmarshal(raw, &n) == nil {
		return n, true
	}
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return 0, false
	}
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil
}

// jsonFloat reads a JSON number, or a string holding one, as a float.
func jsonFloat(raw json.RawMessage) (float64, bool) {
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return 0, false
	}
	var f float64
	if json.Unmarshal(raw, &f) == nil {
		return f, true
	}
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return 0, false
	}
	f, err := strconv.ParseFloat(s, 64)
	// ParseFloat accepts "NaN" and "Inf", which json.Marshal cannot encode.
	return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
}
