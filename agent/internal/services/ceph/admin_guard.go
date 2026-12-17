// Guard for irreversible native Ceph operations (cephadmin.IsIrreversible).
// Contract: docs/specs/ceph-admin-operations.md.
//
// The API binds each irreversible request to the FSID of the cluster the user
// reviewed. Immediately before executing, on the same connection that will run
// the operation, the agent re-reads the live FSID and the operation's
// precondition. Any mismatch, unsafe verdict or failure to decide refuses the
// operation as not started: nothing destructive has been sent to Ceph.

package ceph

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"
)

// guardIrreversible verifies that the connected cluster is the one reviewed
// (reviewedFSID, already normalized). It fails closed: an FSID that cannot be
// read is a refusal, never a pass. The operation's own precondition, when it
// has one (adminOp.precondition), runs next.
func guardIrreversible(ctx context.Context, client CephReader, operation, reviewedFSID string) error {
	live, err := liveFSID(ctx, client)
	if err != nil {
		return cephcontract.NotStarted("refusing %s: could not read the live Ceph cluster FSID (%v); nothing was executed", operation, err)
	}
	if live != reviewedFSID {
		return cephcontract.NotStarted("refusing %s: the connected Ceph cluster (fsid %s) is not the cluster that was reviewed (fsid %s); nothing was executed", operation, live, reviewedFSID)
	}
	return nil
}

func liveFSID(ctx context.Context, client CephReader) (string, error) {
	out, _, err := cephCommand(ctx, client, map[string]any{"prefix": "fsid"})
	if err != nil {
		return "", err
	}
	var reply struct {
		FSID string `json:"fsid"`
	}
	if err := json.Unmarshal(out, &reply); err != nil {
		return "", fmt.Errorf("unreadable fsid reply")
	}
	fsid, ok := cephadmin.NormalizeFSID(reply.FSID)
	if !ok {
		return "", fmt.Errorf("malformed fsid reply")
	}
	return fsid, nil
}

// osdSafeToDestroy is the precondition of osd_destroy and osd_purge: it asks
// Ceph whether destroying the command's OSD loses no data. It is safe only
// when Ceph answers rc 0 and lists the id in safe_to_destroy. `osd
// safe-to-destroy` answers in the body, at rc 0 even when the answer is no; a
// non-zero rc (some releases say EBUSY/EAGAIN for "no") or a body without the
// verdict is never read as safe.
func osdSafeToDestroy(ctx context.Context, client CephReader, operation string, cmd map[string]any) error {
	id, ok := cmd["id"].(int)
	if !ok {
		return cephcontract.NotStarted("refusing %s: the command names no OSD id; nothing was executed", operation)
	}
	out, _, err := cephCommand(ctx, client, map[string]any{"prefix": "osd safe-to-destroy", "ids": []string{strconv.Itoa(id)}})
	if err != nil {
		return cephcontract.NotStarted("refusing %s: Ceph did not confirm osd.%d is safe to destroy (%v); nothing was executed", operation, id, err)
	}
	var verdict struct {
		Safe      *[]json.RawMessage `json:"safe_to_destroy"`
		Active    []int              `json:"active"`
		Missing   []int              `json:"missing_stats"`
		StoredPGs []int              `json:"stored_pgs"`
	}
	if jsonErr := json.Unmarshal(out, &verdict); jsonErr != nil || verdict.Safe == nil {
		return cephcontract.NotStarted("refusing %s: could not determine whether osd.%d is safe to destroy (no verdict in the reply); nothing was executed", operation, id)
	}
	safe := make([]int, 0, len(*verdict.Safe))
	for _, raw := range *verdict.Safe {
		var n *int
		if json.Unmarshal(raw, &n) != nil || n == nil {
			return cephcontract.NotStarted("refusing %s: could not determine whether osd.%d is safe to destroy (a safe_to_destroy entry is not an integer id); nothing was executed", operation, id)
		}
		safe = append(safe, *n)
	}
	if !slices.Contains(safe, id) {
		return cephcontract.NotStarted("refusing %s: Ceph reports osd.%d is not safe to destroy (active: %v, missing stats: %v, still storing PGs: %v); nothing was executed", operation, id, verdict.Active, verdict.Missing, verdict.StoredPGs)
	}
	return nil
}

// crushHostBucketEmpty is the precondition of osd_crush_remove_host: the CRUSH
// dump must hold exactly one bucket of that name, of type host, with no item.
// A dump that cannot be read, a bucket that is absent, of another type or not
// empty, or a rule that takes it, is refused as not started with nothing sent;
// the monitor's own ENOTEMPTY and EBUSY stay the atomic last guard.
func crushHostBucketEmpty(ctx context.Context, client CephReader, operation string, cmd map[string]any) error {
	name, ok := cmd["name"].(string)
	if !ok {
		return cephcontract.NotStarted("refusing %s: the command names no bucket; nothing was executed", operation)
	}
	out, _, err := cephCommand(ctx, client, map[string]any{"prefix": "osd crush dump"})
	if err != nil {
		return cephcontract.NotStarted("refusing %s: could not read the CRUSH map (%v); nothing was executed", operation, err)
	}
	var dump struct {
		Buckets []struct {
			ID    int    `json:"id"`
			Name  string `json:"name"`
			Type  string `json:"type_name"`
			Items []struct {
				ID int `json:"id"`
			} `json:"items"`
		} `json:"buckets"`
		Rules []struct {
			Steps []struct {
				Op   string `json:"op"`
				Item *int   `json:"item"`
			} `json:"steps"`
		} `json:"rules"`
	}
	if jsonErr := json.Unmarshal(out, &dump); jsonErr != nil || dump.Buckets == nil {
		return cephcontract.NotStarted("refusing %s: the CRUSH map reply is unreadable; nothing was executed", operation)
	}
	found := -1
	for i, b := range dump.Buckets {
		if b.Name == name {
			if found >= 0 {
				return cephcontract.NotStarted("refusing %s: the CRUSH map names %s twice; nothing was executed", operation, name)
			}
			found = i
		}
	}
	if found < 0 {
		return cephcontract.NotStarted("refusing %s: the CRUSH map has no bucket %s; nothing was executed", operation, name)
	}
	b := dump.Buckets[found]
	if b.ID >= 0 || b.Type != "host" {
		return cephcontract.NotStarted("refusing %s: %s is a %s, not a host bucket; nothing was executed", operation, name, b.Type)
	}
	if len(b.Items) > 0 {
		return cephcontract.NotStarted("refusing %s: the host bucket %s still holds %d item(s); nothing was executed", operation, name, len(b.Items))
	}
	for _, r := range dump.Rules {
		for _, st := range r.Steps {
			if st.Op == "take" && st.Item != nil && *st.Item == b.ID {
				return cephcontract.NotStarted("refusing %s: a CRUSH rule takes %s; nothing was executed", operation, name)
			}
		}
	}
	return nil
}

// monRemovalKeepsQuorum is the precondition of mon_remove: it refuses to
// remove the command's monitor unless the monitors left in quorum after the
// removal are still a majority of the smaller monmap. A target that is not in
// the monmap is refused too: there is nothing the reviewed operation can mean.
func monRemovalKeepsQuorum(ctx context.Context, client CephReader, operation string, cmd map[string]any) error {
	name, ok := cmd["name"].(string)
	if !ok {
		return cephcontract.NotStarted("refusing %s: the command names no monitor; nothing was executed", operation)
	}
	out, _, err := cephCommand(ctx, client, map[string]any{"prefix": "quorum_status"})
	if err != nil {
		return cephcontract.NotStarted("refusing mon_remove: could not read the monitor quorum (%v); nothing was executed", err)
	}
	var status struct {
		QuorumNames []string `json:"quorum_names"`
		MonMap      struct {
			Mons []struct {
				Name string `json:"name"`
			} `json:"mons"`
		} `json:"monmap"`
	}
	if err := json.Unmarshal(out, &status); err != nil || len(status.MonMap.Mons) == 0 {
		return cephcontract.NotStarted("refusing mon_remove: the monitor quorum reply is unreadable; nothing was executed")
	}
	// A quorum member counts once, and only when the monmap names it: a
	// repeated or unknown name in the reply would otherwise make up a majority
	// that is not there. A monmap that names a monitor twice is unreadable.
	monmap := map[string]bool{}
	for _, mon := range status.MonMap.Mons {
		if mon.Name == "" || monmap[mon.Name] {
			return cephcontract.NotStarted("refusing mon_remove: the monitor quorum reply is unreadable; nothing was executed")
		}
		monmap[mon.Name] = true
	}
	if !monmap[name] {
		return cephcontract.NotStarted("refusing mon_remove: mon.%s is not in the monmap; nothing was executed", name)
	}
	remaining := len(monmap) - 1
	inQuorumAfter := 0
	counted := map[string]bool{}
	for _, member := range status.QuorumNames {
		if member != name && monmap[member] && !counted[member] {
			counted[member] = true
			inQuorumAfter++
		}
	}
	if needed := remaining/2 + 1; remaining < 1 || inQuorumAfter < needed {
		return cephcontract.NotStarted("refusing mon_remove: removing mon.%s would leave %d of %d monitors in quorum (%s), below the majority of %d; nothing was executed",
			name, inQuorumAfter, remaining, strings.Join(status.QuorumNames, ","), needed)
	}
	return nil
}
