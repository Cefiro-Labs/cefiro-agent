package agentwire

import (
	"fmt"
	"math"
	"strings"
)

// The rules a mon, mgr, osd or fs dump meets before any row of its daemons is
// written (docs/specs/agent-kinds-and-outbox.md, criterion 46). One
// definition serves both ends: the API's dump processors read a dump through
// ReadOSDDump, ReadMonDump and ReadMgrDump before they write or prune a row,
// and the agent refuses, before sending it, a dump ValidateDaemonDump
// refuses. So the agent never sends a daemon dump the API refuses.
//
// A dump is the document resourcewire.Decode reads from its raw_json: small
// numbers are float64, and an integer beyond 2^53 is a json.Number, which no
// identity accepts. Validation is all or nothing: skipping a malformed member
// would make the rest of the dump authorize pruning a daemon it never listed.

// ValidateDaemonDump reports whether the API accepts a daemon dump of wire
// kind kind. Only the osd, mon, mgr and fs dumps have rules here, and none of
// them has a legacy name left (docs/specs/agent-kinds-and-outbox.md,
// criterion 49); every other kind, the legacy ceph_mds_dump included, passes.
func ValidateDaemonDump(kind string, data map[string]interface{}) error {
	var err error
	switch kind {
	case radosOSDDumpKind:
		_, err = ReadOSDDump(data)
	case radosMonDumpKind:
		_, err = ReadMonDump(data)
	case radosMgrDumpKind:
		_, err = ReadMgrDump(data)
	case radosFsDumpKind:
		err = ValidateFsDump(data)
	}
	return err
}

// ValidateFsDump reports whether the API accepts an fs dump. It is
// authoritative for every active and standby MDS, so it refuses, before any
// write, a dump with a malformed member: skipping it would authorize stale
// pruning. It needs a filesystems array whose entries are objects with an
// mdsmap object holding an info object, every member of which is an object
// with a non-blank name; a standbys array, when present, holds such objects
// too. A name is unique across every filesystem and the standbys.
func ValidateFsDump(data map[string]interface{}) error {
	filesystems, ok := data["filesystems"].([]interface{})
	if !ok {
		return fmt.Errorf("fs_dump requires a filesystems array")
	}
	seen := make(map[string]bool)
	for i, value := range filesystems {
		filesystem, ok := value.(map[string]interface{})
		if !ok {
			return fmt.Errorf("filesystems[%d] must be an object", i)
		}
		mdsmap, ok := filesystem["mdsmap"].(map[string]interface{})
		if !ok {
			return fmt.Errorf("filesystems[%d] requires mdsmap", i)
		}
		info, ok := mdsmap["info"].(map[string]interface{})
		if !ok {
			return fmt.Errorf("filesystems[%d].mdsmap requires info object", i)
		}
		rows := make([]interface{}, 0, len(info))
		for _, daemon := range info {
			rows = append(rows, daemon)
		}
		if _, err := daemonNames(rows, "active", seen); err != nil {
			return err
		}
	}
	raw, present := data["standbys"]
	if !present {
		return nil
	}
	standbys, ok := raw.([]interface{})
	if !ok {
		return fmt.Errorf("standbys must be an array")
	}
	_, err := daemonNames(standbys, "standbys", seen)
	return err
}

// The dumps' wire kinds, as the resource table names them.
const (
	radosOSDDumpKind = "ceph_osd_dump"
	radosMonDumpKind = "ceph_mon_dump"
	radosMgrDumpKind = "ceph_mgr_dump"
	radosFsDumpKind  = "ceph_fs_dump"
)

// OSDDump is what an accepted osd dump says about OSDs and pools.
type OSDDump struct {
	// OSDs lists every OSD of the dump. OSDsListed is false when the dump
	// has no osds array: then it proves nothing about absent OSDs.
	OSDs       []OSDState
	OSDsListed bool
	// PoolIDs lists every pool of the dump, under the same rule.
	PoolIDs     []int
	PoolsListed bool
}

// OSDState is one OSD of an osd dump.
type OSDState struct {
	ID int
	Up bool
	In bool
}

// ReadOSDDump reads an osd dump. Every OSD needs an integer id in
// [0, MaxInt32] under "osd", unique in the dump, and a known up and in: the
// numeric flag (0 or 1) or, without it, an unambiguous state token. A missing
// flag is unknown, never down or out. Every pool needs an integer id under
// "pool".
func ReadOSDDump(data map[string]interface{}) (OSDDump, error) {
	var dump OSDDump
	if osds, ok := data["osds"].([]interface{}); ok {
		dump.OSDsListed = true
		dump.OSDs = make([]OSDState, 0, len(osds))
		seen := make(map[int]bool, len(osds))
		for _, raw := range osds {
			entry, ok := raw.(map[string]interface{})
			if !ok {
				return OSDDump{}, fmt.Errorf("invalid OSD entry")
			}
			id, ok := nonNegativeInt32(entry["osd"])
			if !ok {
				return OSDDump{}, fmt.Errorf("invalid OSD id")
			}
			if seen[id] {
				return OSDDump{}, fmt.Errorf("duplicate daemon in osd_dump: osd.%d", id)
			}
			seen[id] = true
			up, err := osdFlag(entry, "up", "down")
			if err != nil {
				return OSDDump{}, err
			}
			in, err := osdFlag(entry, "in", "out")
			if err != nil {
				return OSDDump{}, err
			}
			dump.OSDs = append(dump.OSDs, OSDState{ID: id, Up: up, In: in})
		}
	}
	if pools, ok := data["pools"].([]interface{}); ok {
		dump.PoolsListed = true
		dump.PoolIDs = make([]int, 0, len(pools))
		for _, raw := range pools {
			entry, ok := raw.(map[string]interface{})
			if !ok {
				return OSDDump{}, fmt.Errorf("invalid pool entry")
			}
			id, ok := nonNegativeInt32(entry["pool"])
			if !ok {
				return OSDDump{}, fmt.Errorf("invalid pool id")
			}
			dump.PoolIDs = append(dump.PoolIDs, id)
		}
	}
	return dump, nil
}

// osdFlag reads an OSD's up or in. Legacy Ceph may supply state tokens in
// place of numeric flags; only an explicit opposite token proves false.
func osdFlag(entry map[string]interface{}, key, opposite string) (bool, error) {
	if raw, present := entry[key]; present {
		value, ok := raw.(float64)
		if !ok || (value != 0 && value != 1) {
			return false, fmt.Errorf("OSD requires up/in flags of 0 or 1")
		}
		return value == 1, nil
	}
	if states, ok := entry["state"].([]interface{}); ok {
		var positive, negative bool
		for _, raw := range states {
			state, ok := raw.(string)
			if !ok {
				continue
			}
			positive = positive || strings.EqualFold(state, key)
			negative = negative || strings.EqualFold(state, opposite)
		}
		if positive != negative {
			return positive, nil
		}
	}
	return false, fmt.Errorf("OSD requires up/in flags or explicit state")
}

// MonDump is the monitors of an accepted mon dump.
type MonDump struct {
	Monitors []Monitor
	Leader   string
}

// Monitor is one monitor of a mon dump.
type Monitor struct {
	Name     string
	Rank     int
	InQuorum bool
}

// ReadMonDump reads a mon dump. It needs a mons and a quorum array. Every
// monitor needs a non-blank name and a rank in [0, MaxInt32], both unique in
// the dump; every quorum member is the rank of a monitor, listed once.
func ReadMonDump(data map[string]interface{}) (MonDump, error) {
	mons, ok := data["mons"].([]interface{})
	if !ok {
		return MonDump{}, fmt.Errorf("mon_dump requires mons array")
	}
	names, err := daemonNames(mons, "mons", map[string]bool{})
	if err != nil {
		return MonDump{}, err
	}
	dump := MonDump{Monitors: make([]Monitor, 0, len(mons))}
	ranks := make(map[int]int, len(mons))
	for i, raw := range mons {
		rank, ok := nonNegativeInt32(raw.(map[string]interface{})["rank"])
		if !ok {
			return MonDump{}, fmt.Errorf("monitor rank must be a nonnegative integer")
		}
		if _, taken := ranks[rank]; taken {
			return MonDump{}, fmt.Errorf("duplicate monitor rank %d", rank)
		}
		ranks[rank] = i
		dump.Monitors = append(dump.Monitors, Monitor{Name: names[i], Rank: rank})
	}
	quorum, ok := data["quorum"].([]interface{})
	if !ok {
		return MonDump{}, fmt.Errorf("mon_dump requires quorum array")
	}
	for _, raw := range quorum {
		rank, ok := nonNegativeInt32(raw)
		if !ok {
			return MonDump{}, fmt.Errorf("monitor rank must be a nonnegative integer")
		}
		i, known := ranks[rank]
		if !known || dump.Monitors[i].InQuorum {
			return MonDump{}, fmt.Errorf("invalid quorum rank %d", rank)
		}
		dump.Monitors[i].InQuorum = true
	}
	leader, _ := data["quorum_leader_name"].(string)
	for _, mon := range dump.Monitors {
		if mon.Name == leader && mon.InQuorum {
			dump.Leader = leader
			break
		}
	}
	return dump, nil
}

// MgrDump is the managers of an accepted mgr dump.
type MgrDump struct {
	// Active is the active manager's name; empty while there is none.
	Active    string
	Available bool
	Standbys  []MgrStandby
}

// MgrStandby is one standby manager. A standby is running: Available is its
// own flag, true when the dump does not give one.
type MgrStandby struct {
	Name      string
	Available bool
}

// ReadMgrDump reads a mgr dump. It needs an active_name string, an available
// boolean and a standbys array. Every standby needs a non-blank name, unique
// in the dump and other than the active manager's, and a boolean available
// when it has one.
func ReadMgrDump(data map[string]interface{}) (MgrDump, error) {
	active, ok := data["active_name"].(string)
	if !ok {
		return MgrDump{}, fmt.Errorf("mgr_dump requires active_name")
	}
	available, ok := data["available"].(bool)
	if !ok {
		return MgrDump{}, fmt.Errorf("mgr_dump requires available boolean")
	}
	standbys, ok := data["standbys"].([]interface{})
	if !ok {
		return MgrDump{}, fmt.Errorf("mgr_dump requires standbys array")
	}
	seen := map[string]bool{}
	if active != "" {
		seen[active] = true
	}
	names, err := daemonNames(standbys, "standbys", seen)
	if err != nil {
		return MgrDump{}, err
	}
	dump := MgrDump{Active: active, Available: available, Standbys: make([]MgrStandby, 0, len(standbys))}
	for i, raw := range standbys {
		standby := MgrStandby{Name: names[i], Available: true}
		if value, present := raw.(map[string]interface{})["available"]; present {
			if standby.Available, ok = value.(bool); !ok {
				return MgrDump{}, fmt.Errorf("standby available must be boolean")
			}
		}
		dump.Standbys = append(dump.Standbys, standby)
	}
	return dump, nil
}

// daemonNames returns the name of every row: each must be an object with a
// non-blank name not already in seen, which it joins.
func daemonNames(rows []interface{}, field string, seen map[string]bool) ([]string, error) {
	names := make([]string, 0, len(rows))
	for i, row := range rows {
		object, ok := row.(map[string]interface{})
		if !ok {
			return nil, fmt.Errorf("%s[%d] must be an object", field, i)
		}
		name, ok := object["name"].(string)
		if !ok || strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("%s[%d] requires a daemon name", field, i)
		}
		if seen[name] {
			return nil, fmt.Errorf("duplicate daemon in %s: %s", field, name)
		}
		seen[name] = true
		names = append(names, name)
	}
	return names, nil
}

// nonNegativeInt32 reads an integer identity: a JSON number in
// [0, MaxInt32] with no fraction. A truncated value would name another daemon.
func nonNegativeInt32(raw interface{}) (int, bool) {
	value, ok := raw.(float64)
	if !ok || value < 0 || value > math.MaxInt32 || math.Trunc(value) != value {
		return 0, false
	}
	return int(value), true
}
