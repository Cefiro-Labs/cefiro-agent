package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/capacitywire"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// censusChanges collects ns-a once and returns the census changes it queued.
func censusChanges(t *testing.T, auto *CephAutoCollector) []CephResourceChange {
	t.Helper()
	auto.collectNamespace(context.Background(), "ns-a")
	var census []CephResourceChange
	for _, ch := range drainChanges(auto) {
		if ch.Resource == capacitywire.StorageKind {
			census = append(census, ch)
		}
	}
	return census
}

func decodeCensus(t *testing.T, ch CephResourceChange) capacitywire.Storage {
	t.Helper()
	var census capacitywire.Storage
	require.NoError(t, json.Unmarshal(ch.Payload, &census))
	return census
}

// Criterion 22 (ceph-health-signals): the census carries the time it was
// collected, which changed its digest on every 30 s collect, so an identical
// census was rebuilt, written to the durable outbox and observed by the API
// every cycle. An unchanged census now goes out only with the namespace's full
// scan (inside the API's 15-minute census freshness) or a forced resync, each
// copy with the collect time it was built at.
func TestUnchangedCensusNotResentUntilFullScan(t *testing.T) {
	osds := map[int]string{0: uuid.NewString(), 1: uuid.NewString()}
	collector, _ := censusHarness(t, osdDumpJSON(100, uuid.NewString(), osds))
	auto := NewCephAutoCollector(mgrOf(collector), collector, quietLogger(), time.Minute, 512)

	first := censusChanges(t, auto)
	require.Len(t, first, 1, "the first collect is a full scan and publishes the census")
	require.NotZero(t, auto.state("ns-a").lastFullScan)

	require.Empty(t, censusChanges(t, auto), "an incremental collect does not resend an unchanged census")
	require.Empty(t, censusChanges(t, auto))

	auto.state("ns-a").lastFullScan = time.Now().Add(-auto.fullScanInterval)
	refresh := censusChanges(t, auto)
	require.Len(t, refresh, 1, "the full scan resends it")
	require.Equal(t, "full_ceph_refresh", refresh[0].ScanType)
	require.True(t, decodeCensus(t, refresh[0]).CollectedAt.After(decodeCensus(t, first[0]).CollectedAt),
		"a resent census carries the time it was collected again")

	auto.ForceFullRescan()
	require.Len(t, censusChanges(t, auto), 1, "a forced resync resends it")
	require.Empty(t, censusChanges(t, auto))
}

// Criterion 22 (ceph-health-signals): an unchanged census reaches the API
// inside its 15-minute freshness whatever the collect interval. The full scan
// is due at the first collect after which the next periodic one would come
// more than 10 minutes after the last full scan. Checking the window alone
// let the tick 10 minutes after a full scan, which sees a little less, wait a
// whole interval more: at 5 minutes (AGENT_CEPH_COLLECT_INTERVAL=0) census
// copies came 15 minutes apart.
func TestFullScanDueBeforeTheNextCollectPassesTheWindow(t *testing.T) {
	for _, tc := range []struct {
		name     string
		interval time.Duration
		since    time.Duration
		full     bool
	}{
		{"30s interval, next tick inside the window", 30 * time.Second, 9 * time.Minute, false},
		{"30s interval, next tick past the window", 30 * time.Second, 10*time.Minute - 10*time.Second, true},
		{"5m interval, next tick inside the window", 5 * time.Minute, 5*time.Minute - 10*time.Second, false},
		{"5m interval, the tick just short of the window", 5 * time.Minute, 10*time.Minute - 10*time.Second, true},
		{"interval longer than the window", 15 * time.Minute, time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			osds := map[int]string{0: uuid.NewString(), 1: uuid.NewString()}
			collector, _ := censusHarness(t, osdDumpJSON(100, uuid.NewString(), osds))
			auto := NewCephAutoCollector(mgrOf(collector), collector, quietLogger(), tc.interval, 512)
			require.Len(t, censusChanges(t, auto), 1, "the first collect is a full scan")

			auto.state("ns-a").lastFullScan = time.Now().Add(-tc.since)
			census := censusChanges(t, auto)
			if !tc.full {
				require.Empty(t, census, "the next collect still comes inside the window")
				return
			}
			require.Len(t, census, 1, "waiting one more interval would pass the window")
			require.Equal(t, "full_ceph_refresh", census[0].ScanType)
		})
	}
}

// Criterion 22 (ceph-health-signals): digest suppression never holds back a
// census whose content changed: an OSD moved to another node or a new OSD
// goes out on the next incremental collect. A full scan that publishes no
// census forgets its digest, so the next census goes out even when its content
// is the one last sent; between full scans a withheld census missed no refresh
// and an unchanged one is not resent.
func TestCensusChangeIsSentImmediately(t *testing.T) {
	fsid := uuid.NewString()
	osds := map[int]string{0: uuid.NewString(), 1: uuid.NewString()}
	collector, client := censusHarness(t, osdDumpJSON(100, fsid, osds))
	client.monByPrefix["osd metadata"] = []byte(`[{"id":0,"hostname":"node-1"}]`)
	auto := NewCephAutoCollector(mgrOf(collector), collector, quietLogger(), time.Minute, 512)
	require.Len(t, censusChanges(t, auto), 1)
	require.Empty(t, censusChanges(t, auto))

	// OSD 0 restarts on a node the census cannot place.
	client.monByPrefix["osd metadata"] = []byte(`[{"id":0,"hostname":"node-2"}]`)
	moved := censusChanges(t, auto)
	require.Len(t, moved, 1, "a placement change goes out at once")
	require.Equal(t, "incremental", moved[0].ScanType)
	require.Equal(t, "UPDATED", moved[0].ChangeType)
	require.Empty(t, decodeCensus(t, moved[0]).OSDs[0].NodeUID)

	added := map[int]string{0: osds[0], 1: osds[1], 2: uuid.NewString()}
	client.reset(osdDumpJSON(101, fsid, added))
	grown := censusChanges(t, auto)
	require.Len(t, grown, 1, "a new OSD goes out at once")
	require.Len(t, decodeCensus(t, grown[0]).OSDs, 3)

	// Between full scans a withheld census (its verification read failed)
	// keeps its digest: the same census is not resent.
	client.reset(osdDumpJSON(101, fsid, added))
	client.statErr = errors.New("mon unavailable")
	require.Empty(t, censusChanges(t, auto))
	client.reset(osdDumpJSON(101, fsid, added))
	require.Empty(t, censusChanges(t, auto), "no refresh was due")

	// A full scan that withholds it forgets it, so the same census goes out
	// on the next collect instead of the next full scan.
	auto.state("ns-a").lastFullScan = time.Now().Add(-auto.fullScanInterval)
	client.reset(osdDumpJSON(101, fsid, added))
	client.statErr = errors.New("mon unavailable")
	require.Empty(t, censusChanges(t, auto))
	client.reset(osdDumpJSON(101, fsid, added))
	missed := censusChanges(t, auto)
	require.Len(t, missed, 1, "a census a full scan withheld goes out once built again")
	require.Equal(t, "incremental", missed[0].ScanType)
}

// Criterion 21 (ceph-health-signals): the census is verified with `osd stat`,
// whose reply carries the OSD map epoch in a few bytes, instead of a second
// full `osd dump` (several MB at 1000 OSDs) on every collect. The dump is read
// again only when the epoch moved or the reply has none; a failed verification
// read publishes no census.
func TestCensusVerifyUsesOsdStat(t *testing.T) {
	fsid := uuid.NewString()
	osds := map[int]string{0: uuid.NewString(), 1: uuid.NewString()}
	stable := osdDumpJSON(100, fsid, osds)
	collector, client := censusHarness(t, stable)
	collect := func() CephStateSnapshot {
		t.Helper()
		snap, err := collector.Collect(context.Background(), "ns-a")
		require.NoError(t, err)
		return snap
	}

	require.NotNil(t, collect().CapacityInventory)
	dumps, stats := client.counts()
	require.Equal(t, 1, dumps, "a stable OSD map is read once per collect: the table read")
	require.Equal(t, 1, stats)

	// A monitor older than Octopus nests the summary under "osdmap".
	client.reset(stable)
	client.statJSON = `{"osdmap":{"epoch":100,"num_osds":2}}`
	require.NotNil(t, collect().CapacityInventory)
	dumps, _ = client.counts()
	require.Equal(t, 1, dumps)

	// The epoch moved: the dump is read again to compare the OSDs.
	client.reset(stable, osdDumpJSON(104, fsid, osds))
	require.NotNil(t, collect().CapacityInventory)
	dumps, _ = client.counts()
	require.Equal(t, 2, dumps)

	// A reply without an epoch proves nothing; the dump decides.
	client.reset(stable)
	client.statJSON = `{}`
	require.NotNil(t, collect().CapacityInventory)
	dumps, _ = client.counts()
	require.Equal(t, 2, dumps)

	// A failed verification read publishes no census.
	client.reset(stable)
	client.statErr = errors.New("mon unavailable")
	require.Nil(t, collect().CapacityInventory)
	dumps, _ = client.counts()
	require.Equal(t, 1, dumps)
}
