package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// errEIO is a Ceph read failure that says nothing about whether the object
// exists.
var errEIO = codedErr{code: -5}

// walkClient routes the snapshot walk's reads for the recovery tests: a pool
// listing fails per pool, and a CephFS group-scoped command per "prefix|group"
// (groupRoutedClient), optionally after delay or blocked until ctx ends.
type walkClient struct {
	*groupRoutedClient
	poolErr map[string]error
	// slow delays every `fs subvolume snapshot ls` by delay; block holds it
	// until the caller's ctx ends.
	delay time.Duration
	block bool

	mu sync.Mutex
	// read counts, per subvolume, the snapshot listings that completed.
	read map[string]int
}

func newWalkClient(info CephConnInfo) *walkClient {
	mock := newMockCephClient(info).withDefaultCollectResponses()
	return &walkClient{
		groupRoutedClient: &groupRoutedClient{mockCephClient: mock, byGroup: map[string][]byte{}, errByGroup: map[string]error{}},
		poolErr:           map[string]error{},
		read:              map[string]int{},
	}
}

func (c *walkClient) RBDSnapshotImages(ctx context.Context, pool, namespace string) ([]string, error) {
	if err := c.poolErr[pool]; err != nil {
		return nil, err
	}
	return c.mockCephClient.RBDSnapshotImages(ctx, pool, namespace)
}

func (c *walkClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	var req map[string]any
	if json.Unmarshal(args, &req) == nil && req["prefix"] == "fs subvolume snapshot ls" {
		var wait <-chan time.Time
		if c.delay > 0 {
			wait = time.After(c.delay)
		}
		if c.block {
			wait = nil
		}
		if c.block || c.delay > 0 {
			select {
			case <-wait:
			case <-ctx.Done():
				c.record("mon", req)
				return nil, "", ctx.Err()
			}
		}
		out, status, err := c.groupRoutedClient.MonCommand(ctx, args)
		if err == nil {
			c.mu.Lock()
			c.read[fmt.Sprint(req["sub_name"])]++
			c.mu.Unlock()
		}
		return out, status, err
	}
	return c.groupRoutedClient.MonCommand(ctx, args)
}

func rbdPools(names ...string) []byte {
	pools := make([]map[string]any, 0, len(names))
	for _, name := range names {
		pools = append(pools, map[string]any{"pool_name": name, "application_metadata": map[string]any{"rbd": map[string]any{}}})
	}
	raw, _ := json.Marshal(pools)
	return raw
}

// walkCollector builds a collector whose cached connection is client, logging
// at Warn into logs when it is not nil.
func walkCollector(t *testing.T, info CephConnInfo, client CephClient, logs *bytes.Buffer) (*CephStateCollector, *CephConnManager) {
	t.Helper()
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return client }
	mgr := mgrWithConnInfoDeps(deps, info)
	logger := slog.New(slog.DiscardHandler)
	if logs != nil {
		logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	}
	return collectorFor(mgr, logger, time.Minute), mgr
}

// walkRounds gives the namespace a walk-loop round every period, as the loop's
// ticker does, until one publishes or d has passed; it reports whether one
// published. Meant for synctest's clock.
func walkRounds(c *CephStateCollector, namespace string, d, period time.Duration) bool {
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(period) {
		if c.walkSnapshots(context.Background(), namespace) {
			return true
		}
	}
	return false
}

// Criteria 21 and 27 (ceph-admin-operations): a pool deleted after the walk
// listed it does not keep the walk from ending. ENOENT from the pool's own
// listing means it is gone, so the same round publishes without it; any other
// failure is unreadable, and the listing the next round reads again no longer
// has the pool, so it is dropped and the walk publishes.
func TestWalkGoesOnWithoutAPoolDeletedAfterTheListing(t *testing.T) {
	const ns = "rook-ceph"
	t.Run("ENOENT", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client := newWalkClient(readyConnInfo(ns))
			client.rbdSnaps = snapshotImages(1)
			c, mgr := walkCollector(t, readyConnInfo(ns), client, nil)
			defer c.CloseConnections(context.Background())
			require.True(t, c.walkSnapshots(context.Background(), ns))

			client.monByPrefix["osd pool ls"] = rbdPools("rbd", "old")
			client.poolErr["old"] = errENOENT
			epochsOf(mgr).Changed(ns)
			require.True(t, c.walkSnapshots(context.Background(), ns), "a pool deleted after the listing is absent, not unreadable")
			rows := decodeInventoryRows(t, c.reportedSnapshotInventory(ns))
			require.Len(t, rows, 1)
			require.Equal(t, "rbd", rows[0]["pool"])
		})
	})
	t.Run("another error, then no longer listed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client := newWalkClient(readyConnInfo(ns))
			client.rbdSnaps = snapshotImages(1)
			c, mgr := walkCollector(t, readyConnInfo(ns), client, nil)
			defer c.CloseConnections(context.Background())
			require.True(t, c.walkSnapshots(context.Background(), ns))
			published := c.reportedSnapshotInventory(ns)

			client.monByPrefix["osd pool ls"] = rbdPools("rbd", "old")
			client.poolErr["old"] = errEIO
			epochsOf(mgr).Changed(ns)
			require.False(t, c.walkSnapshots(context.Background(), ns), "a pool that cannot be read keeps the walk unpublished")
			require.JSONEq(t, string(published), string(c.reportedSnapshotInventory(ns)))

			client.monByPrefix["osd pool ls"] = rbdPools("rbd")
			require.True(t, walkRounds(c, ns, SnapshotInventoryInterval, 30*time.Second), "the walk drops the pool its next listing no longer has")
			require.Len(t, decodeInventoryRows(t, c.reportedSnapshotInventory(ns)), 1)
			c.inventoryMu.Lock()
			claimed := c.inventories[ns].epoch
			c.inventoryMu.Unlock()
			require.Equal(t, epochsOf(mgr).Epoch(ns), claimed, "the walk ended and claimed the removal epoch")
		})
	})
}

// Criteria 21 and 27 (ceph-admin-operations): a CephFS filesystem removed
// after `fs volume ls` listed it does not keep the walk from ending. The
// volumes module answers ENOENT to `fs subvolumegroup ls` only for a
// filesystem that does not exist, so the same round publishes without it; a
// filesystem whose group listing fails otherwise is dropped once `fs volume
// ls`, read again, no longer lists it.
func TestWalkGoesOnWithoutAFilesystemRemovedAfterTheListing(t *testing.T) {
	const ns = "rook-ceph"
	t.Run("ENOENT", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client := newWalkClient(readyConnInfo(ns))
			client.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
			client.monErrByPrefix["fs subvolumegroup ls"] = errENOENT
			c, _ := walkCollector(t, readyConnInfo(ns), client, nil)
			defer c.CloseConnections(context.Background())
			require.True(t, c.walkSnapshots(context.Background(), ns), "a filesystem removed after the listing is absent, not unreadable")
			require.JSONEq(t, `[]`, string(mustSnapshots(t, c.reportedSnapshotInventory(ns))))
		})
	})
	t.Run("another error, then no longer listed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client := newWalkClient(readyConnInfo(ns))
			client.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
			client.monErrByPrefix["fs subvolumegroup ls"] = errEIO
			c, _ := walkCollector(t, readyConnInfo(ns), client, nil)
			defer c.CloseConnections(context.Background())
			require.False(t, c.walkSnapshots(context.Background(), ns))

			client.monByPrefix["fs volume ls"] = []byte(`[]`)
			require.True(t, walkRounds(c, ns, SnapshotInventoryInterval, 30*time.Second), "the walk drops the filesystem its next listing no longer has")
		})
	})
}

// Criteria 21 and 22 (ceph-admin-operations): a group whose subvolumes cannot
// be listed keeps the walk unpublished while the group is still listed (ENOENT
// included); the next round lists the groups again first, and a group no
// longer listed was removed and is dropped. The groups already read are not
// read again.
func TestWalkDropsAGroupRemovedAfterTheListing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ns = "rook-ceph"
		client := newWalkClient(readyConnInfo(ns))
		client.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
		client.monByPrefix["fs subvolumegroup ls"] = []byte(`[{"name":"csi"},{"name":"tenant-a"}]`)
		client.byGroup["fs subvolume ls|csi"] = []byte(`[{"name":"csi-vol-b"}]`)
		client.byGroup["fs subvolume snapshot ls|csi"] = []byte(`[{"name":"csi-snap-2"}]`)
		client.errByGroup["fs subvolume ls|tenant-a"] = errENOENT
		c, _ := walkCollector(t, readyConnInfo(ns), client, nil)
		defer c.CloseConnections(context.Background())

		require.False(t, walkRounds(c, ns, 2*time.Minute, 30*time.Second), "ENOENT for a group still listed is unreadable")
		require.Nil(t, c.reportedSnapshotInventory(ns))

		client.monByPrefix["fs subvolumegroup ls"] = []byte(`[{"name":"csi"}]`)
		require.True(t, walkRounds(c, ns, SnapshotInventoryInterval, 30*time.Second), "the group the next group listing no longer has is dropped")
		require.Equal(t, []string{"csi-snap-2"}, inventoryNames(t, c.reportedSnapshotInventory(ns)))
		require.Equal(t, 1, client.read["csi-vol-b"], "a subvolume already read is not read again")
	})
}

// Criterion 21 (ceph-admin-operations): a filesystem whose subvolumes take
// longer than one round's budget is still inventoried: each round resumes
// after the last subvolume it read, nothing already read is read again, and
// the inventory publishes once the filesystem is done. Runs on synctest's
// clock.
func TestCephFSWalkResumesAcrossBudgets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ns = "rook-ceph"
		client := newWalkClient(readyConnInfo(ns))
		client.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
		client.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-1"},{"name":"csi-vol-2"},{"name":"csi-vol-3"},{"name":"csi-vol-4"}]`)
		client.monByPrefix["fs subvolume snapshot ls"] = []byte(`[{"name":"csi-snap-1"}]`)
		client.delay = 100 * time.Millisecond
		c, _ := walkCollector(t, readyConnInfo(ns), client, nil)
		c.snapshotBudget = 250 * time.Millisecond // two listings and part of a third
		defer c.CloseConnections(context.Background())

		rounds := 0
		for !c.walkSnapshots(context.Background(), ns) {
			rounds++
			require.Less(t, rounds, 3, "the walk must progress every round")
		}
		require.Equal(t, 1, rounds, "one round ran out of budget before the second completed")
		require.Len(t, inventoryNames(t, c.reportedSnapshotInventory(ns)), 4)
		for _, sub := range []string{"csi-vol-1", "csi-vol-2", "csi-vol-3", "csi-vol-4"} {
			require.Equal(t, 1, client.read[sub], "%s is read once, never again after a resume", sub)
		}
		require.Len(t, sentGroups(client.mockCephClient, "fs subvolume ls"), 1, "a resumed walk does not list the group again")
		require.Len(t, sentGroups(client.mockCephClient, "fs subvolumegroup ls"), 1, "a resumed walk does not list the groups again")
	})
}

// Criterion 21 (ceph-admin-operations): a round that cannot progress backs
// off. A subvolume that cannot be read is retried, doubling the wait from
// SnapshotInventoryRetry up to SnapshotInventoryInterval, instead of on every
// round; each round that cannot progress is counted, the subvolume is logged at
// Warn once per walk, and the removal epoch stays owed. Once the subvolume
// reads, the walk publishes within one interval.
func TestWalkThatCannotProgressBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ns = "rook-ceph"
		client := newWalkClient(readyConnInfo(ns))
		client.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
		client.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-1"},{"name":"csi-vol-2"}]`)
		client.monByPrefix["fs subvolume snapshot ls"] = []byte(`[{"name":"csi-snap-1"}]`)
		client.errByGroup["fs subvolume snapshot ls|csi"] = errEIO
		client.byGroup["fs clone status|csi"] = []byte(`{}`)
		var logs bytes.Buffer
		c, mgr := walkCollector(t, readyConnInfo(ns), client, &logs)
		defer c.CloseConnections(context.Background())
		counter := metrics.DropCounter(metrics.DropCeph, "snapshot_walk_incomplete")
		before := testutil.ToFloat64(counter)
		epochsOf(mgr).Changed(ns)

		require.False(t, walkRounds(c, ns, 30*time.Minute, 30*time.Second))
		attempts := len(sentGroups(client.mockCephClient, "fs subvolume snapshot ls")) / 2
		require.LessOrEqual(t, attempts, 8, "%d rounds in 30 min: a round that cannot progress must back off", attempts)
		require.GreaterOrEqual(t, attempts, 4, "the failed subvolume is still retried")
		require.Equal(t, before+float64(attempts), testutil.ToFloat64(counter), "every round that could not progress is counted")
		require.Equal(t, 1, strings.Count(logs.String(), "subvolume=csi-vol-1"), "the subvolume is logged at Warn once per walk")
		c.inventoryMu.Lock()
		claimed := c.inventories[ns].epoch
		c.inventoryMu.Unlock()
		require.Less(t, claimed, epochsOf(mgr).Epoch(ns), "the removal's walk is still owed")

		delete(client.errByGroup, "fs subvolume snapshot ls|csi")
		require.True(t, walkRounds(c, ns, SnapshotInventoryInterval+time.Minute, 30*time.Second))
		require.Len(t, inventoryNames(t, c.reportedSnapshotInventory(ns)), 2)
	})
}

// Criterion 21 (ceph-admin-operations): a round whose budget runs out before
// it reads anything made no progress: it is counted and backs off, instead of
// being run again on the next tick.
func TestWalkRoundWithoutProgressIsCountedAndBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ns = "rook-ceph"
		client := newWalkClient(readyConnInfo(ns))
		client.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
		client.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-1"}]`)
		client.block = true
		c, _ := walkCollector(t, readyConnInfo(ns), client, nil)
		c.snapshotBudget = 100 * time.Millisecond
		defer c.CloseConnections(context.Background())
		counter := metrics.DropCounter(metrics.DropCeph, "snapshot_walk_incomplete")
		listings := func() int { return len(sentGroups(client.mockCephClient, "fs subvolume snapshot ls")) }

		require.False(t, c.walkSnapshots(context.Background(), ns), "the first round lists the groups and subvolumes")
		before := testutil.ToFloat64(counter)
		require.False(t, c.walkSnapshots(context.Background(), ns))
		require.Equal(t, before+1, testutil.ToFloat64(counter), "a round that read nothing is counted")
		sent := listings()
		require.False(t, c.walkSnapshots(context.Background(), ns))
		require.Equal(t, sent, listings(), "the next round waits for the backoff")
		time.Sleep(SnapshotInventoryRetry)
		require.False(t, c.walkSnapshots(context.Background(), ns))
		require.Equal(t, sent+1, listings(), "the round after the backoff tries again")
	})
}

func mustSnapshots(t *testing.T, raw json.RawMessage) json.RawMessage {
	t.Helper()
	var doc struct {
		Snapshots json.RawMessage `json:"snapshots"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	return doc.Snapshots
}
