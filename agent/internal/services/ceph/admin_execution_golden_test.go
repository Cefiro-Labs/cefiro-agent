package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/stretchr/testify/require"
)

var updateAdminExecutionGolden = flag.Bool("update-admin-execution-golden", false, "rewrite testdata/admin_execution_golden.json")

// payloadRecordingClient records the exact bytes of every mon command the
// executor sends, and refuses one prefix with an error and Ceph's status line
// when refuse is set.
type payloadRecordingClient struct {
	*mockCephClient
	mu       sync.Mutex
	payloads []string
	refuse   string
	status   string
	err      error
}

func (c *payloadRecordingClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	c.mu.Lock()
	c.payloads = append(c.payloads, string(args))
	c.mu.Unlock()
	var req map[string]any
	if c.refuse != "" && json.Unmarshal(args, &req) == nil && req["prefix"] == c.refuse {
		return nil, c.status, c.err
	}
	return c.mockCephClient.MonCommand(ctx, args)
}

// ManagerCommand is MonCommand for the commands only the manager accepts
// (managerOnlyPrefixes): the payloads and the refusals are the same.
func (c *payloadRecordingClient) ManagerCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	c.mu.Lock()
	c.payloads = append(c.payloads, string(args))
	c.mu.Unlock()
	var req map[string]any
	if c.refuse != "" && json.Unmarshal(args, &req) == nil && req["prefix"] == c.refuse {
		return nil, c.status, c.err
	}
	return c.mockCephClient.ManagerCommand(ctx, args)
}

// ownCommand is the mon command prefix an operation's own step sends: its
// built prefix, or for cephx_inspect its first query. A native operation
// without one fails through its librbd call instead.
func ownCommand(t *testing.T, op string) string {
	t.Helper()
	if op == "cephx_inspect" {
		return "auth dump-keys"
	}
	if op == "node_maintenance_inspect" {
		return "health"
	}
	cmd, err := adminOps[op].build(validAdminArgs[op])
	require.NoError(t, err, op)
	prefix, _ := cmd["prefix"].(string)
	return prefix
}

type adminScenario struct {
	expectedFSID string
	prepare      func(*payloadRecordingClient)
}

// failOwnCommand makes the operation's own step fail with err and status:
// its mon command, or its librbd call.
func failOwnCommand(op string, err error, status string) func(*testing.T) adminScenario {
	return func(t *testing.T) adminScenario {
		prefix := ownCommand(t, op)
		return adminScenario{expectedFSID: testFSID, prepare: func(c *payloadRecordingClient) {
			c.trashErr, c.snapRmErr, c.qosErr = err, err, err
			if prefix != "" {
				c.refuse, c.status, c.err = prefix, status, err
			}
		}}
	}
}

func adminScenarios(op string) map[string]func(*testing.T) adminScenario {
	with := func(prepare func(*payloadRecordingClient)) func(*testing.T) adminScenario {
		return func(*testing.T) adminScenario { return adminScenario{expectedFSID: testFSID, prepare: prepare} }
	}
	return map[string]func(*testing.T) adminScenario{
		"success":          with(func(*payloadRecordingClient) {}),
		"no expected fsid": func(*testing.T) adminScenario { return adminScenario{prepare: func(*payloadRecordingClient) {}} },
		"other cluster": func(*testing.T) adminScenario {
			return adminScenario{expectedFSID: otherFSID, prepare: func(*payloadRecordingClient) {}}
		},
		"connect failure":      with(func(c *payloadRecordingClient) { c.connectErr = errors.New("mon unreachable") }),
		"live fsid unreadable": with(func(c *payloadRecordingClient) { c.monErrByPrefix["fsid"] = errors.New("mon down") }),
		"not safe to destroy": with(func(c *payloadRecordingClient) {
			c.monByPrefix["osd safe-to-destroy"] = []byte(`{"safe_to_destroy":[],"active":[3]}`)
		}),
		"safe-to-destroy refused": with(func(c *payloadRecordingClient) { c.monErrByPrefix["osd safe-to-destroy"] = codedErr{code: -11} }),
		"safe-to-destroy no verdict": with(func(c *payloadRecordingClient) {
			c.monByPrefix["osd safe-to-destroy"] = []byte(`{}`)
		}),
		"quorum would be lost": with(func(c *payloadRecordingClient) {
			c.monByPrefix["quorum_status"] = []byte(`{"quorum_names":["a","c"],"monmap":{"mons":[{"name":"a"},{"name":"b"},{"name":"c"}]}}`)
		}),
		"quorum unreadable":  with(func(c *payloadRecordingClient) { c.monByPrefix["quorum_status"] = []byte(`[`) }),
		"quorum query fails": with(func(c *payloadRecordingClient) { c.monErrByPrefix["quorum_status"] = errors.New("timed out") }),
		"pg inactive": with(func(c *payloadRecordingClient) {
			c.monByPrefix["pg dump"] = []byte(`{"pg_stats":[{"pgid":"1.0","state":"down+peering"}]}`)
		}),
		"pg dump fails":          with(func(c *payloadRecordingClient) { c.monErrByPrefix["pg dump"] = errors.New("boom") }),
		"timeout":                failOwnCommand(op, codedErr{code: -110}, ""),
		"deadline":               failOwnCommand(op, context.DeadlineExceeded, ""),
		"cancelled":              failOwnCommand(op, context.Canceled, ""),
		"access denied":          failOwnCommand(op, codedErr{code: -13}, "access denied"),
		"proxied commands limit": failOwnCommand(op, codedErr{code: -11}, "hit limit on proxied mgr commands"),
		"EAGAIN":                 failOwnCommand(op, codedErr{code: -11}, "pgs not active"),
		"EINVAL with status":     failOwnCommand(op, codedErr{code: -22}, "invalid command"),
		"plain failure":          failOwnCommand(op, errors.New("boom"), ""),
		"not sent":               failOwnCommand(op, cephcontract.NotStarted("%w", context.DeadlineExceeded), ""),
		"verdict body at rc -16": failOwnCommand(op, codedErr{code: -16}, ""),
		"own command answers EBUSY": with(func(c *payloadRecordingClient) {
			c.monErrByPrefix["osd ok-to-stop"] = codedErr{code: -16}
			c.monByPrefix["osd ok-to-stop"] = []byte(`{"ok_to_stop":false}`)
		}),
	}
}

// renderAdminOutcome writes an execution's result as the golden keeps it:
// the prefixes sent, in order, then the answer or the error and whether it
// carries not-started evidence.
func renderAdminOutcome(client *payloadRecordingClient, out, status string, err error) string {
	var prefixes []string
	for _, payload := range client.payloads {
		var req map[string]any
		_ = json.Unmarshal([]byte(payload), &req)
		prefix, _ := req["prefix"].(string)
		prefixes = append(prefixes, prefix)
	}
	sent := "sent [" + strings.Join(prefixes, ", ") + "] "
	switch {
	case err == nil:
		return sent + "ok: " + out + " status=" + status
	case cephcontract.IsNotStarted(err):
		return sent + "not started: " + err.Error()
	default:
		return sent + "error: " + err.Error()
	}
}

type adminExecutionGolden struct {
	// Payloads are the exact bytes of every mon command a successful run
	// sends, in order.
	Payloads []string          `json:"payloads"`
	Outcomes map[string]string `json:"outcomes"`
}

// For every operation and the Ceph answers around it (the guard, the PG
// pre-check, the operation's own command), the executor sends the same mon
// commands, byte for byte and in the same order, and reports the same answer
// or error text with the same not-started evidence. A refactor of the
// executor, its preconditions or its error classifiers leaves the golden
// unchanged; a meant change regenerates it.
func TestAdminExecutionGolden(t *testing.T) {
	golden := map[string]adminExecutionGolden{}
	for _, op := range radosOps {
		entry := adminExecutionGolden{Outcomes: map[string]string{}}
		for name, scenario := range adminScenarios(op) {
			s := scenario(t)
			client := &payloadRecordingClient{mockCephClient: safeCluster()}
			client.monByPrefix["auth dump-keys"] = []byte(`{"data":{"secrets":[{"entity":{"type_str":"client","id":"admin"},"auth":{"key":{"type_str":"aes256k"},"pending_key":{"type_str":"none"}}}]}}`)
			client.monByPrefix["health"] = []byte(`{"status":"HEALTH_OK","checks":{},"mutes":[]}`)
			client.monByPrefix["crash ls"] = []byte(`[]`)
			client.monByPrefix["osd dump"] = []byte(`{"osds":[{"osd":3,"up":1,"in":1}],"crush_node_flags":{}}`)
			client.monByPrefix["osd tree"] = []byte(`{"nodes":[{"id":-1,"name":"default","type":"root","children":[-3]},{"id":-3,"name":"node-a","type":"host","children":[3]},{"id":3,"name":"osd.3","type":"osd"}]}`)
			client.monByPrefix["mgr dump"] = []byte(`{"active_name":"a","standbys":[{"name":"b"}]}`)
			client.monByPrefix["pg dump"] = []byte(`{"pg_stats":[{"pgid":"1.0","state":"active+clean"}]}`)
			s.prepare(client)
			manager := managerForClient(client)
			out, status, err := adminFor(manager).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", op, validAdminArgs[op], s.expectedFSID)
			require.NoError(t, manager.Stop(context.Background()))
			entry.Outcomes[name] = renderAdminOutcome(client, out, status, err)
			if name == "success" {
				entry.Payloads = client.payloads
			}
		}
		golden[op] = entry
	}
	got, err := json.MarshalIndent(golden, "", "  ")
	require.NoError(t, err)
	got = append(got, '\n')
	path := filepath.Join("testdata", "admin_execution_golden.json")
	if *updateAdminExecutionGolden {
		require.NoError(t, os.WriteFile(path, got, 0o644))
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err, "regenerate with go test -run '^TestAdminExecutionGolden$' -update-admin-execution-golden")
	require.Equal(t, string(want), string(got), "the executor's commands or outcomes changed; if that is meant, regenerate the golden with -update-admin-execution-golden")
}
