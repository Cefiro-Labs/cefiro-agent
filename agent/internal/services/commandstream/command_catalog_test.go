package commandstream

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"

	"github.com/stretchr/testify/require"
)

// TestEveryCommandPayloadReachesAHandler is the agent half of the command
// catalog (docs/specs/agent-commands.md). It walks the proto descriptor, so a
// payload added to agent.proto is covered the day it exists:
//
//   - the dispatcher routes it, never to "unsupported command type" (a ping
//     never reaches it: the stream reader answers PongResponse);
//   - the result keeps the command ID, so the API can correlate it;
//   - its effect is classified.
//
// Payloads are empty and the dispatcher has no dependencies. A read or Ceph
// handler answers with a validation or "not configured" error, which is enough
// to prove routing. The write scope refuses an empty write payload before its
// handler: TestLegacyWritesInsideScopeReachTheirHandler and
// TestLegacyAndGenericWritesRunIdentically prove the writes reach theirs.
func TestEveryCommandPayloadReachesAHandler(t *testing.T) {
	fields := new(v1.Command).ProtoReflect().Descriptor().Oneofs().ByName("payload").Fields()
	require.Positive(t, fields.Len())
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		if f.Name() == "ping_request" {
			continue // answered by the stream reader (routeReceivedCommand)
		}
		t.Run(string(f.Name()), func(t *testing.T) {
			d := withoutPolicyGate(NewCommandDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)), nil, nil, nil, newRunContext(context.Background())))
			d.shutdown.restart = func(string) {} // an empty shutdown notification has no grace period
			c := &v1.Command{Id: "catalog-" + string(f.Name())}
			m := c.ProtoReflect()
			m.Set(f, m.NewField(f))

			result := d.Dispatch(c)
			require.NotNil(t, result)
			require.Equal(t, c.Id, result.GetCommandId())
			require.NotContains(t, result.GetErrorResponse().GetError(), "unsupported command type",
				"add a case to CommandDispatcher.dispatch")
			require.NotContains(t, result.GetErrorResponse().GetError(), "panic in command handler",
				"an empty request must get a validation error, not a recovered panic")
			require.NotEqual(t, commandpolicy.Unknown, commandpolicy.Classify(c))
		})
	}
}

// commandInventory is one command per payload in the proto descriptor, with an
// empty message; per Ceph admin operation in cephadmin.Operations, and an
// unknown one; per mount-maintenance action, with an unknown one and the
// plan action no API sends; and per node-maintenance action (nodeActions). A payload, operation or action added later is in
// it the day it exists. Each command's ID names it.
func commandInventory() []*v1.Command {
	var cmds []*v1.Command
	fields := new(v1.Command).ProtoReflect().Descriptor().Oneofs().ByName("payload").Fields()
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		c := &v1.Command{Id: string(f.Name())}
		m := c.ProtoReflect()
		m.Set(f, m.NewField(f))
		cmds = append(cmds, c)
	}
	for _, op := range append(append([]string{}, cephadmin.Operations...), "not_an_operation") {
		cmds = append(cmds, cephOperation(op, 0))
	}
	for _, action := range mountActions {
		cmds = append(cmds, mountAction(action, 0))
	}
	for _, action := range nodeActions {
		cmds = append(cmds, nodeAction(action, 0))
	}
	for _, action := range mirrorActions {
		cmds = append(cmds, mirrorAction(action, 0))
	}
	for _, action := range failoverActions {
		cmds = append(cmds, failoverAction(action, 0))
	}
	for _, action := range telemetryExportActions {
		cmds = append(cmds, telemetryExportAction(action, 0))
	}
	return cmds
}

// telemetryExportActions are the telemetry-export actions: the two the API
// sends, the empty one and an unknown one (Internal, as the policy classifies
// them, and refused by the handler before the exporter).
var telemetryExportActions = []string{telemetryexport.ActionStatus, telemetryexport.ActionApply, "", "unknown"}

func telemetryExportAction(action string, variant int) *v1.Command {
	doc := telemetryexport.NewDocument([]telemetryexport.Destination{{ID: fmt.Sprint("destination-", variant), Name: "Loki", Kind: telemetryexport.KindLoki,
		Enabled: true, Endpoint: "https://loki.example.com/loki/api/v1/push"}})
	encoded, _ := json.Marshal(doc)
	return &v1.Command{Id: "telemetry_export_request/" + action, Payload: &v1.Command_TelemetryExportRequest{TelemetryExportRequest: &v1.TelemetryExportRequest{
		Action: action, JsonDocument: string(encoded)}}}
}

// mountActions are the mount-maintenance actions an API sends (step among
// them, as the controller lists it), the plan action none sends, and the empty one.
var mountActions = []string{"status", "start", "step", "cancel", "resume", "plan", ""}

// nodeActions are the node-maintenance actions: the six the API sends, the
// empty one and an unknown one (a mutation, as the policy classifies it).
var nodeActions = []string{"status", "start", "step", "finish", "resume", "cancel", "", "unknown"}

// mirrorActions are the mirror-peering actions: the four the API sends, the
// empty one and an unknown one (a mutation, as the policy classifies it).
var mirrorActions = []string{"prepare", "export", "import", "remove", "", "unknown"}

func mirrorAction(action string, variant int) *v1.Command {
	return &v1.Command{Id: "mirror_peering_request/" + action, Payload: &v1.Command_MirrorPeeringRequest{MirrorPeeringRequest: &v1.MirrorPeeringRequest{
		Action: action, Namespace: "rook", ClusterName: fmt.Sprint("ceph-", variant), Pool: "replicapool"}}}
}

// failoverActions are the mirror-failover actions: the eight the API sends, the
// empty one and an unknown one (a mutation, as the policy classifies it).
var failoverActions = append(append([]string{}, failover.Actions...), "", "unknown")

func failoverAction(action string, variant int) *v1.Command {
	return &v1.Command{Id: "mirror_failover_request/" + action, Payload: &v1.Command_MirrorFailoverRequest{MirrorFailoverRequest: &v1.MirrorFailoverRequest{
		Action: action, Namespace: "apps", CephNamespace: "rook", ClusterName: fmt.Sprint("ceph-", variant), RunId: "run"}}}
}

func nodeAction(action string, variant int) *v1.Command {
	return &v1.Command{Id: "node_maintenance_request/" + action, Payload: &v1.Command_NodeMaintenanceRequest{NodeMaintenanceRequest: &v1.NodeMaintenanceRequest{
		Action: action, Namespace: "rook", ClusterName: fmt.Sprint("ceph-", variant), Node: "node-a"}}}
}

func cephOperation(op string, variant int) *v1.Command {
	return &v1.Command{Id: "ceph_admin_command_request/" + op, Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{
		Namespace: "rook", Operation: op, Args: map[string]string{"variant": fmt.Sprint(variant)}}}}
}

func mountAction(action string, variant int) *v1.Command {
	return &v1.Command{Id: "cephx_mount_maintenance_request/" + action, Payload: &v1.Command_CephxMountMaintenanceRequest{CephxMountMaintenanceRequest: &v1.CephxMountMaintenanceRequest{
		Action: action, Namespace: "rook", ClusterName: fmt.Sprint("ceph-", variant)}}}
}

// effectfulPayloads builds, for every payload with an effect, a command that
// reaches that effect through the package's spies; variant changes the
// payload. A Ceph operation and a mount action are built per operation and
// action (cephOperation, mountAction).
var effectfulPayloads = map[string]func(variant int) *v1.Command{
	"apply_yaml_request": func(v int) *v1.Command {
		return &v1.Command{Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: configMapManifest(v)}}}
	},
	"generic_apply_yaml_request": func(v int) *v1.Command {
		return &v1.Command{Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: configMapManifest(v)}}}
	},
	"create_yaml_request": func(v int) *v1.Command {
		return &v1.Command{Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: configMapManifest(v)}}}
	},
	"update_resource_request": func(v int) *v1.Command {
		return &v1.Command{Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
			Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephCluster", Namespace: "rook-ceph", Name: "c", PatchType: "merge", PatchData: fmt.Sprintf(`{"spec":{"variant":%d}}`, v)}}}
	},
	"generic_update_resource_request": func(v int) *v1.Command {
		return &v1.Command{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{
			ApiVersion: "v1", Kind: "Pod", Namespace: "ns", Name: "pod", PatchType: "merge", PatchData: fmt.Sprintf(`{"metadata":{"labels":{"variant":"%d"}}}`, v)}}}
	},
	"delete_resource_request": func(v int) *v1.Command {
		return &v1.Command{Payload: &v1.Command_DeleteResourceRequest{DeleteResourceRequest: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "PersistentVolume", Name: fmt.Sprint("pv-", v)}}}
	},
	"generic_delete_resource_request": func(v int) *v1.Command {
		return &v1.Command{Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "ns", Name: fmt.Sprint("pod-", v)}}}
	},
	"delete_resource_if_uid_request": func(v int) *v1.Command {
		return &v1.Command{Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
			Resource: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "ns", Name: "pod"}, ExpectedUid: fmt.Sprint("uid-", v)}}}
	},
	"restart_resource_request": func(v int) *v1.Command {
		return &v1.Command{Payload: &v1.Command_RestartResourceRequest{RestartResourceRequest: &v1.RestartResourceRequest{Kind: "Deployment", Namespace: "ns", Name: fmt.Sprint("api-", v)}}}
	},
	"set_scrape_config_request": func(v int) *v1.Command {
		return &v1.Command{Payload: &v1.Command_SetScrapeConfigRequest{SetScrapeConfigRequest: &v1.SetScrapeConfigRequest{YamlConfig: fmt.Sprintf("# variant %d\nscrape_configs: []\n", v)}}}
	},
	"shutdown_notification": func(v int) *v1.Command {
		return &v1.Command{Payload: &v1.Command_ShutdownNotification{ShutdownNotification: &v1.ShutdownNotification{Reason: fmt.Sprint("reason-", v)}}}
	},
}

func configMapManifest(variant int) string {
	return fmt.Sprintf("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: settings\n  namespace: ns\ndata:\n  variant: \"%d\"\n", variant)
}

// effectfulInventory is every command with an effect, as a builder: one per
// payload in effectfulPayloads, per Ceph operation that is not read-only (and
// an unknown one), per mount action other than status and per node action
// other than status and per mirror-peering action other than prepare and export. A payload the
// proto gains with an effect and no builder fails the walk.
func effectfulInventory(t *testing.T) map[string]func(int) *v1.Command {
	t.Helper()
	inventory := map[string]func(int) *v1.Command{}
	for _, cmd := range commandInventory() {
		if commandpolicy.Classify(cmd) == commandpolicy.Read {
			continue
		}
		switch payload := cmd.Payload.(type) {
		case *v1.Command_CephAdminCommandRequest:
			op := payload.CephAdminCommandRequest.GetOperation()
			if op == "" {
				continue // The descriptor's empty request; every operation has its own entry.
			}
			inventory[cmd.Id] = func(v int) *v1.Command { return cephOperation(op, v) }
		case *v1.Command_CephxMountMaintenanceRequest:
			if payload.CephxMountMaintenanceRequest.GetClusterName() == "" {
				continue // The descriptor's empty request; every action has its own entry.
			}
			action := payload.CephxMountMaintenanceRequest.GetAction()
			inventory[cmd.Id] = func(v int) *v1.Command { return mountAction(action, v) }
		case *v1.Command_NodeMaintenanceRequest:
			if payload.NodeMaintenanceRequest.GetClusterName() == "" {
				continue // The descriptor's empty request; every action has its own entry.
			}
			action := payload.NodeMaintenanceRequest.GetAction()
			inventory[cmd.Id] = func(v int) *v1.Command { return nodeAction(action, v) }
		case *v1.Command_MirrorFailoverRequest:
			if payload.MirrorFailoverRequest.GetClusterName() == "" {
				continue // The descriptor's empty request; every action has its own entry.
			}
			action := payload.MirrorFailoverRequest.GetAction()
			inventory[cmd.Id] = func(v int) *v1.Command { return failoverAction(action, v) }
		case *v1.Command_MirrorPeeringRequest:
			if payload.MirrorPeeringRequest.GetClusterName() == "" {
				continue // The descriptor's empty request; every action has its own entry.
			}
			action := payload.MirrorPeeringRequest.GetAction()
			inventory[cmd.Id] = func(v int) *v1.Command { return mirrorAction(action, v) }
		case *v1.Command_TelemetryExportRequest:
			// Only apply reaches the exporter: the empty and the unknown
			// action are refused by the handler, so there is no effect to run twice.
			if payload.TelemetryExportRequest.GetAction() != telemetryexport.ActionApply {
				continue
			}
			inventory[cmd.Id] = func(v int) *v1.Command { return telemetryExportAction(telemetryexport.ActionApply, v) }
		default:
			build, ok := effectfulPayloads[cmd.Id]
			require.Truef(t, ok, "%s has an effect: add it to effectfulPayloads", cmd.Id)
			inventory[cmd.Id] = build
		}
	}
	return inventory
}

// effectProcessor is a processor over the package's spies, with the write
// scope set, that counts every effect: each write call the spy records and
// each shutdown the dispatcher starts.
func effectProcessor() (*CommandProcessor, chan outgoingResult, func() int) {
	spy := &effectSpy{}
	cp, results := spyProcessor(context.Background(), spy)
	cp.dispatcher.writeScope = resourcepolicy.CommandScope{AgentNamespace: scopeTestAgentNamespace}
	var shutdowns atomic.Int32
	cp.dispatcher.shutdown.restart = func(string) { shutdowns.Add(1) }
	return cp, results, func() int {
		effects := int(shutdowns.Load())
		for _, call := range spy.snapshot() {
			if call.write {
				effects++
			}
		}
		return effects
	}
}

// docs/specs/agent-commands.md criterion 6: no command with an effect runs
// twice for one command ID. For every effectful payload, every Ceph operation
// that is not read-only and every mount action other than status, two
// concurrent deliveries of one ID run its effect once, as one delivery does,
// and both are answered alike; the same ID with another payload is refused
// without running. A read takes no ledger entry.
func TestNoEffectRunsTwicePerCommandID(t *testing.T) {
	for name, build := range effectfulInventory(t) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				command := func(variant int) *v1.Command {
					cmd := build(variant)
					cmd.Id = "effect-" + name
					return cmd
				}
				cp, results, effects := effectProcessor()
				cp.processCommand(command(0))
				synctest.Wait()
				once := effects()
				require.Positive(t, once, "the command never reached its effect")
				first := (<-results).result

				cp, results, effects = effectProcessor()
				for range 2 {
					go cp.processCommand(command(0))
				}
				synctest.Wait()
				require.Equal(t, once, effects(), "a duplicate delivery ran the effect again")
				require.Len(t, results, 2)
				for range 2 {
					replay := (<-results).result
					require.Equal(t, command(0).Id, replay.GetCommandId())
					require.Equal(t, first.ProtoReflect().WhichOneof(first.ProtoReflect().Descriptor().Oneofs().ByName("payload")).Name(),
						replay.ProtoReflect().WhichOneof(replay.ProtoReflect().Descriptor().Oneofs().ByName("payload")).Name())
					require.Equal(t, first.GetMutationNotStarted(), replay.GetMutationNotStarted())
					require.Equal(t, commandResultFailed(first), commandResultFailed(replay))
				}

				cp.processCommand(command(1))
				synctest.Wait()
				require.Equal(t, once, effects(), "the same ID with another payload ran")
				require.Contains(t, (<-results).result.GetErrorResponse().GetError(), "different payload")
			})
		})
	}
}

// A read skips the command-ID ledger: no entry is reserved or retained.
func TestReadsTakeNoLedgerEntry(t *testing.T) {
	reads := 0
	for _, cmd := range commandInventory() {
		if commandpolicy.Classify(cmd) != commandpolicy.Read || cmd.GetPingRequest() != nil {
			continue
		}
		reads++
		cp, results, _ := effectProcessor()
		cp.processCommand(cmd)
		require.Len(t, results, 1, cmd.Id)
		require.Emptyf(t, cp.ledger.entries, "%s took a ledger entry", cmd.Id)
	}
	require.Positive(t, reads)
}
