# Isolated agent fault probe

Opt-in fixture for testing the real agent binary, Kubernetes handlers and its
in-memory command ledger against a controllable gRPC peer. Build tag `integration` excludes it
from normal agent builds. It is not a production service.

Use a dedicated OAuth client, a disposable namespace and a separate agent
process. Its service account should only mutate test ConfigMaps in that
namespace. The peer validates each stream's bearer through
the local development Hydra admin introspection endpoint and requires the chosen
client ID. The gRPC listener must be an explicit private IP; the HTTP control
listener is fixed to loopback. It rejects browser Origin headers and unexpected
Host values; every control POST also requires `X-Cefiro-Live-Probe: 1` to block
simple cross-origin form requests. Transport is plaintext for this isolated lab.

From the repository root:

```sh
go run -tags=integration ./agent/tests/liveprobe \
  -listen "$TEST_HOST_IP:34443" -client-id "$TEST_CLIENT_ID"
```

Point **only the disposable agent** at that gRPC port. OAuth token requests still
go to the development API. `GET http://127.0.0.1:34444/status` shows connected
command streams, command results and IDs whose response was discarded. Heartbeat,
status and telemetry messages cannot consume the response-discard trigger.

1. `POST /discard-next` arms loss of the next command response. Include
   `X-Cefiro-Live-Probe: 1` on this and all subsequent control POSTs.
2. `POST /command` with a protobuf-JSON `Command`: a fixed `id` and a
   `createYamlRequest` creating a ConfigMap in the test namespace. The agent
   refuses a Kubernetes write without a synchronized management policy,
   which the API stamps as the stream owner; the probe does the same and
   stamps `"managementMode":"imperative","policyRevision":"1"` on a command
   that sets neither (one that sets them keeps its own).
3. Verify the ConfigMap exists and `/status.dropped` contains that exact ID.
   The original result has deliberately not been saved by the peer. A missing
   ConfigMap means the write was refused, for example as
   `GITOPS_EXECUTION_DISABLED` by a policy the command set itself.
4. Change the ConfigMap through another client and record its resourceVersion.
5. POST the **identical command** to the same agent process. Expect the
   original successful create result from the ledger (an `applyYamlResponse`
   without an `error` and without `mutationNotStarted`), with unchanged actual
   resourceVersion and external value. A new execution of Create would fail
   because the ConfigMap already exists.
6. Reuse that ID with a different payload. Expect an explicit collision error
   and unchanged Kubernetes state.
7. Remove the probe deployment and stop the peer. Delete the test RBAC and the
   disposable OAuth identity when all other live tests have finished.

The agent is stateless: a restarted agent starts with an empty ledger. After a
restart only the API's mutation reservation blocks a replayed command ID, and
this peer does not implement it, so do not expect a cached result from a
replacement pod.

Report capabilities/ACKs from this peer are **synthetic**. They only keep the
secondary agent's reporting loop out of the way. They prove nothing about SQL
persistence, API ingestion or multi-replica routing. Validate those against the
real API separately. The fixture covers a completed result whose remote
response was lost, replayed by the same process; the unknown-outcome window is
covered by command processor tests and the API reservation, not by this
fixture.

For ownership against a real Kubernetes API, independently run:

```sh
LIVE_TEST_NAMESPACE=cefiro-storage-agent-ensayo-example \
LIVE_KUBECONFIG=/absolute/path/to/authorized/kubeconfig \
  go test -race -tags=integration ./agent/internal/kube \
    -run TestLiveSSAOwnershipAndPreflight -count=1 -v
```

This test skips without both explicit variables and rejects namespaces outside
`cefiro-storage-agent-ensayo-*`. It only creates disposable ConfigMaps and checks real
SSA ownership, dry-run, conflict propagation, finalizers and owner references.
