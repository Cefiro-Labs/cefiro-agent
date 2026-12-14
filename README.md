# Cefiro Agent

The open-source in-cluster Kubernetes and Ceph/Rook monitoring agent for [Cefiro](https://cefiro.io).

Cefiro Agent runs inside your Kubernetes cluster, discovers Rook/Ceph and storage resources, collects RADOS/RBD/CephFS state and node/kubelet metrics, and opens outbound OAuth2-authenticated TLS gRPC streams to the Cefiro control plane (SaaS or self-hosted). Publishing this codebase under the Apache-2.0 license makes every RBAC permission, outbound data payload, admission policy, and Ceph command handler independently auditable.

## Repository layout

- `agent/` — Go binary (`cmd/server`) and internal discovery, Ceph RADOS/RGW, Kubernetes, kubelet scraper, telemetry exporter, and command-handling packages.
- `protocol/` — Shared gRPC/Protobuf definitions (`api/v1`) and wire-contract packages exchanged between the agent and Cefiro control plane.
- `deploy/helm/cefiro-agent/` — Helm chart for installing and configuring the agent in a Kubernetes cluster.
- `deploy/helm/cefiro-common/` — Shared library chart vendored by `cefiro-agent`.
- `Dockerfile` — Multi-stage build with pinned Ceph (`librados` / `librbd`) runtime and native test stage.
- `VERSION` — Upstream release baseline version.

## Security and auditability

- **Outbound-only connectivity:** The agent initiates outbound HTTPS OAuth2 client-credentials token requests and bidirectional gRPC streams over verified TLS (`api.grpcTlsEnabled=true` by default). It never requires inbound cluster ingress.
- **Scoped Kubernetes data:** What leaves the cluster is bounded by `agent/internal/discover/` and `agent/internal/cephstack/`. Kubernetes `Secret` objects are never serialized or reported over `ReportChanges`.
- **Scoped writes and admission guardrails:** Write paths are enforced in code (`agent/internal/kube/write_inventory_test.go`), reflected in `deploy/helm/cefiro-agent/templates/rbac.yaml`, and optionally constrained on Kubernetes 1.30+ by `ValidatingAdmissionPolicy` (`rbac.workloadWritePolicy` and `mountMaintenance.admissionPolicy`).
- **Ceph allowlist:** Native Ceph administrative operations are gated by an explicit allowlist in `agent/internal/services/ceph/` and `protocol/cephadmin/`.

For vulnerability reporting guidelines, see [SECURITY.md](SECURITY.md). Full product and deployment documentation is at <https://cefiro.io/docs>.

## Installing with Helm

Published chart archives include `cefiro-common` and pin immutable image tags:

```bash
kubectl -n cefiro-agent create secret generic cefiro-agent-credentials \
  --from-literal=AGENT_API_CLIENT_ID=<client-id> \
  --from-literal=AGENT_API_CLIENT_SECRET=<client-secret>

helm upgrade --install cefiro-agent \
  oci://ghcr.io/cefiro-labs/charts/cefiro-agent \
  --namespace cefiro-agent --create-namespace
```

To render or install directly from this source checkout:

```bash
helm dependency build deploy/helm/cefiro-agent
helm lint deploy/helm/cefiro-agent
helm template cefiro-agent deploy/helm/cefiro-agent --namespace cefiro-agent
```

## Running tests and building locally

Unit tests that do not link `librados` (`internal/services/ceph/native` and `cmd/server` require Ceph headers) run with a standard Go toolchain matching `go.work`:

```bash
cd protocol && go vet ./... && go test -count=1 ./...
cd agent && CGO_ENABLED=0 pkgs=$(go list -e -f '{{.ImportPath}}{{range .Deps}} {{.}}{{end}}' ./... | awk -v n='github.com/Cefiro-Labs/cefiro-agent/agent/internal/services/ceph/native' '{for (i=1;i<=NF;i++) if ($i==n) next; print $1}') && go vet $pkgs && go test -count=1 $pkgs
```

Full native Ceph (`-tags ceph`) tests—including `cmd/server` and `internal/services/ceph/native`—and runtime image builds run inside Docker using `Dockerfile`:

```bash
docker build --target test -t cefiro-agent:test .
docker run --rm cefiro-agent:test

docker build --target runtime-ceph-debian -t cefiro-agent:local .
```

## Contributing and mirror notice

`Cefiro-Labs/cefiro-agent` is automatically synchronized from Cefiro Labs' upstream source repository. See [CHANGELOG.md](CHANGELOG.md) for release history, [CONTRIBUTING.md](CONTRIBUTING.md) for how to report issues or propose changes, and [LICENSE](LICENSE) and [NOTICE](NOTICE) for licensing terms.
