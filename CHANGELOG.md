# Changelog

All notable changes to **Cefiro Agent** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.0.0] - 2026-12-14

### Added

- **Kubernetes & Rook/Ceph Discovery (`agent/`):** Full-state paginated Kubernetes discovery with `IsFinalBatch=true` scan barriers, resilient resource watches, event shipping, and scoped `cephstack` pod/log filtering without ever reporting Kubernetes `Secret` objects.
- **Ceph RADOS, RBD, CephFS & RGW Operations:** Native `go-ceph` collector (`librados` / `librbd` 20.2.4) for cluster health, daemons, pools, PG inventory, mirrors, snapshots, workload performance (`rbd perf image stats` and `fs perf stats`), RGW admin operations, and strictly allowlisted Ceph mon/mgr commands.
- **Cluster & Storage Maintenance Handlers:** Guarded node maintenance (plan, cordon, PDB-respecting drain, uncordon), CSI mount maintenance with isolated temporary probe pods, RBD mirroring token peering (`sealed_token`), and mirrored namespace failover/failback.
- **Node & Kubelet Telemetry:** Pushed Prometheus scrape-config execution, dedicated `<release>-kubelet-reader` short-lived `TokenRequest` authentication for kubelet stats/metrics, node filesystem inspection, and multi-backend OTLP/Prometheus/log telemetry export.
- **Shared Wire Protocol (`protocol/`):** Versioned gRPC/Protobuf service definitions (`api/v1`) and 23 pure-Go wire-contract packages (`agentwire`, `cephadmin`, `changewire`, `commandpolicy`, `failover`, `mirroring`, `nodemaint`, `resourcepolicy`, `rgwadmin`, `scrapeconfig`, `telemetryexport`, and companions).
- **Container Image & Helm Chart (`deploy/helm/cefiro-agent/`):** Multi-stage Ubuntu 24.04 + Ceph `tentacle` `Dockerfile` running as non-root `65532:65532`, plus configurable Helm chart distributed via `oci://ghcr.io/cefiro-labs/charts/cefiro-agent`.

### Security

- **Outbound-Only OAuth2 & Verified TLS Transport:** Mandatory verified HTTPS token requests (`OAuth2 client-credentials`) and TLS gRPC (`CommandStream`, `ReportChanges`, `ShipLogs`, `SubmitCommandResult`), with explicit `api.allowInsecureTransport=true` guardrails for local development only.
- **Auditable Least-Privilege RBAC & Admission Policies:** Toggleable RBAC scopes (`rbac.operatorInstall.enabled`, `rbac.nodeProxy.enabled`, `rbac.readAllSecrets`, `mountMaintenance.enabled`, `nodeMaintenance.enabled`, `mirroring.peering.enabled`, `mirroring.failover.enabled`), static write-verb tests, and Kubernetes 1.30+ `ValidatingAdmissionPolicy` manifests (`rbac.workloadWritePolicy` and `mountMaintenance.admissionPolicy`).

[Unreleased]: https://github.com/Cefiro-Labs/cefiro-agent/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/Cefiro-Labs/cefiro-agent/releases/tag/v1.0.0
