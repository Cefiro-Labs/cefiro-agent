# Changelog

All notable changes to **Cefiro Agent** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.1.0] - 2026-12-17

### Security

- **Runtime-only image:** The final image no longer ships `login`, `passwd` or `adduser` (CVE-2026-150246). The agent runs with a fixed numeric UID (`65532`) and needs no account tools; the build checks that package setup finished before removing them.

### Changed

- **Installation instructions:** The README and the release notes explain how to create the `cefiro-agent` namespace and the `cefiro-agent-credentials` Secret on a first install, reuse them on upgrades, and use the console-generated command for self-hosted installations. `helm upgrade --install` now pins the chart version.
- **Pinned releases:** Each GitHub Release is cut from an annotated tag that records the approved chart version and signed image digest. The release workflow checks that the published chart was tested against that digest, pins both in the installation and Cosign commands, and marks the release as the latest.
- **License and project policy:** `LICENSE` is now the canonical Apache License 2.0 text, so GitHub and license scanners detect it as Apache-2.0 (it was reported as "Other"). The README shows the OpenSSF Best Practices passing badge, and `CONTRIBUTING.md` states that new functionality and fixes come with tests.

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

[Unreleased]: https://github.com/Cefiro-Labs/cefiro-storage-agent/compare/v1.1.0...HEAD
[1.1.0]: https://github.com/Cefiro-Labs/cefiro-storage-agent/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/Cefiro-Labs/cefiro-storage-agent/releases/tag/v1.0.0
