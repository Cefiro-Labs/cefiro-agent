# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in Cefiro Storage Agent or its Helm chart (including RBAC scope, admission policies, TLS verification, Ceph command allowlisting, or secret handling), please report it responsibly by emailing:

- **Email:** `security@cefiro.io`

Please include:

- A clear description of the issue and affected component or file path.
- Steps to reproduce or a minimal proof of concept.
- Your assessment of potential impact (for example, privilege escalation, unintended Secret read, or unauthenticated network exposure).

We kindly ask that you do not open public GitHub issues for undisclosed security vulnerabilities. We acknowledge reports within 2 business days and work to validate and release fixes promptly.

## Security Model & Auditing Pointers

- **RBAC toggles & defaults:** Inspect `deploy/helm/cefiro-storage-agent/templates/rbac.yaml` and `deploy/helm/cefiro-storage-agent/values.yaml` (notably `rbac.operatorInstall.enabled`, `rbac.readAllSecrets`, `rbac.nodeProxy.enabled`, `rbac.workloadWritePolicy`, `mountMaintenance.enabled`, and `nodeMaintenance.enabled`).
- **Kubernetes write guardrails:** `agent/internal/kube/write_inventory_test.go` verifies statically that only designated packages invoke `client-go` write verbs.
- **Admission policies:** On Kubernetes 1.30+, `deploy/helm/cefiro-storage-agent/templates/workload-writes-policy.yaml` and `mount-probe-policy.yaml` restrict pod/node/workload patches and probe pod shapes at the API server level.
- **Transport security:** `api.grpcTlsEnabled` and verified HTTPS token requests are mandatory unless `api.allowInsecureTransport=true` is explicitly enabled for local development.
