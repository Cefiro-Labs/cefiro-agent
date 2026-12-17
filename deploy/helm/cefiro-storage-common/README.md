Cefiro common library chart

Shared helpers vendored into `cefiro-storage-agent`
(`file://../cefiro-storage-common`). It is never installed or published on its own: each
published chart archive embeds the exact library version it was tested with.

Every helper takes the including chart's root context, so `.Chart` and `.Values`
are the consumer's:

| Helper | Output |
|---|---|
| `cefiro-storage-common.name`, `cefiro-storage-common.fullname` | Standard (truncated) names honoring `nameOverride`/`fullnameOverride` |
| `cefiro-storage-common.labels`, `cefiro-storage-common.selectorLabels` | `app.kubernetes.io/*` and `helm.sh/chart` labels |
| `cefiro-storage-common.serviceAccountName` | `serviceAccount.create`/`name` resolution |
| `cefiro-storage-common.image`, `cefiro-storage-common.imagePullPolicy` | Tag-only image selection; `latest` always pulls |
| `cefiro-storage-common.validateHighAvailability` | Guards for `highAvailability.enabled` |
| `cefiro-storage-common.highAvailabilityScheduling` | Zone spread + required per-node anti-affinity, or user `affinity` |

After changing a helper, rebuild the vendored dependency archive
(`helm dependency build deploy/helm/cefiro-storage-agent`) and validate the chart
with `helm lint` and `helm template`.
