Cefiro common library chart

Shared helpers vendored into `cefiro-agent`
(`file://../cefiro-common`). It is never installed or published on its own: each
published chart archive embeds the exact library version it was tested with.

Every helper takes the including chart's root context, so `.Chart` and `.Values`
are the consumer's:

| Helper | Output |
|---|---|
| `cefiro-common.name`, `cefiro-common.fullname` | Standard (truncated) names honoring `nameOverride`/`fullnameOverride` |
| `cefiro-common.labels`, `cefiro-common.selectorLabels` | `app.kubernetes.io/*` and `helm.sh/chart` labels |
| `cefiro-common.serviceAccountName` | `serviceAccount.create`/`name` resolution |
| `cefiro-common.image`, `cefiro-common.imagePullPolicy` | Tag-only image selection; `latest` always pulls |
| `cefiro-common.validateHighAvailability` | Guards for `highAvailability.enabled` |
| `cefiro-common.highAvailabilityScheduling` | Zone spread + required per-node anti-affinity, or user `affinity` |

After changing a helper, rebuild the vendored dependency archive
(`helm dependency build deploy/helm/cefiro-agent`) and validate the chart
with `helm lint` and `helm template`.
