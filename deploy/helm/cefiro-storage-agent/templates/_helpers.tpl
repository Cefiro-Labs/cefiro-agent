{{/* Thin wrappers over the shared cefiro-storage-common library chart. */}}
{{- define "cefiro-storage-agent.name" -}}{{ include "cefiro-storage-common.name" . }}{{- end -}}
{{- define "cefiro-storage-agent.fullname" -}}{{ include "cefiro-storage-common.fullname" . }}{{- end -}}
{{- define "cefiro-storage-agent.labels" -}}{{ include "cefiro-storage-common.labels" . }}{{- end -}}
{{- define "cefiro-storage-agent.selectorLabels" -}}{{ include "cefiro-storage-common.selectorLabels" . }}{{- end -}}
{{- define "cefiro-storage-agent.serviceAccountName" -}}{{ include "cefiro-storage-common.serviceAccountName" . }}{{- end -}}
{{- define "cefiro-storage-agent.image" -}}{{ include "cefiro-storage-common.image" . }}{{- end -}}
{{- define "cefiro-storage-agent.imagePullPolicy" -}}{{ include "cefiro-storage-common.imagePullPolicy" . }}{{- end -}}

{{- define "cefiro-storage-agent.secretName" -}}
{{- default (printf "%s-credentials" (include "cefiro-storage-agent.fullname" .)) .Values.credentials.existingSecret -}}
{{- end -}}

{{/*
Kubelet CA bundle: mounted from kubelet.caSecretName or kubelet.caConfigMapName
at a fixed path. kubeletCASource is "secret", "configMap" or empty.
*/}}
{{- define "cefiro-storage-agent.kubeletCADir" -}}/etc/cefiro/kubelet-ca{{- end -}}
{{- define "cefiro-storage-agent.kubeletCAMountedFile" -}}{{ include "cefiro-storage-agent.kubeletCADir" . }}/ca.crt{{- end -}}
{{- define "cefiro-storage-agent.kubeletCASource" -}}
{{- $k := .Values.kubelet | default dict -}}
{{- if $k.caSecretName }}secret{{ else if $k.caConfigMapName }}configMap{{ end -}}
{{- end -}}
{{- define "cefiro-storage-agent.kubeletCAFile" -}}
{{- if include "cefiro-storage-agent.kubeletCASource" . -}}
{{ include "cefiro-storage-agent.kubeletCAMountedFile" . }}
{{- else -}}
{{ (.Values.kubelet | default dict).caFile | default "" }}
{{- end -}}
{{- end -}}

{{/*
Kubelet reader: the ServiceAccount whose short-lived token is the only one
sent to kubelets, and where the agent keeps that token (an in-memory emptyDir).
*/}}
{{- define "cefiro-storage-agent.kubeletReaderName" -}}
{{- printf "%s-kubelet-reader" (include "cefiro-storage-agent.fullname" . | trunc 48 | trimSuffix "-") -}}
{{- end -}}
{{- define "cefiro-storage-agent.kubeletTokenDir" -}}/var/run/cefiro/kubelet-token{{- end -}}

{{/*
Mount-maintenance probe admission policy (templates/mount-probe-policy.yaml).
probePolicyEnabled is "true" or empty: mount maintenance on, and
mountMaintenance.admissionPolicy "enabled", or "auto" on a cluster that serves
ValidatingAdmissionPolicy (Kubernetes 1.30+).
*/}}
{{- define "cefiro-storage-agent.probePolicyEnabled" -}}
{{- $mm := default dict .Values.mountMaintenance -}}
{{- $mode := dig "admissionPolicy" "auto" $mm -}}
{{- $served := .Capabilities.APIVersions.Has "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy" -}}
{{- if and (dig "enabled" true $mm) (or (eq $mode "enabled") (and (eq $mode "auto") $served)) }}true{{ end -}}
{{- end -}}
{{/*
Image repositories a probe pod may use (JSON list): the agent's own image is
the running digest, "<repository>@sha256:...", as the container runtime reports
it, so a repository without a registry also gets its docker.io form.
*/}}
{{- define "cefiro-storage-agent.probeImageRepositories" -}}
{{- $repos := (default dict .Values.mountMaintenance).probeImageRepositories | default list -}}
{{- if not $repos -}}
{{- $r := .Values.image.repository -}}
{{- $parts := splitList "/" $r -}}
{{- $repos = list $r -}}
{{- if not (or (contains "." (first $parts)) (contains ":" (first $parts)) (eq (first $parts) "localhost")) -}}
{{- if eq (len $parts) 1 -}}
{{- $repos = append $repos (printf "docker.io/library/%s" $r) -}}
{{- else -}}
{{- $repos = append $repos (printf "docker.io/%s" $r) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- toJson $repos -}}
{{- end -}}

{{/* The username the agent's ServiceAccount authenticates as. */}}
{{- define "cefiro-storage-agent.serviceAccountUsername" -}}
{{- printf "system:serviceaccount:%s:%s" .Release.Namespace (include "cefiro-storage-agent.serviceAccountName" .) -}}
{{- end -}}

{{/*
Workload write admission policy (templates/workload-writes-policy.yaml): "true"
or empty, with the same auto/enabled/disabled semantics as the probe policy
(rbac.workloadWritePolicy).
*/}}
{{- define "cefiro-storage-agent.workloadWritePolicyEnabled" -}}
{{- $mode := .Values.rbac.workloadWritePolicy | default "auto" -}}
{{- $served := .Capabilities.APIVersions.Has "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy" -}}
{{- if or (eq $mode "enabled") (and (eq $mode "auto") $served) }}true{{ end -}}
{{- end -}}

{{/*
CEL: is the object named by the argument ("object" or "oldObject") a Rook or
Ceph-CSI operator Deployment? The label variants and the name rule are the
agent's discovery rules (rookOperatorSelectors, isCSIOperatorName and the CSI
operator watches in agent/internal/discover/discoverers/eventbased).
*/}}
{{- define "cefiro-storage-agent.operatorDeploymentCEL" -}}
{{- $o := . -}}
{{- $pairs := list "['operator', 'rook']" "['app', 'rook-ceph-operator']" "['app.kubernetes.io/name', 'rook-ceph-operator']" "['app.kubernetes.io/part-of', 'rook-ceph-operator']" "['app.kubernetes.io/name', 'ceph-csi-operator']" "['app.kubernetes.io/part-of', 'ceph-csi-operator']" "['app.kubernetes.io/instance', 'ceph-csi-operator']" -}}
{{- printf "request.resource.resource == 'deployments' && ((has(%[1]s.metadata.labels) && ([%[2]s].exists(l, l[0] in %[1]s.metadata.labels && %[1]s.metadata.labels[l[0]] == l[1]) || ('app.kubernetes.io/component' in %[1]s.metadata.labels && %[1]s.metadata.labels['app.kubernetes.io/component'] == 'operator' && 'app.kubernetes.io/part-of' in %[1]s.metadata.labels && %[1]s.metadata.labels['app.kubernetes.io/part-of'] == 'rook-ceph'))) || (%[1]s.metadata.name.contains('ceph-csi') && %[1]s.metadata.name.contains('controller-manager')))" $o (join ", " $pairs) -}}
{{- end -}}

{{/*
The Deployments Cefiro itself installs and upgrades, one row each:
[namespace, name, cefiro.io/component value, image repository of the bundle].
Mirrored by installerDeployments in
api/internal/handlers/http/ceph/workload_write_policy_test.go, which
TestInstallerTableMatchesTheSnapshotBundle holds to the pinned bundle
(docs/specs/agent-connection.md, criterion 96).
*/}}
{{- define "cefiro-storage-agent.installerDeploymentsCEL" -}}
[['cefiro-snapshot-system', 'snapshot-controller', 'snapshot-support', 'registry.k8s.io/sig-storage/snapshot-controller']]
{{- end -}}

{{/*
CEL: is the object named by the second argument ("object" or "oldObject") a
Deployment Cefiro installed (a row of variables.installers: its namespace, its
name, app.kubernetes.io/managed-by=cefiro and the row's cefiro.io/component)?
The literal false unless rbac.operatorInstall.enabled: the installs need that
toggle, which already lets the agent create any Deployment.
*/}}
{{- define "cefiro-storage-agent.installerDeploymentCEL" -}}
{{- $root := index . 0 -}}{{- $o := index . 1 -}}
{{- if $root.Values.rbac.operatorInstall.enabled -}}
{{- printf "request.resource.resource == 'deployments' && has(%[1]s.metadata.namespace) && has(%[1]s.metadata.labels) && 'app.kubernetes.io/managed-by' in %[1]s.metadata.labels && %[1]s.metadata.labels['app.kubernetes.io/managed-by'] == 'cefiro' && 'cefiro.io/component' in %[1]s.metadata.labels && variables.installers.exists(i, i[0] == %[1]s.metadata.namespace && i[1] == %[1]s.metadata.name && i[2] == %[1]s.metadata.labels['cefiro.io/component'])" $o -}}
{{- else -}}
false
{{- end -}}
{{- end -}}

{{/* CEL: field (list new old field) is absent in both or equal. */}}
{{- define "cefiro-storage-agent.celSame" -}}
{{- $n := index . 0 -}}{{- $p := index . 1 -}}{{- $f := index . 2 -}}
{{- printf "has(%[1]s.%[3]s) == has(%[2]s.%[3]s) && (!has(%[1]s.%[3]s) || %[1]s.%[3]s == %[2]s.%[3]s)" $n $p $f -}}
{{- end -}}

{{/*
CEL: the pod-spec fields a Deployment's update may never change on an operator
or a Cefiro-installed controller (argument (list new old) are the two pod specs):
account, host namespaces, security context, volumes, init containers, and the
fields that run code or widen the pod without any of those (scheduler, runtime
class, DNS, host aliases, a shared process namespace, user namespaces).
*/}}
{{- define "cefiro-storage-agent.fixedPodSpecCEL" -}}
{{- $s := index . 0 -}}{{- $o := index . 1 -}}
{{- $parts := list -}}
{{- range list "serviceAccountName" "serviceAccount" "automountServiceAccountToken" "hostNetwork" "hostPID" "hostIPC" "securityContext" "volumes" "initContainers" "schedulerName" "runtimeClassName" "dnsPolicy" "dnsConfig" "hostAliases" "shareProcessNamespace" "hostUsers" -}}
{{- $parts = append $parts (include "cefiro-storage-agent.celSame" (list $s $o .)) -}}
{{- end -}}
{{- join " && " $parts -}}
{{- end -}}

{{/*
CEL: a container (c, the new one) keeps what runs code or opens the node from
its namesake p (the old one): the fields of the argument list, plus lifecycle
hooks, working directory, envFrom, block devices and host ports (a hostPort
may only stay as it was).
*/}}
{{- define "cefiro-storage-agent.fixedContainerCEL" -}}
{{- $parts := list -}}
{{- range concat . (list "lifecycle" "workingDir" "envFrom" "volumeDevices") -}}
{{- $parts = append $parts (include "cefiro-storage-agent.celSame" (list "c" "p" .)) -}}
{{- end -}}
{{- $parts = append $parts "(!has(c.ports) || c.ports.all(x, !has(x.hostPort) || x.hostPort == 0 || (has(p.ports) && p.ports.exists(y, has(y.hostPort) && y.hostPort == x.hostPort))))" -}}
{{- join " && " $parts -}}
{{- end -}}

{{/*
resources.limits.memory in bytes; empty when there is no memory limit.
GOMEMLIMIT and the memory health thresholds are derived from it.
*/}}
{{- define "cefiro-storage-agent.memoryLimitBytes" -}}
{{- $limit := toString (dig "limits" "memory" "" (.Values.resources | default dict)) -}}
{{- if $limit -}}
{{- $m := regexFindAll "^([0-9]+)(Ki|Mi|Gi|Ti|k|K|M|G|T)?$" $limit 1 -}}
{{- if not $m -}}
{{- fail (printf "resources.limits.memory %q: use an integer with an optional Ki/Mi/Gi/Ti or k/M/G/T suffix (1536Mi, not 1.5Gi); goMemLimit and the memory health thresholds are derived from it" $limit) -}}
{{- end -}}
{{- $num := regexReplaceAll "^([0-9]+).*$" $limit "${1}" | int64 -}}
{{- $suffix := regexReplaceAll "^[0-9]+" $limit "" -}}
{{- $mult := get (dict "" 1 "Ki" 1024 "Mi" 1048576 "Gi" 1073741824 "Ti" 1099511627776 "k" 1000 "K" 1000 "M" 1000000 "G" 1000000000 "T" 1000000000000) $suffix | int64 -}}
{{- mul $num $mult -}}
{{- end -}}
{{- end -}}

{{/*
GOMEMLIMIT for the agent container: goMemLimit when set ("off" omits it), else
80% of resources.limits.memory in bytes, so the Go runtime collects before the
cgroup OOM-kills the pod. Empty when there is no memory limit.
*/}}
{{- define "cefiro-storage-agent.goMemLimit" -}}
{{- $explicit := toString (.Values.goMemLimit | default "") -}}
{{- if eq $explicit "off" -}}
{{- else if $explicit -}}
{{- $explicit -}}
{{- else -}}
{{- with include "cefiro-storage-agent.memoryLimitBytes" . -}}
{{- div (mul (int64 .) 8) 10 -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
One memory health threshold in MiB (the checker's unit), from
(list $ key percent): healthChecks.<key> when set, else that percentage of
resources.limits.memory, rounded down. Empty without either: the agent keeps
its built-in default. cefiro-storage-agent.validate checks the pair.
*/}}
{{- define "cefiro-storage-agent.memoryThresholdMb" -}}
{{- $root := index . 0 -}}{{- $key := index . 1 -}}{{- $percent := index . 2 -}}
{{- $explicit := toString (get ($root.Values.healthChecks | default dict) $key) -}}
{{- if $explicit -}}
{{- $explicit -}}
{{- else -}}
{{- with include "cefiro-storage-agent.memoryLimitBytes" $root -}}
{{- div (mul (int64 .) $percent) 104857600 -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
"true" when the RGW admin operations are on (objectStorage.adminOps.enabled,
default true): the Role that reads the admin user's Secret, the CA bundle and
AGENT_RGW_ADMIN_OPS_ENABLED all follow it.
*/}}
{{- define "cefiro-storage-agent.rgwAdminOpsEnabled" -}}
{{- dig "adminOps" "enabled" true (default dict .Values.objectStorage) | toString -}}
{{- end -}}

{{/*
Every variable the chart sets on the agent (ConfigMap keys and the container's
own env), with the value to use instead. extraEnv must not set them: env wins
over the ConfigMap and a later duplicate wins, so an override would detach the
Service, probes, NetworkPolicy, Roles or waiver checks from what the agent
runs. test_extra_env_cannot_override_chart_variables keeps this list equal to
the rendered names.
*/}}
{{- define "cefiro-storage-agent.chartEnv" -}}
AGENT_MOUNT_MAINTENANCE_ENABLED: "use mountMaintenance.enabled, which also renders its Role and probe policy"
AGENT_NODE_MAINTENANCE_ENABLED: "use nodeMaintenance.enabled, which also renders its journal Role"
AGENT_MIRROR_PEERING_ENABLED: "use mirroring.peering.enabled, which also renders its Secret rule in each Ceph namespace Role"
AGENT_MIRROR_FAILOVER_ENABLED: "use mirroring.failover.enabled, which also renders its ClusterRole rules"
AGENT_CEPH_WORKLOAD_PERF_ENABLED: "use workloadPerformance.enabled"
AGENT_RGW_ADMIN_OPS_ENABLED: "use objectStorage.adminOps.enabled, which also renders its Secret Role"
AGENT_RGW_ADMIN_OPS_CA_FILE: "use objectStorage.adminOps.caBundle, which mounts the bundle"
AGENT_LOG_LEVEL: "use config.logLevel"
AGENT_DEBUG_CEPH_JSON: "use config.debugCephJson"
AGENT_METRICS_ADDRESS: "use config.metricsPort, which the Service and NetworkPolicy follow"
AGENT_DIAGNOSTIC_ADDRESS: "use config.diagnosticPort, which the probes and NetworkPolicy follow"
AGENT_K8S_KUBELET_ACCESS: "use kubelet.access, checked against rbac.nodeProxy.enabled"
AGENT_K8S_KUBELET_CA_FILE: "use kubelet.caSecretName or kubelet.caConfigMapName, which mount the bundle"
AGENT_K8S_KUBELET_INSECURE_SKIP_VERIFY: "use kubelet.insecureSkipVerify, which needs api.allowInsecureTransport=true"
AGENT_K8S_KUBELET_SERVICE_ACCOUNT: "the chart creates the kubelet-reader account and its token Role"
AGENT_K8S_KUBELET_TOKEN_FILE: "the chart mounts the kubelet-reader token there"
AGENT_API_HOST: "use api.host"
AGENT_API_HTTP_SCHEME: "use api.httpScheme, which needs api.allowInsecureTransport=true for http"
AGENT_API_HTTP_PORT: "use api.httpPort"
AGENT_API_HTTP_TOKEN_PATH: "use api.httpTokenPath"
AGENT_API_GRPC_MAX_CHANGESET_BYTES: "use api.maxChangeSetBytes"
AGENT_API_GRPC_PORT: "use api.grpcPort"
AGENT_API_GRPC_TLS_ENABLED: "use api.grpcTlsEnabled, which needs api.allowInsecureTransport=true when false"
AGENT_API_TLS_INSECURE_SKIP_VERIFY: "use api.tlsInsecureSkipVerify, which needs api.allowInsecureTransport=true"
AGENT_ALLOW_INSECURE_TRANSPORT: "use api.allowInsecureTransport"
AGENT_HEALTH_CHECKS_MEMORY_WARNING_THRESHOLD_MB: "use healthChecks.memoryWarningThresholdMb (empty: 70% of resources.limits.memory)"
AGENT_HEALTH_CHECKS_MEMORY_CRITICAL_THRESHOLD_MB: "use healthChecks.memoryCriticalThresholdMb (empty: 90% of resources.limits.memory)"
AGENT_SHUTDOWN_TIMEOUT: "use config.shutdownTimeoutSeconds, which the chart checks against terminationGracePeriodSeconds"
AGENT_API_TLS_CA_FILE: "use api.caSecretName, api.caConfigMapName or api.tlsSecretName, which mount the CA"
AGENT_API_TLS_CLIENT_CERT_FILE: "use api.tlsSecretName, which mounts the client certificate"
AGENT_API_TLS_CLIENT_KEY_FILE: "use api.tlsSecretName, which mounts the client key"
AGENT_POD_NAMESPACE: "the chart sets it from the pod (downward API); the Roles and the write scope follow it"
AGENT_POD_NAME: "the chart sets it from the pod (downward API)"
AGENT_CEPH_NAMESPACES: "the chart sets it from rbac.cephNamespaces, also with rbac.create=false (unless rbac.readAllSecrets)"
GOMEMLIMIT: "use goMemLimit"
{{- end -}}

{{/*
Settings the agent no longer implements, with why: it refuses to start on one
with a value (retiredSettings in agent/internal/config/config_loader.go), so
extraEnv may not set them either and an upgrade fails at render time instead
of crash-looping. As in the agent, an empty value is accepted, and so is
AGENT_K8S_NODE_STATS_ENABLED=true, what the agent always does; a valueFrom
cannot be judged here, so it is refused. Kept apart from chartEnv, which lists
the names the chart renders.
*/}}
{{- define "cefiro-storage-agent.retiredEnv" -}}
AGENT_STATE_DIRECTORY: "the agent is stateless (its durable command journal and report outbox were retired); remove the variable and its volume"
AGENT_K8S_NODE_STATS_ENABLED: "the agent always collects the kubelet node-filesystem stats; remove the variable"
{{- end -}}

{{/*
AGENT_K8S_KUBELET_ACCESS: kubelet.access, or derived from rbac.nodeProxy.enabled.
*/}}
{{- define "cefiro-storage-agent.kubeletAccess" -}}
{{- (.Values.kubelet | default dict).access | default (ternary "auto" "direct" .Values.rbac.nodeProxy.enabled) -}}
{{- end -}}

{{- define "cefiro-storage-agent.validateKubelet" -}}
{{- $k := .Values.kubelet | default dict -}}
{{- $saCA := "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt" -}}
{{- $mounted := include "cefiro-storage-agent.kubeletCAMountedFile" . -}}
{{- if and $k.caSecretName $k.caConfigMapName -}}
{{ fail "kubelet.caSecretName and kubelet.caConfigMapName are mutually exclusive: set one source for the kubelet CA bundle" }}
{{- end -}}
{{- if include "cefiro-storage-agent.kubeletCASource" . -}}
{{- if and $k.caFile (ne $k.caFile $mounted) -}}
{{ fail (printf "kubelet.caFile=%s does not match the mounted kubelet CA (%s): leave kubelet.caFile empty, it is derived from kubelet.caSecretName/caConfigMapName" $k.caFile $mounted) }}
{{- end -}}
{{- else if and $k.caFile (ne $k.caFile $saCA) -}}
{{ fail (printf "kubelet.caFile=%s is not mounted by the chart: set kubelet.caSecretName or kubelet.caConfigMapName (and kubelet.caKey) instead, which mounts the bundle and sets the path" $k.caFile) }}
{{- end -}}
{{- $access := include "cefiro-storage-agent.kubeletAccess" . -}}
{{- if not (has $access (list "auto" "direct" "proxy")) -}}
{{ fail (printf "kubelet.access=%s: must be auto, direct or proxy (or empty to follow rbac.nodeProxy.enabled)" $access) }}
{{- end -}}
{{- if and (ne $access "direct") (not .Values.rbac.nodeProxy.enabled) -}}
{{ fail (printf "kubelet.access=%s needs `get nodes/proxy`: set rbac.nodeProxy.enabled=true, or use kubelet.access=direct" $access) }}
{{- end -}}
{{- end -}}

{{/*
API trust material. apiCASource is "secret", "configMap" or empty (a private CA
without mTLS); api.tlsSecretName is the mTLS client certificate, whose
tlsSecretCAKey entry is the CA only when no separate CA source is set.
*/}}
{{- define "cefiro-storage-agent.apiCASource" -}}
{{- if .Values.api.caSecretName }}secret{{ else if .Values.api.caConfigMapName }}configMap{{ end -}}
{{- end -}}
{{- define "cefiro-storage-agent.apiCAFile" -}}
{{- if include "cefiro-storage-agent.apiCASource" . -}}
/etc/cefiro/api-ca/ca.crt
{{- else if and .Values.api.tlsSecretName .Values.api.tlsSecretCAKey -}}
/etc/cefiro/api-tls/{{ .Values.api.tlsSecretCAKey }}
{{- end -}}
{{- end -}}

{{/*
Required-value guard. Kept in one place so the operator gets every missing key
by name at install time instead of a CrashLoopBackOff to go read logs for.
*/}}
{{- /* The namespaces cephNamespaces.create makes, as a JSON list: its names,
else every rbac.cephNamespaces entry (agent-connection criterion 95). */ -}}
{{- define "cefiro-storage-agent.createdCephNamespaces" -}}
{{- default .Values.rbac.cephNamespaces .Values.cephNamespaces.names | toJson -}}
{{- end -}}

{{/* Match the agent's DNS and IP host contract. A dotted IPv6 tail occupies two groups. */}}
{{- define "cefiro-storage-agent.validHost" -}}
{{- $host := . -}}
{{- $octet := "(25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9][0-9]|[0-9])" -}}
{{- $ipv4 := printf "^%s([.]%s){3}$" $octet $octet -}}
{{- if contains ":" $host -}}
  {{- if and (hasPrefix "[" $host) (hasSuffix "]" $host) -}}
    {{- $host = trimSuffix "]" (trimPrefix "[" $host) -}}
  {{- end -}}
  {{- $tail := last (splitList ":" $host) -}}
  {{- if regexMatch $ipv4 $tail -}}
    {{- $host = printf "%s0:0" (trimSuffix $tail $host) -}}
  {{- end -}}
  {{- $parts := splitList "::" $host -}}
  {{- $valid := le (len $parts) 2 -}}
  {{- $groups := 0 -}}
  {{- range $parts -}}
    {{- if . -}}
      {{- $valid = and $valid (regexMatch "^[[:xdigit:]]{1,4}(:[[:xdigit:]]{1,4})*$" .) -}}
      {{- $groups = add $groups (len (splitList ":" .)) -}}
    {{- end -}}
  {{- end -}}
  {{- if and $valid (or (and (eq (len $parts) 1) (eq $groups 8)) (and (eq (len $parts) 2) (lt $groups 8))) -}}true{{- end -}}
{{- else if regexMatch $ipv4 $host -}}true
{{- else -}}
  {{- $label := "[a-zA-Z0-9_]([a-zA-Z0-9_-]{0,61}[a-zA-Z0-9_])?" -}}
  {{- if and (le (len $host) 253) (regexMatch (printf "^(%s[.])*%s[.]?$" $label $label) $host) (not (regexMatch "(^|[.])[0-9]+[.]?$" $host)) -}}true{{- end -}}
{{- end -}}
{{- end -}}

{{- define "cefiro-storage-agent.validate" -}}
{{- if not .Values.api.host }}{{ fail "api.host is required: the agent has no API to stream to (--set api.host=cefiro.example.com)" }}{{ end -}}
{{- if not (include "cefiro-storage-agent.validHost" .Values.api.host) -}}
{{ fail (printf "api.host=%s must be a bare hostname or IP address: no scheme, port or path (use api.httpScheme, api.httpPort and api.grpcPort)" .Values.api.host) }}
{{- end -}}
{{- if and (or (eq .Values.api.httpScheme "http") (not .Values.api.grpcTlsEnabled)) (not .Values.api.allowInsecureTransport) -}}
{{ fail "TLS to the API is mandatory: api.httpScheme=http or api.grpcTlsEnabled=false needs --set api.allowInsecureTransport=true (development stacks only)" }}
{{- end -}}
{{- if and .Values.api.tlsInsecureSkipVerify (not .Values.api.allowInsecureTransport) -}}
{{ fail "Verified TLS to the API is mandatory: api.tlsInsecureSkipVerify=true needs --set api.allowInsecureTransport=true (development stacks only); for a private CA mount it with api.caSecretName or api.caConfigMapName instead" }}
{{- end -}}
{{- if and .Values.api.caSecretName .Values.api.caConfigMapName -}}
{{ fail "api.caSecretName and api.caConfigMapName are mutually exclusive: set one source for the API CA bundle" }}
{{- end -}}
{{- if and .Values.kubelet.insecureSkipVerify (not .Values.api.allowInsecureTransport) -}}
{{ fail "Verified kubelet TLS is mandatory: kubelet.insecureSkipVerify=true sends the kubelet-reader token to unverified kubelets and needs --set api.allowInsecureTransport=true (lab only); provide the kubelet CA with kubelet.caSecretName or kubelet.caConfigMapName instead" }}
{{- end -}}
{{- $credentialsSecret := include "cefiro-storage-agent.secretName" . -}}
{{- if and (hasPrefix "rook-ceph-object-user-" $credentialsSecret) (hasSuffix "-cefiro-admin" $credentialsSecret) -}}
{{ fail (printf "the credentials Secret %q looks like the Secret of a store's admin operations user (rook-ceph-object-user-<store>-<store>-cefiro-admin): the agent reads those by that rule, so its own OAuth2 credentials must not carry that name; set credentials.existingSecret to another name" $credentialsSecret) }}
{{- end -}}
{{- $chartEnv := include "cefiro-storage-agent.chartEnv" . | fromYaml -}}
{{- $retiredEnv := include "cefiro-storage-agent.retiredEnv" . | fromYaml -}}
{{- range .Values.extraEnv -}}
{{- $name := toString .name -}}
{{- if hasKey $chartEnv $name -}}
{{ fail (printf "extraEnv must not set %s: the chart sets it; %s" $name (get $chartEnv $name)) }}
{{- end -}}
{{- if hasKey $retiredEnv $name -}}
{{- $value := trim (toString (.value | default "")) -}}
{{- $harmless := and (eq $name "AGENT_K8S_NODE_STATS_ENABLED") (has $value (list "1" "t" "T" "TRUE" "true" "True")) -}}
{{- if or .valueFrom (and $value (not $harmless)) -}}
{{ fail (printf "extraEnv must not set %s: it is retired; %s" $name (get $retiredEnv $name)) }}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $warning := include "cefiro-storage-agent.memoryThresholdMb" (list . "memoryWarningThresholdMb" 70) -}}
{{- $critical := include "cefiro-storage-agent.memoryThresholdMb" (list . "memoryCriticalThresholdMb" 90) -}}
{{- $limitBytes := include "cefiro-storage-agent.memoryLimitBytes" . -}}
{{- if ne (empty $warning) (empty $critical) -}}
{{ fail "healthChecks.memoryWarningThresholdMb and memoryCriticalThresholdMb: set both, or set resources.limits.memory to derive them (70% and 90%)" }}
{{- end -}}
{{- range $key, $value := dict "memoryWarningThresholdMb" $warning "memoryCriticalThresholdMb" $critical -}}
{{- if and $value (lt (int64 $value) 1) -}}
{{ fail (printf "healthChecks.%s=%s must be at least 1 MiB: raise resources.limits.memory" $key $value) }}
{{- end -}}
{{- if and $value $limitBytes (gt (int64 $value) (div (int64 $limitBytes) 1048576)) -}}
{{ fail (printf "healthChecks.%s=%s exceeds resources.limits.memory (%d MiB): the pod is OOM-killed before the check fires; leave it empty to derive it from the limit" $key $value (div (int64 $limitBytes) 1048576)) }}
{{- end -}}
{{- end -}}
{{- if and $warning $critical (gt (int64 $warning) (int64 $critical)) -}}
{{ fail (printf "healthChecks.memoryWarningThresholdMb=%s exceeds healthChecks.memoryCriticalThresholdMb=%s (empty values are 70%% and 90%% of resources.limits.memory)" $warning $critical) }}
{{- end -}}
{{- if lt (int .Values.terminationGracePeriodSeconds) (add (int .Values.config.shutdownTimeoutSeconds) 10) -}}
{{ fail (printf "terminationGracePeriodSeconds=%v must be at least config.shutdownTimeoutSeconds (%v) + 10: the ordered shutdown, the 5s trace flush and a margin must finish before SIGKILL" .Values.terminationGracePeriodSeconds .Values.config.shutdownTimeoutSeconds) }}
{{- end -}}
{{- if not .Values.credentials.existingSecret -}}
{{- if or (not .Values.credentials.clientId) (not .Values.credentials.clientSecret) }}{{ fail "agent credentials are required: set credentials.existingSecret, or credentials.clientId + credentials.clientSecret" }}{{ end -}}
{{- end -}}
{{- if .Values.cephNamespaces.create -}}
{{- range (include "cefiro-storage-agent.createdCephNamespaces" . | fromJsonArray) -}}
{{- if eq . $.Release.Namespace -}}
{{ fail (printf "cephNamespaces.names: %s is the release namespace; the agent and its Ceph namespaces are separate (create the release namespace with --create-namespace)" .) }}
{{- end -}}
{{- if and (not $.Values.rbac.readAllSecrets) (not (has . $.Values.rbac.cephNamespaces)) -}}
{{ fail (printf "cephNamespaces.names: %s is not in rbac.cephNamespaces; add it there so the agent can read the rook-ceph-mon Secret of the Ceph cluster it will hold" .) }}
{{- end -}}
{{- end -}}
{{- end -}}
{{- include "cefiro-storage-agent.validateKubelet" . -}}
{{- end -}}
