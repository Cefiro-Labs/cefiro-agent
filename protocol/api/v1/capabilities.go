package v1

// CapabilityMonitorDisruptionGuard pins Rook monitor disruptions to live identity and quorum.
const CapabilityMonitorDisruptionGuard = "monitor-disruption-guard-v1"

// CapabilityCreateOnly guarantees Kubernetes Create with no upsert fallback.
const CapabilityCreateOnly = "create-only-v1"

// CapabilityDeleteIfUID guarantees atomic Kubernetes identity preconditions.
const CapabilityDeleteIfUID = "delete-if-uid-v1"

// CapabilityPersistentVolumeDeleteIfUID means the agent's write scope admits
// a PersistentVolume delete pinned to a UID (delete_resource_if_uid_request).
// An agent with only delete-if-uid-v1 refuses one as outside its scope, so
// the API deletes a PersistentVolume by name for it
// (docs/specs/kubernetes-writes.md, criterion 62).
const CapabilityPersistentVolumeDeleteIfUID = "pv-delete-if-uid-v1"

// CapabilityNamespaceOptions supports bounded live namespace identity queries.
const CapabilityNamespaceOptions = "namespace-options-v1"

// CapabilityVolumeReclaimPolicy reads only a reviewed claim and its bound PV.
const CapabilityVolumeReclaimPolicy = "volume-reclaim-policy-v1"

// CapabilityLogsSinceTime means get_logs_request honours since_time, so the
// pod log stream can ask only for lines newer than the last one it read.
const CapabilityLogsSinceTime = "logs-since-time-v1"

// CapabilityOperatorInstallRBACMissing is a NEGATIVE capability: the agent
// reports it only when a SelfSubjectAccessReview definitively denies part of
// the operator-install RBAC (the cefiro-storage-agent chart's
// rbac.operatorInstall.enabled=false). Older agents never report it, so its
// absence keeps the historical behavior of attempting the install.
const CapabilityOperatorInstallRBACMissing = "operator-install-rbac-missing-v1"

// CapabilityGenericWritesV2 means the agent runs every Kubernetes write
// expressed as a generic payload (WriteOrigin, create_only, expected_uid):
// a FEATURE-origin write is bounded by the same scope as the legacy payload
// it replaces. The agent advertises it on CommandStream
// (agentwire.CommandCapabilitiesHeader) and in CapabilitiesResponse; the API
// sends generic payloads for its own features only on a stream that did.
const CapabilityGenericWritesV2 = "generic-writes-v2"

// CapabilityObjectStorage means the agent scans CephObjectStore,
// ObjectBucketClaim and ObjectBucket and its write scope admits the first and
// the second in the create, patch and guarded delete payloads, with the host
// access rule for CephObjectStore (docs/specs/object-storage.md, criterion 8).
// The agent advertises it on CommandStream (agentwire.CommandCapabilitiesHeader),
// which the API's agent manager keeps for the lists' per-agent support signal,
// and in CapabilitiesResponse, which the PATCH, DELETE and wizard gates probe.
const CapabilityObjectStorage = "object-storage-v1"

// CapabilityObjectStorageV2 means the agent's full scan lists the thirteen wave
// 2a object storage kinds (the Rook users, topics, notifications, multisite
// kinds, accounts and COSI driver, and the five objectstorage.k8s.io kinds)
// and reports the manager's service dump. It is tied to no write
// (docs/specs/object-storage.md, criterion 140).
const CapabilityObjectStorageV2 = "object-storage-v2"

// CapabilityObjectStorageV3 means the agent's write scope admits CephObjectStoreUser,
// CephBucketTopic and CephBucketNotification in the create, patch and guarded delete
// payloads, refuses a CephBucketTopic write whose endpoint URI carries userinfo, and runs
// the wave 2a scan (object-storage-v2). The three identity PATCH/DELETE pairs, the store
// configuration PATCH and the three identity wizards probe it; the wave 1 rows and wizards
// keep object-storage-v1 (docs/specs/object-storage.md, criterion 175).
const CapabilityObjectStorageV3 = "object-storage-v3"

// CapabilityRGWAdminOps means the agent runs the rgw_* operations of
// cephadmin.Operations through its RGW Admin Ops executor, reads the admin Secret
// of the target store under resourcepolicy.CanReadAdminOpsSecret, and names its
// namespace in CapabilitiesResponse.agent_namespace. It is advertised only when
// the chart value objectStorage.adminOps.enabled is on
// (docs/specs/rgw-admin-operations.md, criteria 4 and 5).
const CapabilityRGWAdminOps = "rgw-admin-ops-v1"

// CapabilityObjectStorageV4 means the agent's write scope admits, in its own
// namespace, the admin operations user's exact create and its guarded delete, and
// binds a CephObjectStore patch of spec.allowUsersInNamespaces and of the
// cefiro.io/admin-operations-user annotation to the bootstrap's forms, whatever
// objectStorage.adminOps.enabled says (docs/specs/object-storage.md, D73).
const CapabilityObjectStorageV4 = "object-storage-v4"

// CapabilityObjectStorageV5 means the agent's write scope admits CephObjectRealm,
// CephObjectZoneGroup and CephObjectZone in the create, patch and guarded delete
// payloads, supports the zone grant and runs rgw_multisite_get (which still needs
// rgw-admin-ops-v1). It is advertised whatever objectStorage.adminOps.enabled
// says (docs/specs/object-storage.md, criterion 363 and D113).
const CapabilityObjectStorageV5 = "object-storage-v5"

// CapabilityObjectStorageV6 means the agent runs rgw_bucket_stats and
// rgw_bucket_traffic (which still need rgw-admin-ops-v1) and its write scope
// supports the admin user's buckets read and usage read grants next to zone read, and the user's create holding
// all three. It is advertised whatever objectStorage.adminOps.enabled says
// (docs/specs/object-storage.md, D117 and D118).
const CapabilityObjectStorageV6 = "object-storage-v6"

// CapabilityObjectStorageV7 means the agent runs rgw_bucket_list,
// rgw_bucket_ratelimit_get, rgw_bucket_quota_set, rgw_bucket_ratelimit_set,
// rgw_bucket_link and rgw_bucket_remove (which still need rgw-admin-ops-v1),
// and supports the admin user's buckets read and write and ratelimit read and write grants
// next to the v6 reads, and the user's create holding them. It is advertised
// whatever objectStorage.adminOps.enabled says (docs/specs/object-buckets.md,
// D2 and criterion 26).
const CapabilityObjectStorageV7 = "object-storage-v7"

// CapabilityObjectStorageV8 means the agent's rgw_bucket_remove reads the bucket once more when the gateway gives no
// outcome (the result's `after`) and bounds a purge by bytes as well as by objects. The API sends a purge only to an
// agent that advertises it (docs/specs/object-buckets.md, D4).
const CapabilityObjectStorageV8 = "object-storage-v8"

// CapabilityGuardedAdminCaps is required alongside the wave capability for a direct
// admin grants update. The API supplies the selected user's UID and resourceVersion;
// an agent advertising this bit refuses unguarded patches from an earlier API.
const CapabilityGuardedAdminCaps = "guarded-admin-caps-v1"

// AdminCapsPreconditionCode identifies an explicit Kubernetes rejection of the guarded RGW user.
const AdminCapsPreconditionCode = "ADMIN_CAPS_PRECONDITION_FAILED"

// CapabilityCephPartitionsV1 means the agent's full scan lists
// CephBlockPoolRadosNamespace, CephFilesystemSubVolumeGroup and CephClient; its
// Ceph collection reports ceph_rbd_namespaces and ceph_fs_subvolume_groups and
// walks every RBD namespace; its write scope admits RADOS namespaces and
// subvolume groups in the create, patch and guarded delete payloads; and it
// refuses rook.io/force-deletion on every ceph.rook.io payload
// (docs/specs/rados-namespaces-and-subvolume-groups.md, criterion 10).
const CapabilityCephPartitionsV1 = "ceph-partitions-v1"

// CapabilityClusterRetirement means the agent's write scope admits the
// retirement finalizer patch and its dispatcher runs it only behind the live
// gate that proves the Ceph cluster dead (docs/specs/cluster-retirement.md,
// criterion 15). The API retires no cluster through an agent without it.
const CapabilityClusterRetirement = "cluster-retirement-v1"

// CapabilityClusterRetirementV2 means the agent also runs the retirement's
// cleanup objects behind the same live gate: the release of Rook's
// disaster-protection finalizer from the monitors' ConfigMap and Secret, the
// guarded delete of the ceph-csi-operator CephConnection and ClientProfiles of
// the cluster, and the metadata-only probe of the monitors' Secret
// (docs/specs/cluster-retirement.md, criterion 25). Without it the plan leaves
// those objects, as before.
const CapabilityClusterRetirementV2 = "cluster-retirement-v2"
