// Package failover is the contract of mirroring failover and failback
// (docs/specs/mirroring-failover.md): the capability, the actions of
// mirror_failover_request with their input and result, the names, labels and
// annotations Cefiro gives what it writes, the recovery record a replication
// carries, the bounds, and the group, plan and run domain the API derives from
// stored rows (group.go, plan.go, run.go).
package failover

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	// Protocol is the version of Input, Result and RecoveryRecord.
	Protocol = 1

	// Capability is advertised by an agent whose chart value
	// mirroring.failover.enabled rendered the ClusterRole rule its executor
	// needs, that scans the five kinds of criterion 1 and wires the command
	// (criterion 2).
	Capability = "rbd-mirror-failover-v1"

	// CapabilityClassHash is advertised, with Capability, by an agent whose protect takes the hashed replication
	// class name ClassName gives (criterion 17). An agent built before it validates the class as LegacyClassName
	// and refuses any other, so the API sends the hashed name only when both clusters' agents advertise it.
	CapabilityClassHash = "rbd-mirror-failover-class-hash-v1"
)

// Bounds (Completeness checklist, Limits; first values, Open decisions).
const (
	MaxClaims = 100
	// WaitLimit bounds every wait of a run (criteria 21, 24).
	WaitLimit = 30 * time.Minute
	// DisconnectedForFailover is how long the active side's agent must be
	// disconnected before a failover is offered (criterion 25).
	DisconnectedForFailover = 5 * time.Minute
	// RunPoll is how often the group dialog reads an open run (criterion 43).
	RunPoll = 6 * time.Second
	// MaxConsumers bounds the consumers one consumers answer lists.
	MaxConsumers = 500
	// MaxStatementBytes bounds the typed statement of D7.
	MaxStatementBytes = 512
)

// Actions of MirrorFailoverRequest. Consumers and ImageState are Reads that
// need edit; every other action is a Kubernetes mutation (criterion 35).
const (
	ActionConsumers     = "consumers"
	ActionImageState    = "image_state"
	ActionProtect       = "protect"
	ActionUnprotect     = "unprotect"
	ActionSetState      = "set_state"
	ActionRecoverClaims = "recover_claims"
	ActionFence         = "fence"
	ActionUnfence       = "unfence"
)

// Actions is every action of the command.
var Actions = []string{ActionConsumers, ActionImageState, ActionProtect, ActionUnprotect, ActionSetState,
	ActionRecoverClaims, ActionFence, ActionUnfence}

// KnownAction reports whether an action is one of Actions.
func KnownAction(action string) bool { return slices.Contains(Actions, action) }

// IsMutation reports whether an action writes to Kubernetes. An unknown action
// is a mutation, so a classifier that forgets one fails closed.
func IsMutation(action string) bool {
	return action != ActionConsumers && action != ActionImageState
}

// Replication states, the values of a VolumeReplication's
// spec.replicationState.
const (
	StatePrimary   = "primary"
	StateSecondary = "secondary"
	StateResync    = "resync"
)

// The CSI-Addons and ceph-csi-operator API the agent reads and writes.
const (
	ReplicationGroup                = "replication.storage.openshift.io"
	ReplicationVersion              = "v1alpha1"
	VolumeReplicationKind           = "VolumeReplication"
	VolumeReplicationResource       = "volumereplications"
	VolumeReplicationClassKind      = "VolumeReplicationClass"
	VolumeReplicationClassResource  = "volumereplicationclasses"
	CSIAddonsGroup                  = "csiaddons.openshift.io"
	CSIAddonsVersion                = "v1alpha1"
	NetworkFenceKind                = "NetworkFence"
	NetworkFenceResource            = "networkfences"
	NetworkFenceClassKind           = "NetworkFenceClass"
	NetworkFenceClassResource       = "networkfenceclasses"
	CSIAddonsNodeKind               = "CSIAddonsNode"
	CSIAddonsNodeResource           = "csiaddonsnodes"
	ClientProfileMappingGroup       = "csi.ceph.io"
	ClientProfileMappingVersion     = "v1"
	ClientProfileMappingKind        = "ClientProfileMapping"
	ClientProfileMappingResource    = "clientprofilemappings"
	FenceStateFenced                = "Fenced"
	FenceStateUnfenced              = "Unfenced"
	ReplicationConditionCompleted   = "Completed"
	ReplicationConditionDegraded    = "Degraded"
	ReplicationConditionResyncing   = "Resyncing"
	ReplicationConditionValidated   = "Validated"
	ReplicationStatusPrimary        = "Primary"
	ReplicationStatusSecondary      = "Secondary"
	ReplicationStatusUnknown        = "Unknown"
	CSIAddonsNodeConnected          = "Connected"
	ReplicationParamMirroringMode   = "mirroringMode"
	ReplicationParamInterval        = "schedulingInterval"
	ReplicationParamSecretName      = "replication.storage.openshift.io/replication-secret-name"
	ReplicationParamSecretNamespace = "replication.storage.openshift.io/replication-secret-namespace"
	MirroringModeSnapshot           = "snapshot"
	MirroringModeJournal            = "journal"
)

// Labels and annotations Cefiro gives the objects it writes (Flow).
const (
	ManagedByLabel = "app.kubernetes.io/managed-by"
	ManagedByValue = "cefiro"
	// GroupLabel names the group of a replication, a recovered claim and its
	// PersistentVolume, a mapping and a fence: GroupValue of the home and the
	// peer, the same on both sides.
	GroupLabel = "mirroring.cefiro.io/group"
	// RunLabel names, on a fence, the run that made it.
	RunLabel = "mirroring.cefiro.io/run"
	// RecoveryAnnotation holds, on a replication, the RecoveryRecord of its
	// claim's PersistentVolume as JSON (D5).
	RecoveryAnnotation = "mirroring.cefiro.io/recovery"
	// RecoveredFromAnnotation holds, on a PersistentVolume and a claim that
	// Cefiro recovered, the volume handle of the image they bind to.
	RecoveredFromAnnotation = "mirroring.cefiro.io/recovered-from"
)

// CefiroLabels are the labels of an object of the group.
func CefiroLabels(group string) map[string]string {
	return map[string]string{ManagedByLabel: ManagedByValue, GroupLabel: group}
}

// HasCefiroLabels reports whether labels carry Cefiro's labels for the group.
func HasCefiroLabels(labels map[string]string, group string) bool {
	return labels[ManagedByLabel] == ManagedByValue && group != "" && labels[GroupLabel] == group
}

var fsidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// ValidFSID reports whether s is a canonical lower-case Ceph FSID.
func ValidFSID(s string) bool { return fsidPattern.MatchString(s) }

// GroupValue is the group label of a home and a peer: the first 8 hex digits
// of each FSID, lower case, joined by a dash. Empty when either is not an FSID.
func GroupValue(homeFSID, peerFSID string) string {
	if !ValidFSID(homeFSID) || !ValidFSID(peerFSID) {
		return ""
	}
	return homeFSID[:8] + "-" + peerFSID[:8]
}

var groupPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{8}$`)

// ValidGroup reports whether s has the shape of a GroupValue.
func ValidGroup(s string) bool { return groupPattern.MatchString(s) }

// GroupSides splits a group value into its home and peer prefixes.
func GroupSides(group string) (home, peer string, ok bool) {
	if !ValidGroup(group) {
		return "", "", false
	}
	return group[:8], group[9:], true
}

// FenceName is the name of the fence a run makes: cefiro-fence- and the first
// 8 hex digits of the run ID.
func FenceName(runID string) string {
	id := strings.ReplaceAll(strings.ToLower(runID), "-", "")
	if len(id) < 8 {
		return ""
	}
	return "cefiro-fence-" + id[:8]
}

// MappingName is the name of the ClientProfileMapping protect writes on both
// sides of a group.
func MappingName(group string) string { return "cefiro-" + group }

// Intervals are the replication intervals protect offers, in the notation of a
// replication class's schedulingInterval (criterion 17).
var Intervals = []string{"5m", "10m", "15m", "30m", "1h", "2h", "3h", "6h", "12h", "1d"}

// DefaultInterval is the interval the dialog chooses first.
const DefaultInterval = "1h"

// ValidInterval reports whether an interval is one of Intervals.
func ValidInterval(interval string) bool { return slices.Contains(Intervals, interval) }

// SecretRef is the replication secret a replication class names, by namespace and name.
type SecretRef struct{ Namespace, Name string }

// ClassName is the replication class protect gives a group: cefiro-rbd-<interval>-<hash>, where hash is the first
// 8 hex digits of the SHA-256 of the mirroring mode and of the replication secrets of both clusters, sorted so that
// both clusters name it alike (criterion 17). Two groups that share an interval and differ in a secret or the mode
// get different classes.
func ClassName(interval, mode string, secrets ...SecretRef) string {
	refs := make([]string, 0, len(secrets))
	for _, s := range secrets {
		refs = append(refs, s.Namespace+"/"+s.Name)
	}
	slices.Sort(refs)
	h := sha256.Sum256([]byte(mode + "\n" + strings.Join(refs, "\n")))
	return LegacyClassName(interval) + "-" + hex.EncodeToString(h[:4])
}

// LegacyClassName is the replication class an earlier build gave every group of an interval: cefiro-rbd-<interval>.
// A group protected under it keeps it: Cefiro reads it and never renames or deletes it.
func LegacyClassName(interval string) string { return "cefiro-rbd-" + interval }

// ValidClassName reports whether name is a replication class protect may name for interval: the name ClassName
// gives, or the legacy one.
func ValidClassName(name, interval string) bool {
	if name == LegacyClassName(interval) {
		return true
	}
	suffix, ok := strings.CutPrefix(name, LegacyClassName(interval)+"-")
	return ok && classHashPattern.MatchString(suffix)
}

var classHashPattern = regexp.MustCompile(`^[0-9a-f]{8}$`)

// RecoveryRecord is what claim recovery needs of a claim's PersistentVolume.
// Protect writes it, from the live PersistentVolume, as the RecoveryAnnotation
// of the claim's replication, so the API stores it with the replication; the
// API stores no PersistentVolume (D5). It holds no Secret and no secret
// reference: the recovering side takes those from its own StorageClass.
type RecoveryRecord struct {
	Protocol         int               `json:"protocol"`
	PersistentVolume string            `json:"persistent_volume"`
	Driver           string            `json:"driver"`
	VolumeHandle     string            `json:"volume_handle"`
	VolumeAttributes map[string]string `json:"volume_attributes"`
	FSType           string            `json:"fs_type,omitempty"`
	VolumeMode       string            `json:"volume_mode,omitempty"`
	AccessModes      []string          `json:"access_modes"`
	Capacity         string            `json:"capacity"`
	StorageClass     string            `json:"storage_class"`
	MountOptions     []string          `json:"mount_options,omitempty"`
	// Pool, RadosNamespace, Image and ClusterID repeat the volume attributes
	// pool, radosNamespace, imageName and clusterID.
	Pool           string `json:"pool"`
	RadosNamespace string `json:"rados_namespace,omitempty"`
	Image          string `json:"image"`
	ClusterID      string `json:"cluster_id"`
}

// MaxRecoveryBytes bounds a recovery record's JSON.
const MaxRecoveryBytes = 8192

var (
	k8sName     = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$`)
	uuidSuffix  = regexp.MustCompile(`([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$`)
	attrPattern = regexp.MustCompile(`^[A-Za-z0-9./_-]{1,253}$`)
)

// ValidName reports whether s is a Kubernetes object name (DNS subdomain).
func ValidName(s string) bool { return len(s) <= 253 && k8sName.MatchString(s) }

// rbdDriverName is Ceph-CSI's canonical RBD driver name; Rook prefixes it with the operator's namespace
// ("rook-ceph.rbd.csi.ceph.com") unless the Driver leaves the prefix empty.
const rbdDriverName = "rbd.csi.ceph.com"

// IsRBDDriver reports whether a CSI driver name is a Ceph-CSI RBD driver: the canonical name or one prefixed
// with a namespace and a dot. A name that merely ends in the same letters ("foorbd.csi.ceph.com") is not one.
// Every place that decides whether a volume, a class or a replication belongs to an RBD driver uses this one
// function (the API's failover and mirroring code and the agent's failover scope and writes).
func IsRBDDriver(driver string) bool {
	return driver == rbdDriverName || strings.HasSuffix(driver, "."+rbdDriverName)
}

// HandleNamesImage reports whether a Ceph-CSI RBD volume handle names the
// image: the handle ends with a UUID and the image's name ends with the same
// UUID (Ceph-CSI names an image <prefix><uuid>, csi-vol- by default).
func HandleNamesImage(handle, image string) bool {
	m := uuidSuffix.FindStringSubmatch(handle)
	if m == nil || image == "" {
		return false
	}
	return strings.HasSuffix(image, m[1]) && len(image) > len(m[1])
}

// Validate checks a record before it is written or used: every field a
// recovery needs, an RBD driver, a handle naming the image, attributes that
// repeat the image, pool and cluster ID, and the size bound.
func (r RecoveryRecord) Validate() error {
	switch {
	case r.Protocol != Protocol:
		return errors.New("unsupported recovery record protocol")
	case !ValidName(r.PersistentVolume):
		return errors.New("the record's PersistentVolume name is invalid")
	case !IsRBDDriver(r.Driver):
		return errors.New("the record's driver is not a Ceph-CSI RBD driver")
	case !HandleNamesImage(r.VolumeHandle, r.Image):
		return errors.New("the record's volume handle does not name its image")
	case r.Pool == "" || r.ClusterID == "" || r.Capacity == "" || r.StorageClass == "" || len(r.AccessModes) == 0:
		return errors.New("the record lacks its pool, cluster ID, capacity, StorageClass or access modes")
	case r.VolumeAttributes["imageName"] != r.Image || r.VolumeAttributes["pool"] != r.Pool || r.VolumeAttributes["clusterID"] != r.ClusterID:
		return errors.New("the record's volume attributes do not repeat its image, pool and cluster ID")
	}
	for k, v := range r.VolumeAttributes {
		if !attrPattern.MatchString(k) || len(v) > 1024 {
			return errors.New("the record holds an invalid volume attribute")
		}
	}
	data, err := json.Marshal(r)
	if err != nil || len(data) > MaxRecoveryBytes {
		return errors.New("the recovery record is too large")
	}
	return nil
}

// Encode is the record as its annotation value.
func (r RecoveryRecord) Encode() (string, error) {
	if err := r.Validate(); err != nil {
		return "", err
	}
	data, err := json.Marshal(r)
	return string(data), err
}

// ParseRecovery reads and validates an annotation value.
func ParseRecovery(annotation string) (RecoveryRecord, error) {
	var r RecoveryRecord
	if len(annotation) > MaxRecoveryBytes {
		return r, errors.New("the recovery record is too large")
	}
	if err := json.Unmarshal([]byte(annotation), &r); err != nil {
		return RecoveryRecord{}, errors.New("the recovery record is not valid JSON")
	}
	if err := r.Validate(); err != nil {
		return RecoveryRecord{}, err
	}
	return r, nil
}

// Input is the json_input of a request.
type Input struct {
	Protocol int          `json:"protocol"`
	Claims   []ClaimInput `json:"claims,omitempty"`
	// Class and Mapping are protect's: the replication class and the
	// ClientProfileMapping of this side, each created when missing. A protect
	// without claims prepares the side and creates no replication.
	Class   *ClassInput   `json:"class,omitempty"`
	Mapping *MappingInput `json:"mapping,omitempty"`
	// State is set_state's target. Force is set only by a failover run that
	// carries its approval: the agent then skips the demotion check of
	// criterion 22 (D6).
	State string `json:"state,omitempty"`
	Force bool   `json:"force,omitempty"`
	// Restore marks the promote of an abort (criterion 24): the local image
	// was demoted by the run, and the agent refuses it, before any write, when
	// the mirror status shows the peer's image primary.
	Restore bool `json:"restore,omitempty"`
	// Fence names unfence's fence by name and UID; fence takes its name from
	// FenceName(run ID) and reads its nodes live.
	FenceName string `json:"fence_name,omitempty"`
	FenceUID  string `json:"fence_uid,omitempty"`
	// DryRun makes recover_claims check everything it would check and write
	// nothing (the relocate's check before its first write, Flow).
	DryRun bool `json:"dry_run,omitempty"`
}

// ClaimInput is one claim of a request, in the request's namespace.
type ClaimInput struct {
	// Name is the claim's name, which is also its replication's.
	Name string `json:"name"`
	// ClaimUID is the stored claim's UID on this side, when it exists here.
	ClaimUID string `json:"claim_uid,omitempty"`
	// ReplicationUID is the stored replication's UID, for unprotect and for a
	// set_state of an existing replication.
	ReplicationUID string `json:"replication_uid,omitempty"`
	// Recovery is the claim's record: image_state reads its pool and image,
	// set_state with Create writes it on the replication it creates, and
	// recover_claims creates the PersistentVolume from it.
	Recovery *RecoveryRecord `json:"recovery,omitempty"`
	// Spec is recover_claims's: the stored claim's spec.
	Spec *ClaimSpec `json:"spec,omitempty"`
	// Create lets set_state create the replication when it does not exist.
	Create bool `json:"create,omitempty"`
	// Class is the replication class of a replication set_state creates.
	Class string `json:"class,omitempty"`
	// Demotion names the demotion of the claim's image on the side that gave
	// it up, as that side's agent read it (criterion 21). image_state and a
	// promote that is not forced carry it to the standby, whose proof of a
	// received demotion is the copy of that one snapshot (criterion 22). Nil
	// for a journal-mode image and for a source agent that reports no mirror
	// snapshot; an agent older than the field ignores it.
	Demotion *DemotionRef `json:"demotion,omitempty"`
}

// DemotionRef names one demotion of an image: the mirror UUID of the pool it
// was demoted in and the ID of the mirror snapshot the demotion made there.
// The copy of it on the other side names both (librbd's primary_mirror_uuid
// and primary_snap_id of a non-primary mirror snapshot).
type DemotionRef struct {
	MirrorUUID string `json:"mirror_uuid"`
	SnapID     uint64 `json:"snap_id"`
}

// mirrorUUIDLen is the length of a pool's mirror UUID as Ceph prints it.
const mirrorUUIDLen = 36

// Valid says the reference names a pool, by a mirror UUID in the canonical
// form librbd generates, and a snapshot. A value in any other form (one that
// still carries a C terminator, say) names nothing: the standby's copy names
// the pool in that form, so it could never match it.
func (d DemotionRef) Valid() bool {
	return CanonicalMirrorUUID(d.MirrorUUID) && d.SnapID != 0
}

// CanonicalMirrorUUID says s is a mirror UUID as librbd generates and prints
// it: 36 characters, hexadecimal digits in groups of 8, 4, 4, 4 and 12 joined
// by hyphens.
func CanonicalMirrorUUID(s string) bool {
	if len(s) != mirrorUUIDLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !isHexDigit(c) {
				return false
			}
		}
	}
	return true
}

func isHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// mirrorUUIDTerminator is the one byte an agent built on go-ceph v0.41.0 left
// at the end of a pool's mirror UUID: the binding slices librbd's buffer by a
// size that counts the C string's terminating NUL.
const mirrorUUIDTerminator = "\x00"

// TrimMirrorUUIDs drops that terminator from the mirror UUIDs of an answer's
// image reads, as the answer is decoded. It drops exactly one trailing NUL and
// nothing else: that byte is never part of a UUID librbd generates, and the
// standby's copy of a demotion names the pool without it, so the value it
// leaves is the very one CopyOf compares with, and an answer of an older
// agent proves a demotion as a newer agent's does. Any other value is left as
// it came (a NUL elsewhere, two of them, a wrong length), and Valid refuses to
// name a demotion by it.
func (r *Result) TrimMirrorUUIDs() {
	if r == nil {
		return
	}
	for i := range r.Images {
		im := &r.Images[i]
		im.MirrorUUID = strings.TrimSuffix(im.MirrorUUID, mirrorUUIDTerminator)
		if im.MirrorSnapshot != nil {
			im.MirrorSnapshot.PrimaryMirrorUUID = strings.TrimSuffix(im.MirrorSnapshot.PrimaryMirrorUUID, mirrorUUIDTerminator)
		}
	}
}

// ClaimSpec is what a recovered claim keeps of the stored one.
type ClaimSpec struct {
	AccessModes  []string          `json:"access_modes"`
	Storage      string            `json:"storage"`
	StorageClass string            `json:"storage_class"`
	VolumeMode   string            `json:"volume_mode,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`
}

// ClassInput is the replication class protect creates when none of its name
// exists. Provisioner and the secret are those of the side's StorageClass of
// the group's claims.
type ClassInput struct {
	Name            string `json:"name"`
	Interval        string `json:"interval"`
	Provisioner     string `json:"provisioner"`
	SecretName      string `json:"secret_name"`
	SecretNamespace string `json:"secret_namespace"`
}

// MappingInput is the ClientProfileMapping protect writes on a side: this
// side's client profile and pool IDs first, the other side's second.
type MappingInput struct {
	Name                string   `json:"name"`
	Namespace           string   `json:"namespace"`
	LocalClientProfile  string   `json:"local_client_profile"`
	RemoteClientProfile string   `json:"remote_client_profile"`
	PoolIDs             [][2]int `json:"pool_ids"`
}

// Result is the json_output of a response.
type Result struct {
	Protocol int    `json:"protocol"`
	Action   string `json:"action"`
	RunID    string `json:"run_id,omitempty"`
	// Code is a refusal code (the response's not_started is set) or a failure
	// code; empty on success.
	Code      string        `json:"code,omitempty"`
	Message   string        `json:"message,omitempty"`
	Claims    []ClaimResult `json:"claims,omitempty"`
	Consumers []Consumer    `json:"consumers,omitempty"`
	Images    []ImageState  `json:"images,omitempty"`
	Fence     *FenceResult  `json:"fence,omitempty"`
	// Prepared names what protect created or found on the side.
	Prepared []string `json:"prepared,omitempty"`
}

// Outcomes of one claim in a Result.
const (
	OutcomeCreated   = "created"
	OutcomeExists    = "exists"
	OutcomePatched   = "patched"
	OutcomeUnchanged = "unchanged"
	OutcomeDeleted   = "deleted"
	OutcomeAbsent    = "absent"
	OutcomeRefused   = "refused"
	OutcomeFailed    = "failed"
	// OutcomeWouldCreate is a dry run's answer for a claim it would recover.
	OutcomeWouldCreate = "would_create"
)

// ClaimResult is one claim's outcome.
type ClaimResult struct {
	Name           string `json:"name"`
	Outcome        string `json:"outcome"`
	ReplicationUID string `json:"replication_uid,omitempty"`
	VolumeUID      string `json:"volume_uid,omitempty"`
	ClaimUID       string `json:"claim_uid,omitempty"`
	Code           string `json:"code,omitempty"`
	Message        string `json:"message,omitempty"`
}

// Consumer kinds.
const (
	ConsumerPod    = "pod"
	ConsumerClient = "client"
)

// Consumer is a Pod that mounts a claim of the group, or a client that has a
// claim's image open (a watcher that is not the rbd-mirror daemon's or the
// manager's).
type Consumer struct {
	Claim   string `json:"claim"`
	Kind    string `json:"kind"`
	Name    string `json:"name"`
	Node    string `json:"node,omitempty"`
	Address string `json:"address,omitempty"`
}

// ImageState is the live librbd read of one claim's image on this side.
type ImageState struct {
	Claim            string `json:"claim"`
	Pool             string `json:"pool"`
	RadosNamespace   string `json:"rados_namespace,omitempty"`
	Image            string `json:"image"`
	Exists           bool   `json:"exists"`
	Mirrored         bool   `json:"mirrored"`
	Primary          bool   `json:"primary"`
	GlobalID         string `json:"global_id,omitempty"`
	LocalState       string `json:"local_state,omitempty"`
	LocalDescription string `json:"local_description,omitempty"`
	// DemotionReceived says the image is non-primary here and the demotion
	// the request named for the claim has reached it (criterion 22): the
	// agent reads it from the image's newest mirror snapshot, so it does not
	// expire as the status text does.
	DemotionReceived bool       `json:"demotion_received"`
	LastUpdate       *time.Time `json:"last_update,omitempty"`
	// DemotionDetail says what the read showed when the demotion is not
	// received, for the run's wait message.
	DemotionDetail string `json:"demotion_detail,omitempty"`
	// MirrorMode is the image's mirroring mode, snapshot or journal. An agent
	// older than the field omits it, with the three fields below.
	MirrorMode string `json:"mirror_mode,omitempty"`
	// MirrorUUID is the mirror UUID of this side's pool.
	MirrorUUID string `json:"mirror_uuid,omitempty"`
	// MirrorSnapshot is the newest mirror snapshot of an image that is not
	// primary here; nil when it has none or it could not be read.
	MirrorSnapshot *MirrorSnapshotState `json:"mirror_snapshot,omitempty"`
}

// Mirroring modes of an image, as rbd names them.
const (
	MirrorModeSnapshot = "snapshot"
	MirrorModeJournal  = "journal"
)

// States of a mirror snapshot (librbd's rbd_snap_mirror_state_t).
const (
	MirrorSnapshotPrimary           = "primary"
	MirrorSnapshotPrimaryDemoted    = "primary_demoted"
	MirrorSnapshotNonPrimary        = "non_primary"
	MirrorSnapshotNonPrimaryDemoted = "non_primary_demoted"
)

// MirrorSnapshotState is an image's newest snapshot in the mirror namespace.
// PrimaryMirrorUUID and PrimarySnapID are a non-primary snapshot's: the pool
// and the snapshot it is the copy of.
type MirrorSnapshotState struct {
	ID                uint64 `json:"id"`
	State             string `json:"state"`
	Complete          bool   `json:"complete"`
	PrimaryMirrorUUID string `json:"primary_mirror_uuid,omitempty"`
	PrimarySnapID     uint64 `json:"primary_snap_id,omitempty"`
}

// OwnDemotion is the demotion an image's read names when the image was
// demoted on this side and nothing has happened to it since: it is not
// primary and its newest mirror snapshot is its own demotion. ok is false
// for any other read, and for one whose pool's mirror UUID is not in the
// canonical 36-character form (Valid).
func (im ImageState) OwnDemotion() (ref DemotionRef, ok bool) {
	if !im.demotedHere() {
		return DemotionRef{}, false
	}
	ref = DemotionRef{MirrorUUID: im.MirrorUUID, SnapID: im.MirrorSnapshot.ID}
	return ref, ref.Valid()
}

// UnnamedDemotion says the read shows the image demoted on this side, its
// newest mirror snapshot its own demotion, and still names no demotion
// because the agent reported a pool mirror UUID that is not a canonical one:
// what a run's stop says instead of "not demoted". A read with no mirror UUID
// at all is not one: it names no pool, as before.
func (im ImageState) UnnamedDemotion() bool {
	return im.demotedHere() && im.MirrorSnapshot.ID != 0 && im.MirrorUUID != "" && !CanonicalMirrorUUID(im.MirrorUUID)
}

// demotedHere says the read shows a snapshot-mode image not primary here whose
// newest mirror snapshot is its own demotion.
func (im ImageState) demotedHere() bool {
	return im.Exists && im.Mirrored && !im.Primary && im.MirrorMode == MirrorModeSnapshot && im.MirrorSnapshot != nil &&
		im.MirrorSnapshot.State == MirrorSnapshotPrimaryDemoted
}

// CopyOf says a mirror snapshot is the fully copied copy of the named
// demotion: the one proof of a received demotion in snapshot mode (criterion
// 22), for the agent's guard and for the run's own check of the read.
func (s *MirrorSnapshotState) CopyOf(ref *DemotionRef) bool {
	return s != nil && ref != nil && ref.Valid() && s.State == MirrorSnapshotNonPrimaryDemoted && s.Complete &&
		s.PrimaryMirrorUUID == ref.MirrorUUID && s.PrimarySnapID == ref.SnapID
}

// FenceResult is what fence and unfence did.
type FenceResult struct {
	Name  string   `json:"name"`
	UID   string   `json:"uid,omitempty"`
	CIDRs []string `json:"cidrs,omitempty"`
	Nodes []string `json:"nodes,omitempty"`
	// Result is the fence's status.result, Succeeded once applied.
	Result string `json:"result,omitempty"`
	// Confirmed records that Succeeded applied to the original Fenced specification.
	Confirmed bool `json:"confirmed,omitempty"`
}

// Refusal and failure codes of a Result. A refusal before any write sets the
// response's not_started.
const (
	CodeInvalidRequest    = "invalid_request"
	CodeNotConfigured     = "not_configured"
	CodeFSIDMismatch      = "fsid_mismatch"
	CodeClusterMismatch   = "cluster_mismatch"
	CodeNotCefiro         = "not_cefiro"
	CodeUIDMismatch       = "uid_mismatch"
	CodePeerStillPrimary  = "peer_still_primary"
	CodeImagePrimary      = "image_primary"
	CodeHandleMismatch    = "handle_mismatch"
	CodeDriverNotOwn      = "driver_not_own"
	CodeClaimConflict     = "claim_conflict"
	CodeNamespaceMissing  = "namespace_missing"
	CodeClassMissing      = "class_missing"
	CodeForbiddenNode     = "fence_forbidden_node"
	CodeHostNetwork       = "host_network"
	CodeNoConsumerNodes   = "no_consumer_nodes"
	CodeTooManyClaims     = "too_many_claims"
	CodeKindNotInstalled  = "kind_not_installed"
	CodeConflict          = "conflict"
	CodeKubernetesFailure = "kubernetes_failure"
	CodeCephFailure       = "ceph_failure"
)

// ValidateInput checks the fields every action needs and the action's own
// bounds; it is the agent's first check and the API's last before a send.
func ValidateInput(action string, in Input) error {
	if !KnownAction(action) {
		return errors.New("unknown mirror failover action")
	}
	if in.Protocol != Protocol {
		return errors.New("unsupported failover input protocol")
	}
	if len(in.Claims) > MaxClaims {
		return errors.New("a request names at most 100 claims")
	}
	if err := validateClaimInputs(in.Claims); err != nil {
		return err
	}
	if err := validateActionInput(action, in); err != nil {
		return err
	}
	if (action == ActionConsumers || action == ActionUnprotect || action == ActionSetState || action == ActionRecoverClaims ||
		action == ActionImageState || action == ActionFence) && len(in.Claims) == 0 {
		return errors.New("the action needs at least one claim")
	}
	return nil
}

// validateClaimInputs checks the claims of an input: valid, unique names (a PVC
// name is a DNS subdomain of up to 253 characters, which ValidName bounds) and
// valid recovery records.
func validateClaimInputs(claims []ClaimInput) error {
	seen := map[string]bool{}
	for _, c := range claims {
		if !ValidName(c.Name) || seen[c.Name] {
			return fmt.Errorf("claim %q is invalid or named twice", c.Name)
		}
		seen[c.Name] = true
		if c.Recovery != nil {
			if err := c.Recovery.Validate(); err != nil {
				return fmt.Errorf("claim %s: %w", c.Name, err)
			}
		}
		if c.Demotion != nil && !c.Demotion.Valid() {
			return fmt.Errorf("claim %s: the demotion names no snapshot, or no pool by a 36-character mirror UUID", c.Name)
		}
	}
	return nil
}

// validateActionInput checks the bounds of one action's own fields.
func validateActionInput(action string, in Input) error {
	switch action {
	case ActionSetState:
		if in.State != StatePrimary && in.State != StateSecondary && in.State != StateResync {
			return errors.New("set_state needs primary, secondary or resync")
		}
		if (in.Force || in.Restore) && in.State != StatePrimary {
			return errors.New("only a promote is forced or restored")
		}
		if in.Force && in.Restore {
			return errors.New("a restore is never forced")
		}
	case ActionProtect:
		if in.Class == nil || !ValidInterval(in.Class.Interval) || !ValidClassName(in.Class.Name, in.Class.Interval) || !IsRBDDriver(in.Class.Provisioner) {
			return errors.New("protect needs a replication class of Cefiro's with a valid interval and an RBD provisioner")
		}
	case ActionUnfence:
		if in.FenceName == "" || in.FenceUID == "" {
			return errors.New("unfence needs the fence's name and UID")
		}
	}
	return nil
}

// digest is the hex SHA-256 of v's JSON (review tokens).
func digest(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
