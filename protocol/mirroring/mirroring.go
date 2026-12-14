// Package mirroring is the wire contract of mirroring between the agent and the
// API (docs/specs/mirroring.md): the capabilities, the ceph_mirroring report,
// the actions of mirror_peering_request and their result, the names Cefiro
// gives the peer Secret and the pool annotation, and the seal that carries a
// bootstrap token from one agent to another without the API reading it.
package mirroring

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
	"strings"
	"time"
)

const (
	// Protocol is the version of Observation and of PeeringResult.
	Protocol = 1

	// CapabilityObservation is advertised by an agent that scans CephRBDMirror
	// and CephFilesystemMirror and collects ObservationKind (criterion 7).
	CapabilityObservation = "ceph-mirroring-v1"
	// CapabilityPeering is advertised by an agent whose chart value
	// mirroring.peering.enabled rendered the Secret rule its executor needs
	// (criterion 42).
	CapabilityPeering = "rbd-mirror-peering-v1"
	// CapabilityPeeringTxOnly is advertised, beside CapabilityPeering, by an
	// agent whose import removes a tx-only peer with no client of the token's
	// site before its pool patch (D14): Ceph keeps such a peer tx-only on an
	// import, so the pool would never pull.
	CapabilityPeeringTxOnly = "rbd-mirror-peering-tx-only-v1"

	// ObservationKind is the RADOS kind of the per-cluster mirroring report.
	ObservationKind = "ceph_mirroring"
)

// Collection bounds (criteria 2 and 5).
const (
	Cadence                = 2 * time.Minute
	CollectionBudget       = 20 * time.Second
	MaxImagesPerNamespace  = 2000
	MaxImagesPerCluster    = 10000
	MaxUnmirroredNames     = 100
	MaxDescriptionBytes    = 512
	ReplayObservationsGrow = 3 // journal entries behind that grew across this many observations make lagging
)

// Peering bounds (criteria 22 and 27).
const (
	KeyTTL              = 10 * time.Minute
	MaxPendingPairings  = 4
	ImportObserveWindow = 10 * time.Minute
	// StatusCheckInterval is how often Rook refreshes a pool's status.mirroringInfo by default (its mirror status
	// check); StatusRefreshWindow bounds how long after a pairing or unpairing write the plans take a status older
	// than the write for one Rook has not refreshed yet, so a pool whose status check is off is not flagged for good.
	StatusCheckInterval = time.Minute
	StatusRefreshWindow = 2 * time.Minute
)

// Actions of MirrorPeeringRequest. Prepare and Export are Reads that need
// edit; Import and Remove are Kubernetes mutations (criterion 41).
const (
	ActionPrepare = "prepare"
	ActionExport  = "export"
	ActionImport  = "import"
	ActionRemove  = "remove"
)

// Actions is every action, in the order a pairing sends them.
var Actions = []string{ActionPrepare, ActionExport, ActionImport, ActionRemove}

// IsMutation reports whether an action writes to Kubernetes or Ceph. An unknown
// action is a mutation, so a classifier that forgets one fails closed.
func IsMutation(action string) bool {
	return action != ActionPrepare && action != ActionExport
}

// Refusal codes an agent answers in PeeringResult.Code. Every one of them is a
// refusal before any write (the response's not_started is set).
const (
	CodeFSIDMismatch      = "fsid_mismatch"
	CodePoolNotFound      = "pool_not_found"
	CodePoolUIDMismatch   = "pool_uid_mismatch"
	CodeMirroringDisabled = "mirroring_disabled"
	CodePairingExpired    = "pairing_expired"
	CodeTooManyPairings   = "too_many_pairings"
	CodeSealInvalid       = "seal_invalid"
	CodeTokenFSID         = "token_fsid"
	CodeSameCluster       = "same_cluster"
	CodeInvalidRequest    = "invalid_request"
	CodeNotConfigured     = "not_configured"
	CodeSecretMismatch    = "secret_mismatch"
	CodeSecretExists      = "secret_exists"
)

// PeeringResult is the json_output of MirrorPeeringResponse. It never holds a
// token, a sealed token or a key: those travel only in the response's own
// bytes fields, which the API records nowhere (criterion 26).
type PeeringResult struct {
	Protocol  int    `json:"protocol"`
	Action    string `json:"action"`
	PairingID string `json:"pairing_id,omitempty"`
	// Code is a refusal code above; empty on success.
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
	// Import: the Secret created and whether the pool patch was applied.
	SecretName string `json:"secret_name,omitempty"`
	SecretUID  string `json:"secret_uid,omitempty"`
	Applied    bool   `json:"applied,omitempty"`
	// Import or remove that left a Secret it could not delete (criterion 25).
	LeftSecret string `json:"left_secret,omitempty"`
	// Remove: whether the Ceph peer was removed, or was already gone.
	PeerRemoved bool `json:"peer_removed,omitempty"`
	// Export: the source's site name, which the plan maps peers by.
	SiteName string `json:"site_name,omitempty"`
}

// Names of what a pairing writes on the destination (criterion 24).
const (
	SecretPrefix     = "cefiro-rbd-peer-"
	AnnotationPrefix = "mirroring.cefiro.io/peer-"
	LabelSourceFSID  = "mirroring.cefiro.io/source-fsid"
	LabelManagedBy   = "app.kubernetes.io/managed-by"
	ManagedByValue   = "cefiro"
	SecretKeyToken   = "token"
	SecretKeyPool    = "pool"
)

var fsidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// ValidFSID reports whether s is a Ceph FSID in its canonical lower-case form.
func ValidFSID(s string) bool { return fsidPattern.MatchString(s) }

// SecretName is the peer Secret of a pool and a source: the first 8 hex digits
// of the source FSID and the first 8 of the SHA-256 of the pool name. It is ""
// for a source that is not a valid FSID.
func SecretName(sourceFSID, pool string) string {
	if !ValidFSID(sourceFSID) {
		return ""
	}
	sum := sha256.Sum256([]byte(pool))
	return SecretPrefix + strings.ReplaceAll(sourceFSID, "-", "")[:8] + "-" + hex.EncodeToString(sum[:])[:8]
}

// IsPeerSecretName reports whether name has the form SecretName gives.
func IsPeerSecretName(name string) bool {
	rest, ok := strings.CutPrefix(name, SecretPrefix)
	return ok && len(rest) == 17 && rest[8] == '-' && isLowerHex(rest[:8]) && isLowerHex(rest[9:])
}

// PeerAnnotation is the destination pool's annotation key for a source.
func PeerAnnotation(sourceFSID string) string { return AnnotationPrefix + sourceFSID }

// AnnotationValue is the annotation's value: the Secret's name and UID.
func AnnotationValue(secretName, secretUID string) string { return secretName + "/" + secretUID }

// ErrAnnotation is returned for an annotation value that is not name/UID.
var ErrAnnotation = errors.New("mirroring: the peer annotation is not <secret name>/<secret UID>")

// ParseAnnotationValue splits an annotation value into the Secret's name and UID.
func ParseAnnotationValue(v string) (secretName, secretUID string, err error) {
	name, uid, ok := strings.Cut(v, "/")
	if !ok || !IsPeerSecretName(name) || uid == "" || strings.Contains(uid, "/") {
		return "", "", ErrAnnotation
	}
	return name, uid, nil
}

func isLowerHex(s string) bool {
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return s != ""
}
