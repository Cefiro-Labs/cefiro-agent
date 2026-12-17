package mountmaintenance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/google/uuid"
	"golang.org/x/sync/semaphore"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

const journalDataKey = "state.json"

const journalName = "cefiro-cephx-mount-maintenance"

// fieldManager names the agent on its Node patches, like every other patch the
// agent sends (docs/specs/kubernetes-writes.md criterion 29).
const fieldManager = "cefiro-storage-agent"

const ownerAnnotation = "cefiro.io/cephx-mount-maintenance"
const helperLabel = "cefiro.io/cephx-mount-probe"

// CephxInspector reads the cluster's health and cephx key inventory
// (`cephx_inspect`, a cephx.Inventory as JSON) for a Rook namespace. It is the
// only Ceph access mount maintenance has: it can run no other operation.
type CephxInspector interface {
	InspectCephx(ctx context.Context, namespace string) (string, error)
}

type Config struct {
	Enabled                      bool
	Namespace, PodName, Identity string
	// Logger receives state transitions, evictions and refusals. Nil discards.
	Logger *slog.Logger
}

type Controller struct {
	kube      kubernetes.Interface
	dynamic   dynamic.Interface
	inspector CephxInspector
	config    Config
	gate      *semaphore.Weighted
	log       *slog.Logger
	now       func() time.Time
	observe   func(context.Context, *journal, cephx.MountNode) (*MountProbe, error)
	// loggedOperation and loggedOwners remember which owners were logged as
	// recovered below their approved count, so steps and status reads log
	// each once. They are used under gate.
	loggedOperation string
	loggedOwners    map[types.UID]int
	// controllersChecked holds, per consumer controller UID, when a read last
	// found that it adds no plan blocker (criterion 36), so the plan and
	// status reads the panel polls every 6 s read each controller at most
	// once a minute. Every inventory that checks controllers drops the
	// entries older than that. Used under gate.
	controllersChecked map[types.UID]time.Time
}

func New(kube kubernetes.Interface, dynamic dynamic.Interface, inspector CephxInspector, config Config) *Controller {
	logger := config.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	c := &Controller{kube: kube, dynamic: dynamic, inspector: inspector, config: config, gate: semaphore.NewWeighted(1), log: logger, now: time.Now}
	c.observe = c.probe
	return c
}

// journal is the persisted operation. FingerprintVersion is the format
// Fingerprint was computed in; absent (0) is format 1, the only format before
// it was recorded. ProbeWaits counts the steps that observed the current probe
// unfinished, or terminating once its deletion was asked for; RecoveryWaits
// the final-verification steps that found workloads not recovered.
type journal struct {
	Status               cephx.MountMaintenance `json:"status"`
	Namespace            string                 `json:"namespace"`
	Name                 string                 `json:"name"`
	Identity             string                 `json:"identity"`
	Fingerprint          string                 `json:"fingerprint"`
	FingerprintVersion   int                    `json:"fingerprint_version,omitempty"`
	Nodes                []nodeState            `json:"nodes"`
	Owners               []ownerState           `json:"owners"`
	ProbeSerial          int                    `json:"probe_serial"`
	ProbeName            string                 `json:"probe_name"`
	ProbeUID             types.UID              `json:"probe_uid"`
	ProbeResult          *MountProbe            `json:"probe_result,omitempty"`
	ProbeFailures        int                    `json:"probe_failures,omitempty"`
	ProbeDiscard         bool                   `json:"probe_discard,omitempty"`
	ProbeWaits           int                    `json:"probe_waits,omitempty"`
	RecoveryWaits        int                    `json:"recovery_waits,omitempty"`
	PreflightIndex       int                    `json:"preflight_index"`
	CredentialCheckIndex int                    `json:"credential_check_index"`
	PerClientEvidence    bool                   `json:"per_client_evidence,omitempty"`
	Cancelling           bool                   `json:"cancelling"`
	Failure              string                 `json:"failure,omitempty"`
}

// nodeState is a node's private progress. StartedAt is the agent time its
// 15-minute limit counts from: its start, then its last phase change or
// accepted eviction (resume restarts it). Consumers are the consumer pods on
// the node when its drain began, nil before that and dropped once it is
// restored: a consumer outside it arrived on the cordoned node.
type nodeState struct {
	StartedAt time.Time   `json:"started_at"`
	Evicted   []types.UID `json:"evicted"`
	Consumers []types.UID `json:"consumers,omitzero"`
}

type ownerState struct {
	Namespace string    `json:"namespace"`
	Name      string    `json:"name"`
	Kind      string    `json:"kind"`
	UID       types.UID `json:"uid"`
	Ready     int       `json:"ready"`
}

// actions are the maintenance actions (docs/specs/mount-maintenance.md,
// Actions). Any other is refused before the journal, the cluster or Ceph is
// read; executeJournal dispatches the rest by the journal's state.
var actions = map[string]bool{"status": true, "start": true, "step": true, "resume": true, "cancel": true}

var (
	errUnsupportedAction = errors.New("unsupported maintenance action")
	errOperationChanged  = errors.New("maintenance operation changed")
	// errStartFirst answers step and resume when no journal runs an
	// operation: there is only a plan, which a start must approve.
	errStartFirst = errors.New("refresh the maintenance plan and approve its workload interruptions before starting")
)

// Execute advances at most one guarded effect. A fresh command observes effects
// before reconciling; it never replays an old command ID or guesses a timeout.
func (c *Controller) Execute(ctx context.Context, req *v1.CephxMountMaintenanceRequest) (result *cephx.MountMaintenance, err error) {
	writeAttempted := false
	defer func() {
		if req != nil && req.Action == "start" && err != nil && !writeAttempted {
			err = &cephx.MaintenanceError{Message: err.Error(), NotStarted: true}
		}
	}()
	if req == nil || req.Namespace == "" || req.ClusterName == "" || req.ClusterUid == "" || req.Generation < 2 {
		return nil, fmt.Errorf("physical cluster identity and completed CSI generation are required")
	}
	if !actions[req.Action] {
		return nil, errUnsupportedAction
	}
	if err := c.gate.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer c.gate.Release(1)
	cm, saved, err := c.loadJournal(ctx, req)
	var foreign *foreignJournalError
	if errors.As(err, &foreign) {
		return c.executeForeign(ctx, req, foreign, &writeAttempted)
	}
	if err != nil {
		return nil, err
	}
	return c.executeJournal(ctx, req, cm, saved, &writeAttempted)
}

// foreignJournalError is loadJournal's answer for a well-formed journal bound
// to another agent registration or CephCluster: a reinstall with new
// credentials keeps the ConfigMap, and one agent may serve several clusters.
type foreignJournalError struct {
	binding string
	cm      *corev1.ConfigMap
	saved   *journal
}

func (e *foreignJournalError) Error() string {
	return "maintenance journal " + e.binding + "; its operation is not run from here, refresh the maintenance plan"
}

// executeForeign never adopts a foreign journal's operation or evidence: step,
// resume and cancel are refused. Once it holds nothing (it is terminal, or no
// node carries its marker) status answers the live plan and an approved start
// replaces it. Otherwise this cluster's status is blocked.
func (c *Controller) executeForeign(ctx context.Context, req *v1.CephxMountMaintenanceRequest, foreign *foreignJournalError, writeAttempted *bool) (*cephx.MountMaintenance, error) {
	if req.Action != "status" && req.Action != "start" {
		return nil, foreign
	}
	saved := foreign.saved
	if saved.ProbeName != "" {
		pod, err := c.kube.CoreV1().Pods(c.config.Namespace).Get(ctx, saved.ProbeName, metav1.GetOptions{})
		blocker := ""
		switch {
		case err != nil && !apierrors.IsNotFound(err):
			blocker = "Cannot verify the inspection pod recorded by the previous maintenance journal; refresh the plan"
		case err == nil && (saved.ProbeUID == "" || pod.UID == saved.ProbeUID):
			blocker = "The previous maintenance journal still records inspection pod " + c.config.Namespace + "/" + saved.ProbeName + "; finish its cleanup where the operation started, then refresh the plan"
		}
		if blocker != "" {
			if req.Action == "start" {
				return nil, errors.New(blocker)
			}
			return foreignStatus(req, saved, blocker), nil
		}
	}
	if saved.Status.Phase != "complete" && saved.Status.Phase != "cancelled" {
		held, err := c.nodesMarkedBy(ctx, saved.Status.OperationID)
		blocker := ""
		switch {
		case err != nil:
			blocker = "The maintenance journal " + foreign.binding + ", and the nodes its operation may hold cannot be verified; refresh the plan"
		case len(held) > 0:
			blocker = "The maintenance journal " + foreign.binding + ", and its operation still holds node " + strings.Join(held, ", ") + " with the " + ownerAnnotation +
				" marker: cancel that operation where it was started, or remove the marker and restore the node's original scheduling by hand, then refresh the plan"
		}
		if blocker != "" {
			if req.Action == "start" {
				return nil, errors.New(blocker)
			}
			return foreignStatus(req, saved, blocker), nil
		}
	}
	state, err := c.executeJournal(ctx, req, foreign.cm, nil, writeAttempted)
	if err == nil && req.Action == "status" {
		state.LastOperationID, state.LastPhase = saved.Status.OperationID, saved.Status.Phase
	}
	if err == nil && req.Action == "start" {
		c.log.InfoContext(ctx, "Mount maintenance replaced a journal bound to another agent registration or CephCluster", "operation_id", req.OperationId, "replaced_operation_id", saved.Status.OperationID, "replaced_phase", saved.Status.Phase)
	}
	return state, err
}

// maxNodes is the most nodes a maintenance run lists, in one bound for the
// inventory and for the marker check.
const maxNodes = 256

// listNodes lists every node, up to maxNodes.
func (c *Controller) listNodes(ctx context.Context) ([]corev1.Node, error) {
	return boundedList(ctx, maxNodes, func(o metav1.ListOptions) ([]corev1.Node, string, error) {
		l, e := c.kube.CoreV1().Nodes().List(ctx, o)
		if e != nil {
			return nil, "", e
		}
		return l.Items, l.Continue, nil
	})
}

// nodesMarkedBy lists the nodes that carry operation's marker.
func (c *Controller) nodesMarkedBy(ctx context.Context, operation string) ([]string, error) {
	nodes, err := c.listNodes(ctx)
	if err != nil {
		return nil, err
	}
	held := []string{}
	for _, n := range nodes {
		if n.Annotations[ownerAnnotation] == operation {
			held = append(held, n.Name)
		}
	}
	slices.Sort(held)
	return held, nil
}

// foreignStatus is this cluster's blocked status while a foreign journal holds
// nodes: the journal's nodes and phases, never its operation or evidence. It
// names the journal it stands in for, as any fresh plan does.
func foreignStatus(req *v1.CephxMountMaintenanceRequest, saved *journal, blocker string) *cephx.MountMaintenance {
	status := saved.Status
	status.LastOperationID, status.LastPhase = saved.Status.OperationID, saved.Status.Phase
	status.ClusterUID = req.ClusterUid
	status.Generation = req.Generation
	status.OperationID = ""
	status.ResourceVersion = ""
	status.ReviewToken = ""
	status.Phase = "blocked"
	status.CanStart = false
	status.Verified = false
	status.Blockers = []string{blocker}
	if status.Nodes == nil {
		status.Nodes = []cephx.MountNode{}
	}
	return &status
}

// executeJournal runs a known action on this agent's journal (saved is nil
// without one), by the dispatch table of docs/specs/mount-maintenance.md:
//   - cancel needs no inventory, whatever the journal's state;
//   - a cancelling journal answers every action without one (criterion 21:
//     a cancellation works while Ceph is unreachable);
//   - otherwise the live inventory decides whether a start may replace the
//     journal. If it may, status answers the plan and start writes a new
//     journal; if not, the journal's own operation runs status, step and
//     resume.
func (c *Controller) executeJournal(ctx context.Context, req *v1.CephxMountMaintenanceRequest, cm *corev1.ConfigMap, saved *journal, writeAttempted *bool) (*cephx.MountMaintenance, error) {
	if req.Action == "cancel" {
		return c.requestCancellation(ctx, req, cm, saved)
	}
	if saved != nil && saved.Cancelling {
		return c.executeCancelling(ctx, req, cm, saved)
	}
	replaceable := journalReplaceable(saved, req.Generation)
	// A new plan accepts no maintenance marker on any node; a journal's own
	// operation keeps the marker it set.
	operation := ""
	if !replaceable {
		operation = saved.Status.OperationID
	}
	live, err := c.inventory(ctx, req, replaceable, operation)
	if err != nil {
		if saved != nil && req.Action == "status" {
			saved.Status.Verified = false
			saved.Status.Blockers = []string{err.Error()}
			return &saved.Status, nil
		}
		return nil, err
	}
	live, replaceable, err = c.refreshCompletedInventory(ctx, req, saved, live, replaceable)
	if err != nil {
		return nil, err
	}
	if !replaceable {
		return c.advanceMaintenance(ctx, req, cm, saved, live)
	}
	switch req.Action {
	case "status":
		if saved != nil {
			// The fresh plan names the journal it stands in for, so the API can
			// settle that operation's reservation (criterion 37).
			live.status.LastOperationID, live.status.LastPhase = saved.Status.OperationID, saved.Status.Phase
		}
		return &live.status, nil
	case "start":
		return c.startMaintenance(ctx, req, cm, live, writeAttempted)
	}
	return nil, errStartFirst // step and resume need a running operation
}

// executeCancelling answers status, step and resume on a cancelling journal
// from the journal alone. resume retries the cancellation; a start is refused,
// since only a cancelled journal can be replaced.
func (c *Controller) executeCancelling(ctx context.Context, req *v1.CephxMountMaintenanceRequest, cm *corev1.ConfigMap, saved *journal) (*cephx.MountMaintenance, error) {
	switch req.Action {
	case "status":
		return &saved.Status, nil
	case "step":
		return c.advanceCancellation(ctx, req, cm, saved)
	case "resume":
		return c.resumeCancellation(ctx, req, cm, saved)
	}
	return nil, refuseStart(req, saved)
}

// refuseStart is the answer to a start on a journal it cannot replace: the
// journal's own operation runs (or ran, for a complete journal).
func refuseStart(req *v1.CephxMountMaintenanceRequest, saved *journal) error {
	if req.OperationId != saved.Status.OperationID {
		return errOperationChanged
	}
	return errors.New("maintenance operation already started")
}

// advanceMaintenance runs status, step and resume on a running or complete
// journal a start cannot replace, with the live inventory's blockers; a start
// is refused.
func (c *Controller) advanceMaintenance(ctx context.Context, req *v1.CephxMountMaintenanceRequest, cm *corev1.ConfigMap, saved *journal, live *inventory) (*cephx.MountMaintenance, error) {
	if req.Action == "start" {
		return nil, refuseStart(req, saved)
	}
	if req.Action != "status" && req.OperationId != saved.Status.OperationID {
		return nil, errOperationChanged
	}
	saved.Status.Blockers = live.status.Blockers
	if blocker := fingerprintBlocker(saved, live); blocker != "" {
		saved.Status.Blockers = append(saved.Status.Blockers, blocker)
	}
	switch req.Action {
	case "status":
		refreshMaintenanceStatus(saved)
		return &saved.Status, nil
	case "resume":
		return c.resumeMaintenance(ctx, req, cm, saved)
	case "step":
		refreshMaintenanceStatus(saved)
		return c.stepMaintenance(ctx, req, cm, saved, live)
	}
	return nil, errUnsupportedAction
}

// stepMaintenance runs one step of the journal's operation. A stale version,
// a blocker or a complete journal answers the status with no effect.
func (c *Controller) stepMaintenance(ctx context.Context, req *v1.CephxMountMaintenanceRequest, cm *corev1.ConfigMap, saved *journal, live *inventory) (*cephx.MountMaintenance, error) {
	if req.ExpectedResourceVersion != cm.ResourceVersion {
		return &saved.Status, nil
	}
	if len(saved.Status.Blockers) != 0 || saved.Status.Phase == "complete" {
		return &saved.Status, nil
	}
	before := snapshotPhases(saved)
	if err := c.step(ctx, saved, live); err != nil {
		saved.Failure = err.Error()
		saved.Status.Blockers = []string{err.Error()}
		c.log.WarnContext(ctx, "Mount maintenance step refused; operation paused", "operation_id", saved.Status.OperationID, "phase", saved.Status.Phase, "reason", err.Error())
	}
	c.logTransitions(ctx, saved, before)
	return c.save(ctx, cm, saved)
}

// journalLimit bounds every checkpoint. startJournalBudget bounds the journal
// a start writes, with one evictedUIDBytes per consumer, so the probe
// identities and results, node messages and timestamps a run adds still fit.
const (
	journalLimit       = 768 << 10
	startJournalBudget = 512 << 10
	// evictedUIDBytes is one evicted pod UID in the journal: a quoted UUID
	// and its comma.
	evictedUIDBytes = 39
)

func (c *Controller) save(ctx context.Context, cm *corev1.ConfigMap, j *journal) (*cephx.MountMaintenance, error) {
	data, err := c.encode(ctx, j)
	if err != nil {
		return nil, err
	}
	return c.write(ctx, cm, j, data)
}

// encode refuses a journal over its limit before anything is written.
func (c *Controller) encode(ctx context.Context, j *journal) ([]byte, error) {
	j.Status.UpdatedAt = c.now().UTC().Format(time.RFC3339)
	j.Status.ResourceVersion = ""
	data, err := json.Marshal(j)
	if err != nil || len(data) > journalLimit {
		c.log.WarnContext(ctx, "Mount maintenance checkpoint refused: the journal exceeds its limit", "operation_id", j.Status.OperationID, "phase", j.Status.Phase, "bytes", len(data), "limit", journalLimit)
		return nil, fmt.Errorf("maintenance journal exceeds its limit")
	}
	return data, nil
}

func (c *Controller) write(ctx context.Context, cm *corev1.ConfigMap, j *journal, data []byte) (*cephx.MountMaintenance, error) {
	var err error
	if cm == nil {
		cm, err = c.kube.CoreV1().ConfigMaps(c.config.Namespace).Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: journalName, Labels: map[string]string{"app.kubernetes.io/managed-by": "cefiro-storage-agent"}}, Data: map[string]string{journalDataKey: string(data)}}, metav1.CreateOptions{})
	} else {
		cm = cm.DeepCopy()
		cm.Data = map[string]string{journalDataKey: string(data)}
		cm, err = c.kube.CoreV1().ConfigMaps(c.config.Namespace).Update(ctx, cm, metav1.UpdateOptions{})
	}
	if err != nil {
		// The step's effect may have happened; the next step re-observes it.
		c.log.WarnContext(ctx, "Mount maintenance checkpoint not confirmed", "operation_id", j.Status.OperationID, "phase", j.Status.Phase, "error", err)
		return nil, fmt.Errorf("maintenance checkpoint not confirmed; refresh status before resuming")
	}
	j.Status.ResourceVersion = cm.ResourceVersion
	return &j.Status, nil
}

// fingerprintBlocker compares a journal's fingerprint with the live inventory
// in the format the journal was written with. It is "" when they match, the
// changed blocker when the cluster changed, and a format blocker when this
// agent does not know the journal's format: that is not a cluster change.
func fingerprintBlocker(saved *journal, live *inventory) string {
	current, known := live.fingerprintAt(saved.FingerprintVersion)
	switch {
	case !known:
		return fmt.Sprintf("The maintenance journal was written by an agent with fingerprint format %d, which this agent does not know; cancel the operation, or finish it and verify its evidence with an agent that knows that format", saved.FingerprintVersion)
	case current != saved.Fingerprint:
		return "Nodes, volumes, or CSI credentials changed; cancel and create a fresh maintenance plan"
	}
	return ""
}

func fingerprint(value any) string {
	b, _ := json.Marshal(value)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func (c *Controller) loadJournal(ctx context.Context, req *v1.CephxMountMaintenanceRequest) (*corev1.ConfigMap, *journal, error) {
	if c.config.Namespace == "" {
		return nil, nil, fmt.Errorf("agent pod namespace is unavailable; upgrade the agent installation")
	}
	cm, err := c.kube.CoreV1().ConfigMaps(c.config.Namespace).Get(ctx, journalName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		cm = nil
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, nil, fmt.Errorf("maintenance journal unavailable")
	}
	var saved *journal
	if err == nil {
		saved = &journal{}
		if json.Unmarshal([]byte(cm.Data[journalDataKey]), saved) != nil || saved.Status.Protocol != 1 || saved.Status.OperationID == "" || len(saved.Nodes) != len(saved.Status.Nodes) || !journalIndexesInRange(saved) {
			return nil, nil, fmt.Errorf("maintenance journal is incomplete; reconcile before proceeding")
		}
		if saved.Identity != c.config.Identity {
			return nil, nil, &foreignJournalError{binding: "belongs to another agent registration", cm: cm, saved: saved}
		}
		if saved.Status.ClusterUID != req.ClusterUid || saved.Namespace != req.Namespace || saved.Name != req.ClusterName {
			return nil, nil, &foreignJournalError{binding: fmt.Sprintf("belongs to another CephCluster (%s/%s, UID %s)", saved.Namespace, saved.Name, saved.Status.ClusterUID), cm: cm, saved: saved}
		}
		if !saved.PerClientEvidence && saved.Status.Phase != "complete" && saved.Status.Phase != "cancelled" {
			// Earlier probes did not identify each kernel client. Keep the
			// owned resources and progress; repeat the final credential reads.
			saved.CredentialCheckIndex = 0
			for i := range saved.Status.Nodes {
				saved.Status.Nodes[i].CredentialsVerifiedAt = ""
			}
			saved.ProbeResult = nil
			saved.ProbeDiscard = saved.ProbeName != ""
			saved.PerClientEvidence = true
		}
		saved.Status.ResourceVersion = cm.ResourceVersion
	}
	return cm, saved, nil
}

// journalIndexesInRange holds when every index a step reads is a node of the
// journal, or its node count once that stage is done, and no count is
// negative: a hand-edited or restored journal must not skip probes or panic.
func journalIndexesInRange(j *journal) bool {
	n := len(j.Status.Nodes)
	return j.PreflightIndex >= 0 && j.PreflightIndex <= n && j.CredentialCheckIndex >= 0 && j.CredentialCheckIndex <= n && j.ProbeFailures >= 0 && j.ProbeWaits >= 0 && j.RecoveryWaits >= 0
}

// requestCancellation needs only the current operation, never the expected
// resource version: a step that checkpointed after the caller read status must
// not turn the cancel into an unchanged status the API takes for an applied
// one. Cancelling is safe from every phase, and save still updates the journal
// at the version loaded under the gate, so a concurrent writer makes it an
// error.
func (c *Controller) requestCancellation(ctx context.Context, req *v1.CephxMountMaintenanceRequest, cm *corev1.ConfigMap, saved *journal) (*cephx.MountMaintenance, error) {
	if saved == nil || req.OperationId != saved.Status.OperationID {
		return nil, fmt.Errorf("maintenance operation not found")
	}
	if saved.Status.Phase == "cancelled" {
		return &saved.Status, nil
	}
	c.log.InfoContext(ctx, "Mount maintenance cancellation requested", "operation_id", saved.Status.OperationID)
	return c.save(ctx, cm, markCancelling(saved))
}

// markCancelling puts a journal in phase cancelling with nothing that held the
// cancellation back: no recorded failure or blocker, and the probe's deletion
// gets its full margin. The next step observes again whatever blocked it.
func markCancelling(saved *journal) *journal {
	saved.Cancelling = true
	saved.Failure = ""
	saved.ProbeWaits = 0
	saved.Status.Blockers = []string{}
	saved.Status.Phase = "cancelling"
	saved.Status.Verified = false
	return saved
}

// resumeCancellation is resume on a cancelling journal: under resume's own
// guards (the current operation and resource version, and approval) it
// retries the cancellation as cancelling again does (criterion 22), without
// an inventory. The API then relaunches the step worker, which continues the
// cancellation.
func (c *Controller) resumeCancellation(ctx context.Context, req *v1.CephxMountMaintenanceRequest, cm *corev1.ConfigMap, saved *journal) (*cephx.MountMaintenance, error) {
	if req.OperationId != saved.Status.OperationID {
		return nil, errOperationChanged
	}
	if !req.MaintenanceApproved || req.ExpectedResourceVersion != cm.ResourceVersion {
		return nil, fmt.Errorf("refresh and approve maintenance before resuming")
	}
	c.log.InfoContext(ctx, "Mount maintenance cancellation resumed", "operation_id", saved.Status.OperationID)
	return c.save(ctx, cm, markCancelling(saved))
}

func (c *Controller) advanceCancellation(ctx context.Context, req *v1.CephxMountMaintenanceRequest, cm *corev1.ConfigMap, saved *journal) (*cephx.MountMaintenance, error) {
	if req.OperationId != saved.Status.OperationID {
		return nil, errOperationChanged
	}
	if req.ExpectedResourceVersion != cm.ResourceVersion {
		return &saved.Status, nil
	}
	before := snapshotPhases(saved)
	if err := c.cancelStep(ctx, saved); err != nil {
		saved.Status.Blockers = []string{err.Error()}
		c.log.WarnContext(ctx, "Mount maintenance cancellation blocked; nodes may remain cordoned", "operation_id", saved.Status.OperationID, "reason", err.Error())
	}
	c.logTransitions(ctx, saved, before)
	return c.save(ctx, cm, saved)
}

func (c *Controller) resumeMaintenance(ctx context.Context, req *v1.CephxMountMaintenanceRequest, cm *corev1.ConfigMap, saved *journal) (*cephx.MountMaintenance, error) {
	if !req.MaintenanceApproved || req.ExpectedResourceVersion != cm.ResourceVersion {
		return nil, fmt.Errorf("refresh and approve maintenance before resuming")
	}
	if len(saved.Status.Blockers) != 0 {
		return &saved.Status, nil
	}
	saved.Failure = ""
	saved.ProbeFailures = 0
	saved.ProbeWaits = 0
	saved.RecoveryWaits = 0
	c.log.InfoContext(ctx, "Mount maintenance resumed", "operation_id", saved.Status.OperationID, "phase", saved.Status.Phase)
	for n := range saved.Nodes {
		if !saved.Nodes[n].StartedAt.IsZero() {
			saved.Nodes[n].StartedAt = c.now()
		}
	}
	return c.save(ctx, cm, saved)
}

func journalReplaceable(saved *journal, generation int64) bool {
	return saved == nil || saved.Status.Phase == "cancelled" || (saved.Status.Phase == "complete" && (saved.Status.Generation != generation || !saved.PerClientEvidence))
}

func (c *Controller) refreshCompletedInventory(ctx context.Context, req *v1.CephxMountMaintenanceRequest, saved *journal, live *inventory, replaceable bool) (*inventory, bool, error) {
	if saved == nil || saved.Status.Phase != "complete" || replaceable {
		return live, replaceable, nil
	}
	current, known := live.fingerprintAt(saved.FingerprintVersion)
	if !known {
		return live, false, nil // kept, with the format blocker
	}
	if current == saved.Fingerprint {
		recovered, err := c.workloadsRecovered(ctx, saved, live.pods)
		if err != nil {
			// Unverifiable recovery: the evidence stops counting and is kept.
			live.block(err.Error())
			return live, false, nil
		}
		if recovered {
			return live, false, nil
		}
	}
	// Completed operations own no remaining cordons or probes. A different
	// node/boot/volume/credential identity, or workloads that no longer
	// recover, require a new approved operation: status answers a fresh plan,
	// which itself needs every consumer Ready. Until a start replaces it, the
	// journal verifies again once its workloads recover.
	live, err := c.inventory(ctx, req, true, "")
	if err != nil {
		return nil, false, err
	}
	return live, true, nil
}

func (c *Controller) startMaintenance(ctx context.Context, req *v1.CephxMountMaintenanceRequest, cm *corev1.ConfigMap, live *inventory, writeAttempted *bool) (*cephx.MountMaintenance, error) {
	if !req.MaintenanceApproved || !live.status.CanStart || req.ReviewToken != live.status.ReviewToken {
		return nil, errStartFirst
	}
	if id, err := uuid.Parse(req.OperationId); err != nil || id == uuid.Nil {
		return nil, fmt.Errorf("operation reservation is required")
	}
	saved := c.newJournal(req, live, req.OperationId)
	// A cancelled journal is retained; a new start replaces only its terminal
	// state after all owned cordons and helper pods were observed cleaned up.
	data, err := c.encode(ctx, saved)
	if err != nil {
		return nil, err // refused before any write: the start did not happen
	}
	*writeAttempted = true
	c.log.InfoContext(ctx, "Mount maintenance started", "operation_id", req.OperationId, "nodes", len(saved.Status.Nodes), "volumes", saved.Status.VolumeCount)
	return c.write(ctx, cm, saved, data)
}

// newJournal is the journal a start writes for an approved plan.
func (c *Controller) newJournal(req *v1.CephxMountMaintenanceRequest, live *inventory, operationID string) *journal {
	j := &journal{Status: live.status, Namespace: req.Namespace, Name: req.ClusterName, Identity: c.config.Identity, Fingerprint: live.fingerprint, FingerprintVersion: fingerprintVersion, Owners: live.owners, Nodes: make([]nodeState, len(live.status.Nodes))}
	j.Status.OperationID = operationID
	j.PerClientEvidence = true
	j.Status.Phase = "preflight"
	j.Status.CanStart = false
	return j
}

// inspectJournalBudget blocks a plan whose start journal, with room for one
// evicted UID per consumer, exceeds the start budget: such a start, or a later
// eviction checkpoint, would exceed the journal limit.
func (c *Controller) inspectJournalBudget(req *v1.CephxMountMaintenanceRequest, i *inventory) {
	j := c.newJournal(req, i, uuid.Nil.String())
	j.Status.Blockers = []string{}
	j.Status.UpdatedAt = c.now().UTC().Format(time.RFC3339)
	data, err := json.Marshal(j)
	size := len(data)
	for _, n := range i.status.Nodes {
		size += len(n.Workloads) * evictedUIDBytes
	}
	if err != nil || size > startJournalBudget {
		i.block(fmt.Sprintf("This plan needs %d KiB of maintenance journal with room for its evictions, over the %d KiB start budget: too many nodes, Ceph volume consumers or controllers for one operation", (size+1023)>>10, startJournalBudget>>10))
	}
}

// refreshMaintenanceStatus reports a recorded failure and verifies a complete
// journal only without blockers. A complete journal reaches it only after
// refreshCompletedInventory found its workloads recovered.
func refreshMaintenanceStatus(saved *journal) {
	if saved.Failure != "" {
		saved.Status.Blockers = append(saved.Status.Blockers, saved.Failure)
	}
	saved.Status.Verified = saved.Status.Phase == "complete" && len(saved.Status.Blockers) == 0
}

type phaseSnapshot struct {
	operation string
	nodes     []string
}

func snapshotPhases(j *journal) phaseSnapshot {
	s := phaseSnapshot{operation: j.Status.Phase}
	for _, n := range j.Status.Nodes {
		s.nodes = append(s.nodes, n.Phase)
	}
	return s
}

// logTransitions records the phase changes of one step before its checkpoint.
// A failed checkpoint is logged by save; the next step re-observes the effect.
func (c *Controller) logTransitions(ctx context.Context, j *journal, before phaseSnapshot) {
	if j.Status.Phase != before.operation {
		c.log.InfoContext(ctx, "Mount maintenance phase changed", "operation_id", j.Status.OperationID, "from", before.operation, "to", j.Status.Phase)
	}
	for i, n := range j.Status.Nodes {
		if i < len(before.nodes) && n.Phase != before.nodes[i] {
			c.log.InfoContext(ctx, "Mount maintenance node phase changed", "operation_id", j.Status.OperationID, "node", n.Name, "from", before.nodes[i], "to", n.Phase)
		}
	}
}
