package failover

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"unicode/utf8"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// Ceph opens the connection of one request to the namespace's cluster: the Ceph
// admin executor in the agent.
type Ceph interface {
	OpenMirrorFailover(ctx context.Context, namespace string) (cephcontract.MirrorFailoverSession, error)
}

// Config is the executor's configuration.
type Config struct {
	// Logger receives one line per request with the run ID, never an object's
	// content. Nil discards.
	Logger *slog.Logger
	// AgentNamespace is the agent's release namespace, which no request may
	// write in (the command scope's reserved namespaces). AgentPodName and
	// AgentNamespace name the agent's own Pod, whose node a fence never fences.
	AgentNamespace string
	AgentPodName   string
}

// Executor runs mirror_failover_request actions.
type Executor struct {
	kube    kubernetes.Interface
	dynamic dynamic.Interface
	ceph    Ceph
	log     *slog.Logger
	scope   resourcepolicy.CommandScope
	podName string

	// writes serializes the actions that write: one mutation at a time.
	writes sync.Mutex
}

// New returns an executor.
func New(kube kubernetes.Interface, dyn dynamic.Interface, ceph Ceph, config Config) *Executor {
	e := &Executor{kube: kube, dynamic: dyn, ceph: ceph, log: config.Logger,
		scope: resourcepolicy.CommandScope{AgentNamespace: config.AgentNamespace}, podName: config.AgentPodName}
	if e.log == nil {
		e.log = slog.New(slog.DiscardHandler)
	}
	return e
}

// run is one request being executed.
type run struct {
	*Executor
	req    *v1.MirrorFailoverRequest
	in     wire.Input
	action string
	ns     string
	group  string
	runID  string
	sess   cephcontract.MirrorFailoverSession
	// cluster is the CephCluster object the request names, read live.
	cluster clusterInfo
}

// Execute answers one request. It never returns an error: every refusal and
// failure is in the response (Error, NotStarted and the result's Code). A
// refusal before any write sets NotStarted (criterion 36).
func (e *Executor) Execute(ctx context.Context, req *v1.MirrorFailoverRequest) *v1.MirrorFailoverResponse {
	action := req.GetAction()
	r := &run{Executor: e, req: req, action: action, ns: req.GetNamespace(), group: req.GetGroup(), runID: req.GetRunId()}
	if err := json.Unmarshal([]byte(req.GetJsonInput()), &r.in); err != nil {
		return r.refuse(wire.CodeInvalidRequest, "json_input is not a failover input")
	}
	if err := wire.ValidateInput(action, r.in); err != nil {
		return r.refuse(wire.CodeInvalidRequest, err.Error())
	}
	if msg := r.commonRefusal(); msg != "" {
		return r.refuse(wire.CodeInvalidRequest, msg)
	}
	if wire.IsMutation(action) {
		e.writes.Lock()
		defer e.writes.Unlock()
	}
	e.log.Info("mirror failover request", "run_id", r.runID, "action", action, "claims", len(r.in.Claims))
	sess, resp := r.openSession(ctx)
	if resp != nil {
		return resp
	}
	defer func() { _ = sess.Close(ctx) }()
	r.sess = sess
	if resp := r.checkCluster(ctx); resp != nil {
		return resp
	}
	switch action {
	case wire.ActionConsumers:
		return r.consumers(ctx)
	case wire.ActionImageState:
		return r.imageState(ctx)
	case wire.ActionProtect:
		return r.protect(ctx)
	case wire.ActionUnprotect:
		return r.unprotect(ctx)
	case wire.ActionSetState:
		return r.setState(ctx)
	case wire.ActionRecoverClaims:
		return r.recoverClaims(ctx)
	case wire.ActionFence:
		return r.fence(ctx)
	case wire.ActionUnfence:
		return r.unfence(ctx)
	}
	return r.refuse(wire.CodeInvalidRequest, "unknown mirror failover action")
}

// commonRefusal is the first refusal of the request's own fields, or "".
func (r *run) commonRefusal() string {
	req := r.req
	switch {
	case r.ns == "":
		return "namespace is required"
	case r.scope.ReservedNamespace(r.ns):
		return "namespace " + r.ns + " is reserved"
	case req.GetCephNamespace() == "" || req.GetClusterName() == "" || req.GetClusterUid() == "":
		return "ceph_namespace, cluster_name and cluster_uid are required"
	case !wire.ValidFSID(req.GetExpectedFsid()) || !wire.ValidFSID(req.GetPeerFsid()):
		return "expected_fsid and peer_fsid must be Ceph FSIDs"
	case !wire.ValidGroup(r.group):
		return "group is not a mirroring group"
	}
	a, b, _ := wire.GroupSides(r.group)
	here, peer := req.GetExpectedFsid()[:8], req.GetPeerFsid()[:8]
	if (a != here || b != peer) && (a != peer || b != here) {
		return "group does not name this cluster and its peer"
	}
	return ""
}

// openSession opens the Ceph session and refuses unless the live FSID is the
// expected one.
func (r *run) openSession(ctx context.Context) (cephcontract.MirrorFailoverSession, *v1.MirrorFailoverResponse) {
	sess, err := r.ceph.OpenMirrorFailover(ctx, r.req.GetCephNamespace())
	if err != nil {
		return nil, r.refuse(wire.CodeNotConfigured, "Cannot reach the cluster's Ceph: "+truncate(err.Error(), reasonLimit))
	}
	live, err := sess.FSID(ctx)
	if err != nil {
		_ = sess.Close(ctx)
		return nil, r.refuse(wire.CodeFSIDMismatch, "Cannot read the cluster's live FSID; nothing was changed")
	}
	if live != r.req.GetExpectedFsid() {
		_ = sess.Close(ctx)
		return nil, r.refuse(wire.CodeFSIDMismatch, "The connected Ceph cluster is not the one the request names; nothing was changed")
	}
	return sess, nil
}

// problem is a refusal of one claim or of the request, found before any write.
type problem struct {
	code, message, claim string
}

func refusal(code, message string) *problem { return &problem{code: code, message: message} }

// outcome builds a response from a result.
func (r *run) outcome(res wire.Result, errText string, notStarted bool) *v1.MirrorFailoverResponse {
	res.Protocol = wire.Protocol
	res.Action = r.action
	res.RunID = r.runID
	data, err := json.Marshal(res)
	resp := &v1.MirrorFailoverResponse{Error: errText, NotStarted: notStarted}
	if err != nil {
		resp.Error = "Cannot encode the failover result"
		resp.NotStarted = false
		return resp
	}
	resp.JsonOutput = string(data)
	return resp
}

// refuse is a refusal before any write: a code, a message, not_started.
func (r *run) refuse(code, message string, claims ...wire.ClaimResult) *v1.MirrorFailoverResponse {
	return r.outcome(wire.Result{Code: code, Message: message, Claims: claims}, message, true)
}

// refuseProblem is the refusal of a problem, with the claims' results so far.
func (r *run) refuseProblem(p *problem, claims []wire.ClaimResult) *v1.MirrorFailoverResponse {
	if p.claim != "" {
		for i := range claims {
			if claims[i].Name == p.claim {
				claims[i].Outcome, claims[i].Code, claims[i].Message = wire.OutcomeRefused, p.code, p.message
			}
		}
	}
	return r.refuse(p.code, p.message, claims...)
}

// failed is a failure after a write may have happened.
func (r *run) failed(res wire.Result, code, message string) *v1.MirrorFailoverResponse {
	res.Code, res.Message = code, message
	return r.outcome(res, message, false)
}

func (r *run) ok(res wire.Result) *v1.MirrorFailoverResponse { return r.outcome(res, "", false) }

// reasonLimit is the most bytes of a Kubernetes or Ceph error a step message
// carries. With the longest prefix the agent writes it stays under the 512
// bytes the API keeps, so the API never cuts a sentence the agent sent whole.
const reasonLimit = 400

// ellipsis marks a text that was shortened; wordLookback is how far back from
// the cut a word end is looked for.
const (
	ellipsis     = "..."
	wordLookback = 64
)

// truncate shortens s to n bytes, never inside a UTF-8 character, back to the
// end of the last whole word when one is near, and marked with an ellipsis, so
// a cut is never taken for the agent's own sentence (mirroring-failover
// criterion 4). A text that fits is returned as it is.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := max(n-len(ellipsis), 0)
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	head := s[:cut]
	if space := strings.LastIndexByte(head, ' '); space > 0 && space >= cut-wordLookback {
		head = head[:space]
	}
	return strings.TrimRight(head, " ,;:") + ellipsis
}

// kubeProblem is the refusal of a failed read: a kind whose CRD is not
// installed, or any other Kubernetes failure.
func kubeProblem(err error) *problem {
	var missing *kindMissingError
	if errors.As(err, &missing) {
		return refusal(wire.CodeKindNotInstalled, missing.Error())
	}
	return refusal(wire.CodeKubernetesFailure, "Kubernetes read failed: "+truncate(err.Error(), reasonLimit))
}
