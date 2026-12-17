package nodemaintenance

import (
	"context"
	"fmt"
	"strings"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// monitorPlacement is what the plan already read that says where a
// replacement monitor could go: the node, every node (or why they could not
// be listed) and the node's pods.
type monitorPlacement struct {
	node     *corev1.Node
	nodes    []corev1.Node
	nodesErr error
	nodePods []corev1.Pod
}

// monitorNote is the monitor half of criterion 10: what Rook's failover does
// with the node's monitors while the node is down. Rook marks a monitor out of
// quorum after its failover timeout and, while the monitor's pod cannot be
// scheduled (the node is cordoned), waits that timeout a second time before it
// starts a replacement. The replacement needs a Ready, schedulable node whose
// taints the monitor tolerates and that runs no monitor of the cluster (unless
// the cluster allows several per node). On a three-node cluster with one node
// cordoned there is none: Rook gives up and retries, and quorum stays one
// monitor short until the node returns (lab trial 2026-12-10). The note says
// which of these holds; it never blocks.
func (c *Controller) monitorNote(ctx context.Context, req *v1.NodeMaintenanceRequest, s *clusterSettings, at monitorPlacement, mons []string) string {
	which := "monitor " + strings.Join(mons, ", ")
	if len(mons) > 1 {
		which = "monitors " + strings.Join(mons, ", ")
	}
	twice := duration(2 * s.monTimeout)
	if s.monFailoverOff {
		return fmt.Sprintf("Rook's monitor failover is disabled for this cluster, so %s stays out of quorum until the node returns and its failover timeout does not apply", which)
	}
	generic := fmt.Sprintf("Rook replaces %s if it stays out of quorum for about %s, twice its failover timeout of %s, when another node can take it; which nodes can was not read", which, twice, duration(s.monTimeout))
	if at.nodesErr != nil || s.monsPlaced {
		// Node affinity of the cluster's monitor placement is not evaluated.
		return generic
	}
	monPods, err := listPaged(ctx, "the monitors", maxNodes, func(o metav1.ListOptions) ([]corev1.Pod, string, error) {
		o.LabelSelector = "app=rook-ceph-mon"
		l, err := c.kube.CoreV1().Pods(req.Namespace).List(ctx, o)
		if err != nil {
			return nil, "", err
		}
		return l.Items, l.Continue, nil
	})
	if err != nil {
		return generic
	}
	hosting := map[string]bool{}
	for i := range monPods {
		p := &monPods[i]
		if p.Labels["app"] == "rook-ceph-mon" && !terminalPod(p) && p.Spec.NodeName != "" {
			hosting[p.Spec.NodeName] = true
		}
	}
	// A replacement carries the tolerations Rook gives the node's monitor.
	var tolerations []corev1.Toleration
	for i := range at.nodePods {
		p := &at.nodePods[i]
		if p.Namespace == req.Namespace && p.Labels["app"] == "rook-ceph-mon" {
			tolerations = append(tolerations, p.Spec.Tolerations...)
		}
	}
	free := 0
	for i := range at.nodes {
		n := &at.nodes[i]
		switch {
		case n.Name == at.node.Name, n.Spec.Unschedulable, !nodeReady(n):
		case hosting[n.Name] && !s.monsMayShareNode:
		case !toleratesTaints(n.Spec.Taints, tolerations):
		default:
			free++
		}
	}
	if free == 0 {
		return fmt.Sprintf("Rook cannot replace %s while this node is down: no other schedulable node is free of a monitor of this cluster, so quorum runs %d monitor(s) short until the node returns, and Rook retries its failover about every %s, twice its failover timeout", which, len(mons), twice)
	}
	return fmt.Sprintf("Rook replaces %s on another node once it has been out of quorum for about %s, twice its failover timeout of %s, because its pod cannot be scheduled on the cordoned node", which, twice, duration(s.monTimeout))
}

// toleratesTaints reports whether the tolerations admit every taint that keeps
// a pod off the node.
func toleratesTaints(taints []corev1.Taint, tolerations []corev1.Toleration) bool {
	for i := range taints {
		t := &taints[i]
		if t.Effect != corev1.TaintEffectNoSchedule && t.Effect != corev1.TaintEffectNoExecute {
			continue
		}
		admitted := false
		for j := range tolerations {
			if tolerates(&tolerations[j], t) {
				admitted = true
				break
			}
		}
		if !admitted {
			return false
		}
	}
	return true
}

// tolerates is the scheduler's match of one toleration and one taint for the
// Equal and Exists operators; any other operator admits nothing.
func tolerates(tol *corev1.Toleration, t *corev1.Taint) bool {
	if tol.Effect != "" && tol.Effect != t.Effect {
		return false
	}
	if tol.Key != "" && tol.Key != t.Key {
		return false
	}
	switch tol.Operator {
	case corev1.TolerationOpExists:
		return true
	case "", corev1.TolerationOpEqual:
		return tol.Key != "" && tol.Value == t.Value
	}
	return false
}

// duration says d in whole minutes when it is one, else as Go prints it.
func duration(d time.Duration) string {
	if d%time.Minute == 0 {
		if d == time.Minute {
			return "1 minute"
		}
		return fmt.Sprintf("%d minutes", int(d.Minutes()))
	}
	return d.String()
}
