package nodemaintenance

import policyv1 "k8s.io/api/policy/v1"

type policyItem = policyv1.PodDisruptionBudget

type policyList struct {
	Items    []policyItem
	Continue string
}

func (l *policyList) object() *policyv1.PodDisruptionBudgetList {
	out := &policyv1.PodDisruptionBudgetList{Items: l.Items}
	out.Continue = l.Continue
	return out
}
