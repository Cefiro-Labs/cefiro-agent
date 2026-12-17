package commandstream

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/checker"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

type fakeOperatorInstallProbe struct{ missing bool }

func (f fakeOperatorInstallProbe) OperatorInstallRBACMissing(context.Context) bool { return f.missing }

func capabilitiesCommand(mode string, revision int64) *v1.Command {
	return &v1.Command{Id: "caps", ManagementMode: mode, PolicyRevision: revision,
		Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}
}

// docs/specs/agent-commands.md criterion 25: the capabilities answer is
// exactly the base set, plus one string per configured executor and the
// operator-install probe's definite denial, with the management mode and
// policy revision the agent adopted. The strings are the wire values the API
// gates features on, so they are written out here.
func TestAdvertisedCapabilitiesTable(t *testing.T) {
	base := []string{"monitor-disruption-guard-v1", "create-only-v1", "delete-if-uid-v1", "pv-delete-if-uid-v1", "namespace-options-v1", "volume-reclaim-policy-v1", "generic-writes-v2", "logs-since-time-v1", "management-policy-v2", "management-policy-v3", "object-storage-v1", "object-storage-v2", "object-storage-v3", "ceph-partitions-v1", "ceph-mirroring-v1", "workload-performance-v1", "telemetry-export-v1", "cluster-retirement-v1", "cluster-retirement-v2"}
	probes := map[string]OperatorInstallProbe{"no probe": nil, "probe allows": fakeOperatorInstallProbe{}, "probe denies": fakeOperatorInstallProbe{missing: true}}
	for _, mount := range []bool{false, true} {
		for _, node := range []bool{false, true} {
			for _, ceph := range []bool{false, true} {
				for probeName, probe := range probes {
					for _, ns := range []string{"", "cefiro-storage-agent"} {
						// "off with executor": the value is off though an executor is
						// wired, so the value alone withholds the capability.
						for _, rgw := range []string{"off", "off with executor", "on", "on without executor"} {
							t.Run(fmt.Sprintf("mount=%v/node=%v/ceph=%v/%s/ns=%q/rgw=%s", mount, node, ceph, probeName, ns, rgw), func(t *testing.T) {
								d := NewCommandDispatcher(discardLogger(), nil, nil, nil, newRunContext(context.Background()))
								want := append([]string(nil), base...)
								if mount {
									d.mountMaintenance = &mountStatusExecutor{}
									want = append(want, "cephx-mount-maintenance-last-operation-v1")
								}
								if node {
									d.nodeMaintenance = &nodeStatusExecutor{}
									want = append(want, "node-maintenance-v1")
								}
								if ceph {
									d.cephAdmin = &fsidRecordingAdmin{}
									want = append(want, "ceph-irreversible-guard-v1")
								}
								d.operatorInstall = probe
								if probeName == "probe denies" {
									want = append(want, "operator-install-rbac-missing-v1")
								}
								d.writeScope = resourcepolicy.CommandScope{AgentNamespace: ns}
								d.rgwAdminEnabled = rgw == "on" || rgw == "on without executor"
								if rgw == "on" || rgw == "off with executor" {
									d.rgwAdmin = spyRGW{spy: &effectSpy{}}
								}
								// object-storage-v4 holds whatever the value says, once the
								// agent knows its namespace; rgw-admin-ops-v1 needs the value
								// on, the executor wired and the namespace (D73, criterion 4).
								wantNamespace := ""
								var nsCaps []string
								if ns != "" {
									nsCaps = append(nsCaps, "object-storage-v4", "object-storage-v5", "object-storage-v6", "object-storage-v7", "object-storage-v8", "guarded-admin-caps-v1")
									wantNamespace = ns
								}
								if ns != "" && rgw == "on" {
									nsCaps = append(nsCaps, "rgw-admin-ops-v1")
								}
								want = append(want, nsCaps...)
								before := d.Dispatch(capabilitiesCommand("", 0)).GetCapabilitiesResponse()
								require.ElementsMatch(t, want, before.GetCapabilities())
								require.Equal(t, wantNamespace, before.GetAgentNamespace(), "the namespace is named beside object-storage-v4, the chart value on or off")
								require.ElementsMatch(t, nsCaps, d.namespaceCapabilities(), "the stream header carries the same namespace capabilities")
								require.Empty(t, before.GetManagementMode(), "no policy adopted yet")
								require.Zero(t, before.GetPolicyRevision())

								for _, policy := range []struct {
									mode     string
									revision int64
								}{{"imperative", 7}, {"gitops", 8}} {
									got := d.Dispatch(capabilitiesCommand(policy.mode, policy.revision)).GetCapabilitiesResponse()
									require.ElementsMatch(t, want, got.GetCapabilities())
									require.Equal(t, wantNamespace, got.GetAgentNamespace())
									require.Equal(t, policy.mode, got.GetManagementMode())
									require.Equal(t, policy.revision, got.GetPolicyRevision())
								}
							})
						}
					}
				}
			}
		}
	}
}

// The capability goes out only on a definite denial: the real probe, wired
// into the dispatcher, reports it when one SelfSubjectAccessReview is denied,
// and not when every one is allowed or when reviews fail without a denial
// (docs/specs/agent-commands.md criterion 26).
func TestOperatorInstallCapabilityOnlyOnDefiniteDenial(t *testing.T) {
	for name, tc := range map[string]struct {
		answer  func(*authorizationv1.ResourceAttributes) (bool, error)
		missing bool
	}{
		"every review allowed": {func(*authorizationv1.ResourceAttributes) (bool, error) { return true, nil }, false},
		"one review denied": {func(a *authorizationv1.ResourceAttributes) (bool, error) {
			return a.Resource != "namespaces", nil
		}, true},
		"every review failed": {func(*authorizationv1.ResourceAttributes) (bool, error) {
			return false, errors.New("apiserver unavailable")
		}, false},
		"a denial among failures": {func(a *authorizationv1.ResourceAttributes) (bool, error) {
			if a.Resource == "deployments" {
				return false, nil
			}
			return false, errors.New("apiserver unavailable")
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			client := fake.NewClientset()
			client.PrependReactor("create", "selfsubjectaccessreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
				review := action.(k8stesting.CreateAction).GetObject().(*authorizationv1.SelfSubjectAccessReview)
				allowed, err := tc.answer(review.Spec.ResourceAttributes)
				if err != nil {
					return true, nil, err
				}
				review.Status.Allowed = allowed
				return true, review, nil
			})
			d := withoutPolicyGate(NewCommandDispatcher(discardLogger(), nil, nil, nil, newRunContext(context.Background())))
			d.operatorInstall = checker.NewOperatorInstallProbe(discardLogger(), client)
			capabilities := d.Dispatch(capabilitiesCommand("", 0)).GetCapabilitiesResponse().GetCapabilities()
			if tc.missing {
				require.Contains(t, capabilities, v1.CapabilityOperatorInstallRBACMissing)
			} else {
				require.NotContains(t, capabilities, v1.CapabilityOperatorInstallRBACMissing)
			}
		})
	}
}
