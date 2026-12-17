//go:build integration

package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"
)

func TestControlRejectsBrowserAndRebindingRequests(t *testing.T) {
	for _, tc := range []struct {
		name, host, origin string
		allowed            bool
		header             bool
	}{
		{"local CLI", "127.0.0.1:34444", "", true, true},
		{"missing control header", "127.0.0.1:34444", "", false, false},
		{"cross origin POST", "127.0.0.1:34444", "https://attacker.invalid", false, true},
		{"opaque browser origin", "127.0.0.1:34444", "null", false, true},
		{"DNS rebinding", "attacker.invalid:34444", "", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			h := localControl(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { called = true; w.WriteHeader(http.StatusNoContent) }))
			r := httptest.NewRequest(http.MethodPost, "http://"+tc.host+"/command", nil)
			r.Header.Set("Origin", tc.origin)
			if tc.header {
				r.Header.Set("X-Cefiro-Live-Probe", "1")
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if called != tc.allowed {
				t.Fatalf("command reached handler: got %t, want %t", called, tc.allowed)
			}
			if !tc.allowed && w.Code != http.StatusForbidden {
				t.Fatalf("status=%d", w.Code)
			}
		})
	}
}

// The agent refuses a Kubernetes write without a synchronized management
// policy, which the API stamps as the stream owner. The probe stamps the same
// fields on a command the operator posts without them, so drill step 2
// creates its ConfigMap instead of coming back as a not-started
// GITOPS_EXECUTION_DISABLED refusal; a policy the operator set is kept.
func TestProbeStampsTheManagementPolicyLikeTheAPI(t *testing.T) {
	create := func() *v1.Command {
		return &v1.Command{Id: "drill", Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{
			Yaml: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: probe\n  namespace: cefiro-storage-agent-ensayo-example\n"}}}
	}
	cmd := create()
	stampPolicy(cmd)
	if cmd.PolicyRevision <= 0 || commandpolicy.ValidateModes(cmd.ManagementMode, cmd.ResourceManagementModes) != nil || !commandpolicy.AllowsCommand(cmd) {
		t.Fatalf("stamped policy does not admit a Kubernetes write: mode=%q revision=%d", cmd.ManagementMode, cmd.PolicyRevision)
	}
	again := create()
	stampPolicy(again)
	if again.PolicyRevision != cmd.PolicyRevision || again.ManagementMode != cmd.ManagementMode {
		t.Fatal("a replayed command must carry the same policy, or the agent refuses it as stale")
	}
	own := create()
	own.ManagementMode, own.PolicyRevision = "gitops", 7
	stampPolicy(own)
	if own.ManagementMode != "gitops" || own.PolicyRevision != 7 {
		t.Fatalf("operator's policy overwritten: mode=%q revision=%d", own.ManagementMode, own.PolicyRevision)
	}
}
