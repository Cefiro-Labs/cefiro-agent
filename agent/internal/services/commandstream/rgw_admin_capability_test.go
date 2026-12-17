package commandstream

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
)

// TestCapabilitiesAnswerTheAgentNamespaceWithAdminOps: criterion 5, through the
// service's own wiring from the configuration. The namespace is named whenever the
// agent advertises object-storage-v4, with the chart value on or off (D73).
func TestCapabilitiesAnswerTheAgentNamespaceWithAdminOps(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg       *config.Config
		resources ServiceResources
		wantNS    string
		wantCaps  bool
	}{
		"on, wired, namespace known":   {&config.Config{PodNamespace: "cefiro-storage-agent", RGWAdminOpsEnabled: true}, ServiceResources{RGWAdmin: spyRGW{spy: &effectSpy{}}}, "cefiro-storage-agent", true},
		"on, wired, namespace unknown": {&config.Config{RGWAdminOpsEnabled: true}, ServiceResources{RGWAdmin: spyRGW{spy: &effectSpy{}}}, "", false},
		"off, wired":                   {&config.Config{PodNamespace: "cefiro-storage-agent"}, ServiceResources{RGWAdmin: spyRGW{spy: &effectSpy{}}}, "cefiro-storage-agent", false},
		"on, executor not wired":       {&config.Config{PodNamespace: "cefiro-storage-agent", RGWAdminOpsEnabled: true}, ServiceResources{}, "cefiro-storage-agent", false},
		"off and namespace unknown":    {&config.Config{}, ServiceResources{}, "", false},
	} {
		t.Run(name, func(t *testing.T) {
			s := NewService(discardLogger(), nil, nil, nil, tc.cfg, tc.resources, func(string) {})
			got := s.commandDispatcher.Dispatch(capabilitiesCommand("", 0)).GetCapabilitiesResponse()
			assert.Equal(t, tc.wantNS, got.GetAgentNamespace())
			assert.Equal(t, tc.cfg.PodNamespace, got.GetAgentNamespace(), "the namespace follows object-storage-v4, not the chart value")
			assert.Equal(t, tc.wantCaps, contains(got.GetCapabilities(), "rgw-admin-ops-v1"))
			assert.Equal(t, tc.cfg.PodNamespace != "", contains(got.GetCapabilities(), "object-storage-v4"), "object-storage-v4 follows the namespace only")
			assert.Equal(t, tc.wantCaps, contains(s.streamManager.streamCapabilities(), "rgw-admin-ops-v1"), "the stream header agrees")
			assert.Equal(t, tc.cfg.PodNamespace != "", contains(s.streamManager.streamCapabilities(), "object-storage-v4"))
			assert.Equal(t, tc.cfg.PodNamespace != "", contains(got.GetCapabilities(), "object-storage-v5"), "object-storage-v5 follows the namespace, as v4 does, whatever the chart value says")
			assert.Equal(t, tc.cfg.PodNamespace != "", contains(s.streamManager.streamCapabilities(), "object-storage-v5"))
			assert.Equal(t, tc.cfg.PodNamespace != "", contains(got.GetCapabilities(), "object-storage-v6"), "object-storage-v6 follows the namespace, as v5 does, whatever the chart value says")
			assert.Equal(t, tc.cfg.PodNamespace != "", contains(s.streamManager.streamCapabilities(), "object-storage-v6"))
			require.Equal(t, resourcepolicy.CommandScope{AgentNamespace: tc.cfg.PodNamespace}, s.commandDispatcher.writeScope)
		})
	}
}

func contains(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

// openRecorder records the context of every CommandStream the agent opens: its
// outgoing metadata is the header the API reads as the stream's capabilities.
type openRecorder struct {
	v1.AgentCommandClient
	contexts []context.Context
}

func (c *openRecorder) CommandStream(ctx context.Context, _ ...grpc.CallOption) (v1.AgentCommand_CommandStreamClient, error) {
	c.contexts = append(c.contexts, ctx)
	return &bidirectionalCommandStream{recvCh: make(chan *v1.Command, 1)}, nil
}

// TestOpeningCommandStreamCarriesTheNamespaceCapabilities: criterion 35 of
// agent-commands and criterion 4 of rgw-admin-operations. The context the
// service hands to CommandStream, not only the helper behind it, carries
// object-storage-v4 with the namespace known and rgw-admin-ops-v1 with the value
// on and the executor wired. The API stores that header as the connection's
// capabilities, which drive the panel's support and disable_support.
func TestOpeningCommandStreamCarriesTheNamespaceCapabilities(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg       *config.Config
		resources ServiceResources
		wantV4    bool
		wantAdmin bool
	}{
		"value on, wired":   {&config.Config{PodNamespace: "cefiro-storage-agent", RGWAdminOpsEnabled: true}, ServiceResources{RGWAdmin: spyRGW{spy: &effectSpy{}}}, true, true},
		"value off, wired":  {&config.Config{PodNamespace: "cefiro-storage-agent"}, ServiceResources{RGWAdmin: spyRGW{spy: &effectSpy{}}}, true, false},
		"namespace unknown": {&config.Config{RGWAdminOpsEnabled: true}, ServiceResources{RGWAdmin: spyRGW{spy: &effectSpy{}}}, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			client := &openRecorder{}
			s := NewService(discardLogger(), client, nil, nil, tc.cfg, tc.resources, func(string) {})
			_, err := s.streamManager.mgr.Open(context.Background())
			require.NoError(t, err)
			require.Len(t, client.contexts, 1)
			md, ok := metadata.FromOutgoingContext(client.contexts[0])
			require.True(t, ok)
			header := md.Get(agentwire.CommandCapabilitiesHeader)
			assert.Equal(t, tc.wantV4, contains(header, "object-storage-v4"))
			assert.Equal(t, tc.wantV4, contains(header, "object-storage-v5"))
			assert.Equal(t, tc.wantV4, contains(header, "object-storage-v6"))
			assert.Equal(t, tc.wantAdmin, contains(header, "rgw-admin-ops-v1"))
			assert.Contains(t, header, "object-storage-v3", "the fixed capabilities still go out")
		})
	}
}

// TestManagementPolicyV3CapabilityIsInTheOpeningHeader: criterion 37 of
// agent-commands. The opening CommandStream header carries management-policy-v3
// so the API sends the twelve-key policy to this stream.
func TestManagementPolicyV3CapabilityIsInTheOpeningHeader(t *testing.T) {
	client := &openRecorder{}
	s := NewService(discardLogger(), client, nil, nil, &config.Config{PodNamespace: "cefiro-storage-agent"}, ServiceResources{}, func(string) {})
	_, err := s.streamManager.mgr.Open(context.Background())
	require.NoError(t, err)
	require.Len(t, client.contexts, 1)
	md, ok := metadata.FromOutgoingContext(client.contexts[0])
	require.True(t, ok)
	assert.Contains(t, md.Get(agentwire.CommandCapabilitiesHeader), "management-policy-v3")
}
