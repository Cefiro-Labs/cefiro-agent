package handlers

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/scraper"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/scrapeconfig"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// MockScraperManager simulates scraper.Manager by implementing the full interface.
type MockScraperManager struct {
	mock.Mock
}

func (m *MockScraperManager) ApplyConfig(ctx context.Context, cfgYAML string) error {
	args := m.Called(ctx, cfgYAML)
	return args.Error(0)
}

func (m *MockScraperManager) Run(ctx context.Context) {
	m.Called(ctx)
}

func (m *MockScraperManager) Stop() {
	m.Called()
}

func (m *MockScraperManager) SetResultSender(send func(*pb.CommandResult) error) {
	m.Called(send)
}

func TestHandleSetScrapeConfig(t *testing.T) {
	cmdID := uuid.New().String()
	yamlConfig := scrapeconfig.DefaultYAML
	req := &pb.SetScrapeConfigRequest{YamlConfig: yamlConfig}

	// The scraper refuses the document itself (scraper.RejectedError); the
	// handler answers mutation_not_started with the scraper's message.
	// TestManagerApplyConfigRefusesUnvalidatedYAML proves it changed nothing.
	t.Run("refuses a config outside the pushed-config rules before applying it", func(t *testing.T) {
		sm := scraper.NewManager(slog.New(slog.DiscardHandler))
		result := HandleSetScrapeConfig(context.Background(), cmdID, sm, &pb.SetScrapeConfigRequest{YamlConfig: `
scrape_configs:
  - job_name: 'node'
    static_configs:
      - targets: ['localhost:9100']
`})
		require.NotNil(t, result.GetErrorResponse())
		// The message the handler sent when it validated before the scraper.
		assert.Equal(t, `scrape config rejected: job "node": only kubernetes_sd_configs is allowed, not static`, result.GetErrorResponse().Error)
		assert.True(t, result.MutationNotStarted)
	})

	// Kubelet spec criterion 13: a job that keeps the node's own address with
	// the service-account token would send that token to every kubelet; the
	// whole document is refused, its valid jobs included.
	t.Run("refuses the whole config when a job would send the token to every kubelet", func(t *testing.T) {
		sm := scraper.NewManager(slog.New(slog.DiscardHandler))
		result := HandleSetScrapeConfig(context.Background(), cmdID, sm, &pb.SetScrapeConfigRequest{YamlConfig: yamlConfig + `
  - job_name: kubelet-direct
    scheme: https
    follow_redirects: false
    kubernetes_sd_configs:
      - role: node
    bearer_token_file: /var/run/secrets/kubernetes.io/serviceaccount/token
    tls_config:
      ca_file: /var/run/secrets/kubernetes.io/serviceaccount/ca.crt
    metrics_path: /metrics/cadvisor
`})
		require.NotNil(t, result.GetErrorResponse())
		assert.Contains(t, result.GetErrorResponse().Error, "scrape config rejected: ")
		assert.Contains(t, result.GetErrorResponse().Error, `job "kubelet-direct"`)
		assert.True(t, result.MutationNotStarted)
	})

	t.Run("should apply config and return success message", func(t *testing.T) {
		// Arrange
		mockSM := new(MockScraperManager)
		mockSM.On("ApplyConfig", mock.Anything, yamlConfig).Return(nil).Once()

		// Act
		result := HandleSetScrapeConfig(context.Background(), cmdID, mockSM, req)

		// Assert
		require.NotNil(t, result)
		assert.Equal(t, cmdID, result.CommandId)

		responsePayload := result.GetSetScrapeConfigResponse()
		require.NotNil(t, responsePayload, "Expected a SetScrapeConfigResponse payload")
		assert.Equal(t, "Scrape config applied successfully", responsePayload.Message)

		errorPayload := result.GetErrorResponse()
		assert.Nil(t, errorPayload)

		mockSM.AssertExpectations(t)
	})

	t.Run("should return an error if applying config fails", func(t *testing.T) {
		// Arrange
		mockSM := new(MockScraperManager)
		expectedError := errors.New("invalid YAML provided")
		mockSM.On("ApplyConfig", mock.Anything, yamlConfig).Return(expectedError).Once()

		// Act
		result := HandleSetScrapeConfig(context.Background(), cmdID, mockSM, req)

		// Assert
		require.NotNil(t, result)
		assert.Equal(t, cmdID, result.CommandId)

		errorPayload := result.GetErrorResponse()
		require.NotNil(t, errorPayload, "Expected an ErrorResponse payload")
		assert.Equal(t, expectedError.Error(), errorPayload.Error)
		assert.False(t, result.MutationNotStarted, "only a refusal is known not to have started")

		successPayload := result.GetSetScrapeConfigResponse()
		assert.Nil(t, successPayload)

		mockSM.AssertExpectations(t)
	})
}
