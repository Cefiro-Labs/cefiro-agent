package handlers

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestErrorResult(t *testing.T) {
	result := ErrorResult("cmd-42", "something failed")
	require.NotNil(t, result)
	assert.Equal(t, "cmd-42", result.GetCommandId())
	errResp := result.GetErrorResponse()
	require.NotNil(t, errResp)
	assert.Equal(t, "something failed", errResp.GetError())
}
