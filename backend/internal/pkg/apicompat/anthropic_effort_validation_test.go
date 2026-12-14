package apicompat

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAnthropicToResponsesDeferredEffortValidation(t *testing.T) {
	// none is forwarded verbatim to upstream when DPPS enables it.
	noneReq := &AnthropicRequest{
		Model:        "gpt-6.1-sol",
		MaxTokens:    1,
		Thinking:     &AnthropicThinking{Type: "disabled"},
		OutputConfig: &AnthropicOutputConfig{Effort: "high"},
	}
	noneConverted, err := AnthropicToResponses(noneReq)
	require.NoError(t, err)
	require.Equal(t, "none", noneConverted.Reasoning.Effort)
	require.Empty(t, noneConverted.Reasoning.Summary)

	// ultra remains locked unless deferred validation is enabled.
	ultraReq := &AnthropicRequest{
		Model:        "gpt-6.1-sol",
		MaxTokens:    1,
		OutputConfig: &AnthropicOutputConfig{Effort: "ultra"},
	}
	_, err = AnthropicToResponses(ultraReq)
	require.Error(t, err)
	_, err = AnthropicToResponsesWithMinOutputTokens(ultraReq, 32)
	require.Error(t, err)
	converted, err := AnthropicToResponsesWithOptions(ultraReq, AnthropicToResponsesOptions{
		MinOutputTokens:                32,
		DeferReasoningEffortValidation: true,
	})
	require.NoError(t, err)
	require.Equal(t, "gpt-6.1-sol", converted.Model)
	require.Equal(t, "ultra", converted.Reasoning.Effort)
	require.Equal(t, 32, *converted.MaxOutputTokens)
}
