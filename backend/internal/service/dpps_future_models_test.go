//go:build unit

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/stretchr/testify/require"
)

func exactMicroUSD(usd float64) int64 {
	r, ok := new(big.Rat).SetString(strconv.FormatFloat(usd, 'f', 12, 64))
	if !ok {
		r = new(big.Rat).SetFloat64(usd)
	}
	scaled := new(big.Rat).Mul(r, big.NewRat(1_000_000, 1))
	num := scaled.Num()
	den := scaled.Denom()
	q, rem := new(big.Int).QuoRem(num, den, new(big.Int))
	if new(big.Int).Mul(rem, big.NewInt(2)).Cmp(den) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	return q.Int64()
}

func TestDppsLookupFutureGPT6PlusPricing(t *testing.T) {
	custom := &LiteLLMModelPricing{
		InputCostPerToken:  8e-6,
		OutputCostPerToken: 40e-6,
	}
	pricingData := map[string]*LiteLLMModelPricing{
		"gpt-6.3-astra": custom,
	}
	require.Same(t, custom, dppsLookupFutureGPT6PlusPricing(pricingData, "openai/gpt-6.3-astra-xhigh"))
	sol := dppsLookupFutureGPT6PlusPricing(pricingData, "gpt-6.4-sol")
	require.NotNil(t, sol)
	require.InDelta(t, 2e-6, sol.InputCostPerToken, 1e-12)
	astra := dppsLookupFutureGPT6PlusPricing(map[string]*LiteLLMModelPricing{}, "gpt-7-astra")
	require.NotNil(t, astra)
	require.InDelta(t, 8e-6, astra.InputCostPerToken, 1e-12)
	// Unknown future family without explicit entry must not silently inherit Astra tariff.
	require.Nil(t, dppsLookupFutureGPT6PlusPricing(pricingData, "gpt-7-nova"))
	require.Nil(t, dppsLookupFutureGPT6PlusPricing(pricingData, "gpt-6.2-astra"))
}

func TestDppsFutureBillingFallbackGuardAndPriorityRate(t *testing.T) {
	ps := NewPricingService(&config.Config{
		Pricing: config.PricingConfig{
			DataDir:      t.TempDir(),
			FallbackFile: filepath.Join("..", "..", "resources", "model-pricing", "model_prices_and_context_window.json"),
		},
	}, nil)
	bs := NewBillingService(nil, ps)

	// Guard against unknown future family & non-future models in billing fallback.
	require.Nil(t, dppsFutureBillingFallbackPricing(bs.fallbackPrices, "gpt-7-nova"))
	require.Nil(t, dppsFutureBillingFallbackPricing(bs.fallbackPrices, "arbitrary-model"))
	require.Zero(t, openAIModelFastPricingRatio("gpt-7-nova"))

	// Sol uses same published pricing generation across both OpenAI & billing fallback paths.
	solLitellm := dppsLookupFutureGPT6PlusPricing(map[string]*LiteLLMModelPricing{}, "gpt-6.4-sol")
	solBill := dppsFutureBillingFallbackPricing(bs.fallbackPrices, "gpt-6.4-sol")
	require.NotNil(t, solLitellm)
	require.NotNil(t, solBill)
	require.InDelta(t, solLitellm.InputCostPerToken, solBill.InputPricePerToken, 1e-12)
	require.InDelta(t, solLitellm.OutputCostPerToken, solBill.OutputPricePerToken, 1e-12)

	// Preserve explicit CacheCreationPricePerTokenPriority instead of overwriting with base * fastRatio.
	explicitPricing := &PricingService{}
	var err error
	explicitPricing.pricingData, err = explicitPricing.parsePricingData([]byte(`{"gpt-6.3-astra":{"litellm_provider":"openai","input_cost_per_token":0.000008,"output_cost_per_token":0.00004,"cache_creation_input_token_cost":0.00001,"cache_creation_input_token_cost_priority":0.000033}}`))
	require.NoError(t, err)
	explicitBS := NewBillingService(&config.Config{}, explicitPricing)
	gotParsed, err := explicitBS.GetModelPricing("gpt-6.3-astra")
	require.NoError(t, err)
	require.InDelta(t, 33e-6, gotParsed.CacheCreationPricePerTokenPriority, 1e-12)

	// Billing fallback map entry also preserves explicit priority rate when PricingService lacks the model.
	fbBS := NewBillingService(nil, nil)
	fbBS.fallbackPrices["gpt-6.4-astra"] = &ModelPricing{
		InputPricePerToken:                 8e-6,
		OutputPricePerToken:                40e-6,
		CacheCreationPricePerToken:         10e-6,
		CacheCreationPricePerTokenPriority: 33e-6,
		CacheCreationPriceExplicit:         true,
	}
	gotFallback, err := fbBS.GetModelPricing("gpt-6.4-astra")
	require.NoError(t, err)
	require.InDelta(t, 33e-6, gotFallback.CacheCreationPricePerTokenPriority, 1e-12)

	// Explicit zero cache write must stay zero across priority/fast tier even when priority cache price was non-zero.
	zeroPricing := &PricingService{}
	zeroPricing.pricingData, err = zeroPricing.parsePricingData([]byte(`{"gpt-6.3-astra":{"litellm_provider":"openai","input_cost_per_token":0.000008,"output_cost_per_token":0.00004,"cache_creation_input_token_cost":0,"cache_creation_input_token_cost_priority":0.000005}}`))
	require.NoError(t, err)
	zeroBS := NewBillingService(&config.Config{}, zeroPricing)
	for _, tier := range []string{"", "fast", "priority"} {
		cost, cerr := zeroBS.CalculateCostWithServiceTier("openai/gpt-6.3-astra-max", UsageTokens{CacheCreationTokens: 300000}, 1, tier)
		require.NoError(t, cerr)
		require.Zero(t, cost.CacheCreationCost)
	}
}

func TestDppsFutureGPT6PlusEndToEndRoutingAndBilling(t *testing.T) {
	t.Run("normalization and G-16 max effort preservation", func(t *testing.T) {
		require.Equal(t, "gpt-6.3-astra", normalizeKnownOpenAICodexModel("openai/gpt-6.3-astra-xhigh"))
		require.Equal(t, "gpt-7-nova", normalizeKnownOpenAICodexModel("gpt-7-nova-max"))
		require.Equal(t, "gpt-6.3-astra", normalizeCodexModel("openai/gpt-6.3-astra-xhigh"))
		require.True(t, isOpenAIGPT6Model("gpt-6.3-astra"))
		require.True(t, isOpenAIGPT6Model("gpt-7-nova"))
		require.True(t, supportsOpenAIReasoningEffortMax("gpt-6.3-astra"))
		require.True(t, supportsOpenAIReasoningEffortMax("gpt-7-nova"))
		require.Equal(t, "max", normalizeOpenAIReasoningEffortForModel("max", "gpt-6.3-astra"))
		require.Equal(t, "max", normalizeOpenAIReasoningEffortForModel("max", "gpt-7-nova"))
		require.True(t, openai.RequiresResponsesForToolCalls("gpt-6.3-astra"))
		require.True(t, openai.RequiresResponsesForToolCalls("gpt-7-astra"))
		require.True(t, shouldAutoInjectPromptCacheKeyForCompat("gpt-6.3-astra"))
		require.True(t, shouldAutoInjectPromptCacheKeyForCompat("gpt-7-astra"))

		require.Equal(t, "gpt-6.3-astra", NormalizeOpenAICompatRequestedModel("gpt-6.3-astra-max"))
		req := &apicompat.AnthropicRequest{Model: "gpt-6.3-astra-max"}
		applyOpenAICompatModelNormalization(req)
		require.Equal(t, "gpt-6.3-astra", req.Model)
		require.NotNil(t, req.OutputConfig)
		require.Equal(t, "max", req.OutputConfig.Effort)

		oauthAcc := &Account{Platform: PlatformOpenAI, Type: AccountTypeOAuth}
		require.True(t, openAISubscriptionLongContextExempt(oauthAcc, &OpenAIForwardResult{UpstreamModel: "gpt-6.3-astra"}))
		require.True(t, openAISubscriptionLongContextExempt(oauthAcc, &OpenAIForwardResult{UpstreamModel: "gpt-7-astra"}))
		require.False(t, openAISubscriptionLongContextExempt(oauthAcc, &OpenAIForwardResult{UpstreamModel: "gpt-7-nova"}))
	})

	t.Run("sampling and effort validation", func(t *testing.T) {
		body := []byte(`{"model":"gpt-6.3-astra","temperature":0.7,"top_p":0.9,"reasoning":{"effort":"high"}}`)
		out, changed, err := normalizeGPT6ResponsesSampling(body, "gpt-6.3-astra")
		require.NoError(t, err)
		require.True(t, changed)
		require.NotContains(t, string(out), "temperature")
		require.NotContains(t, string(out), "top_p")

		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-astra","reasoning":{"effort":"none"}}`), "gpt-6.3-astra"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-astra","reasoning":{"effort":"minimal"}}`), "gpt-6.3-astra"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-astra","reasoning":{"effort":"ultra"}}`), "gpt-6.3-astra"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-astra","reasoning_effort":"persistent"}`), "gpt-6.3-astra"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-astra-ultra"}`), "gpt-6.3-astra-ultra"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-astra-ultra"}`), "gpt-6.3-astra"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-astra-ultra-2026-04-01"}`), "gpt-6.3-astra"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-astra-none-2026-04-01"}`), "gpt-6.3-astra"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-astra-ultra-unknown"}`), "gpt-6.3-unknown"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-unknown-persistent"}`), "gpt-6.3-unknown"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-astra-none-foo"}`), "gpt-6.3-astra-none-foo"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-none-astra"}`), "gpt-6.3-none-astra"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-terra-astra-none"}`), "gpt-6.3-terra-astra-none"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-7-nova","output_config":{"effort":"ultra"}}`), "gpt-7-nova"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3-astra","reasoning":{"effort":"max"}}`), "gpt-6.3-astra"))

		// Round-8 Finding 7: service entry point preserves raw spelling and applies GPT-6+ checks before legacy handlers.
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-7_nova","reasoning":{"effort":"high"}}`), "gpt-7-nova"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"openai/gpt-7_nova","reasoning":{"effort":"high"}}`), "gpt-7-nova"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.2_astra","reasoning":{"effort":"high"}}`), "gpt-6.2-astra"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3_astra","reasoning":{"effort":"high"}}`), "gpt-6.3-astra"))
		for _, allowedEff := range []string{"none", "minimal"} {
			require.NoError(t, validateGPT61RawEffort([]byte(fmt.Sprintf(`{"model":"gpt-6.3_astra","reasoning":{"effort":%q}}`, allowedEff)), "gpt-6.3-astra"), allowedEff)
			require.NoError(t, validateGPT61RawEffort([]byte(fmt.Sprintf(`{"model":"gpt-6.2_astra","reasoning":{"effort":%q}}`, allowedEff)), "gpt-6.2-astra"), allowedEff)
		}
		for _, disallowedEff := range []string{"ultra", "persistent"} {
			require.Error(t, validateGPT61RawEffort([]byte(fmt.Sprintf(`{"model":"gpt-6.3_astra","reasoning":{"effort":%q}}`, disallowedEff)), "gpt-6.3-astra"), disallowedEff)
		}
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3__astra","reasoning":{"effort":"high"}}`), "gpt-6.3-astra"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.3_-astra","reasoning":{"effort":"high"}}`), "gpt-6.3-astra"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.2-nova.preview","reasoning":{"effort":"high"}}`), "gpt-6.2-nova.preview"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.2-nova.preview","reasoning":{"effort":"high"}}`), "gpt-6.2-nova"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.2-unknown","reasoning":{"effort":"high"}}`), "gpt-6.2-unknown"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.2-terra-astra","reasoning":{"effort":"high"}}`), "gpt-6.2-terra-astra"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.2-codex-auto","reasoning":{"effort":"high"}}`), "gpt-6.2-codex-auto"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.2-nova","reasoning":{"effort":"persistent"}}`), "gpt-6.2-nova"))
		require.Error(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.2-nova","reasoning_effort":"ultra"}`), "gpt-6.2-nova"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.2-nova","reasoning":{"effort":"high"}}`), "gpt-6.2-nova"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-7-nova_v2","reasoning":{"effort":"high"}}`), "gpt-7-nova-v2"))

		// Round-9 Finding 6, 7 & 8: duplicate JSON keys, .0 minor versions, independent legacy restrictions,
		// G-04 redacted error strings, and date-qualified compat effort extraction.
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.0-luna","reasoning":{"effort":"high"}}`), "gpt-6.0-luna"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-7.0-nova","reasoning":{"effort":"high"}}`), "gpt-7.0-nova"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6-astra-minimal","reasoning":{"effort":"high"}}`), "gpt-7-nova"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6-astra-minimal","reasoning":{"effort":"high"}}`), "gpt-6-sol"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.1-sol-none","reasoning":{"effort":"high"}}`), "gpt-7-nova"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6.1-sol-none"}`), "gpt-6-sol"))

		for _, dupBody := range []string{
			`{"model":"gpt-6.3-astra","reasoning":{"effort":"high","effort":"ultra"}}`,
			`{"model":"gpt-6.3-astra","reasoning":{"effort":"high"},"reasoning":{"effort":"none"}}`,
			`{"model":"gpt-6.3-astra","reasoning_effort":"high","Reasoning_Effort":"ultra"}`,
			`{"model":"gpt-6.3-astra","model":"gpt-6.3-astra-ultra"}`,
			`{"model":"gpt-6.3-astra","output_config":{"effort":"high","effort":"none"}}`,
		} {
			require.Error(t, validateGPT61RawEffort([]byte(dupBody), "gpt-6.3-astra"), dupBody)
		}

		reqDateMax := &apicompat.AnthropicRequest{Model: "gpt-6.3-astra-2026-08-01-max"}
		applyOpenAICompatModelNormalization(reqDateMax)
		require.Equal(t, "gpt-6.3-astra", reqDateMax.Model)
		require.NotNil(t, reqDateMax.OutputConfig)
		require.Equal(t, "max", reqDateMax.OutputConfig.Effort)

		reqDateOnly := &apicompat.AnthropicRequest{Model: "gpt-6.3-astra-2026-08-01"}
		applyOpenAICompatModelNormalization(reqDateOnly)
		require.Equal(t, "gpt-6.3-astra", reqDateOnly.Model)
		require.Nil(t, reqDateOnly.OutputConfig)

		reqCompactMax := &apicompat.AnthropicRequest{Model: "gpt-6.3-astra-max-openai-compact"}
		applyOpenAICompatModelNormalization(reqCompactMax)
		require.Equal(t, "gpt-6.3-astra", reqCompactMax.Model)
		require.NotNil(t, reqCompactMax.OutputConfig)
		require.Equal(t, "max", reqCompactMax.OutputConfig.Effort)

		reqDateExplicit := &apicompat.AnthropicRequest{
			Model:        "gpt-6.3-astra-2026-08-01-max",
			OutputConfig: &apicompat.AnthropicOutputConfig{Effort: "low"},
		}
		applyOpenAICompatModelNormalization(reqDateExplicit)
		require.Equal(t, "gpt-6.3-astra", reqDateExplicit.Model)
		require.NotNil(t, reqDateExplicit.OutputConfig)
		require.Equal(t, "low", reqDateExplicit.OutputConfig.Effort)

		// Round-10 Findings 6, 7 & 8 (G-16, D-240): Unicode simple case folding (\u017F) in both member
		// orders, unapproved legacy Sol rejection, and shared date/effort compat normalization.
		for _, unicodeFoldBody := range []string{
			`{"model":"gpt-6.3-astra","reasoning":{"effort":"high"},"rea\u017Foning":{"effort":"ultra"}}`,
			`{"model":"gpt-6.3-astra","rea\u017Foning":{"effort":"ultra"},"reasoning":{"effort":"high"}}`,
			`{"model":"gpt-6.3-astra","reasoning_effort":"high","rea\u017Foning_effort":"ultra"}`,
			`{"model":"gpt-6.3-astra","rea\u017Foning_effort":"ultra","reasoning_effort":"high"}`,
			`{"model":"gpt-6.3-astra","rea\u017Foning":{"effort":"ultra"}}`,
			`{"model":"gpt-6.3-astra","reasoning":{"effort":"high"},"rea\u017Foning":{"effort":"none"}}`,
		} {
			require.Error(t, validateGPT61RawEffort([]byte(unicodeFoldBody), "gpt-6.3-astra"), unicodeFoldBody)
		}
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6-preview-sol-none","reasoning":{"effort":"high"}}`), "gpt-6-sol"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6-preview-sol","reasoning":{"effort":"none"}}`), "gpt-6-sol"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6-sol-minimal","reasoning":{"effort":"high"}}`), "gpt-6-sol"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6-sol","reasoning":{"effort":"minimal"}}`), "gpt-6-sol"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"gpt-6-sol","reasoning":{"effort":"none"}}`), "gpt-6-sol"))
		require.NoError(t, validateGPT61RawEffort([]byte(`{"model":"my-alias","reasoning":{"effort":"minimal"}}`), "gpt-6.1-sol"))
		for _, fx := range []struct{ raw, wantBase string }{
			{"gpt-6.3-astra-2026-08-01-max", "gpt-6.3-astra"},
			{"gpt-6.3-astra-max-2026-08-01", "gpt-6.3-astra"},
			{"gpt-7.0-nova-2026-09-01-max", "gpt-7.0-nova"},
		} {
			reqFx := &apicompat.AnthropicRequest{Model: fx.raw}
			applyOpenAICompatModelNormalization(reqFx)
			require.Equal(t, fx.wantBase, reqFx.Model, fx.raw)
			require.NotNil(t, reqFx.OutputConfig, fx.raw)
			require.Equal(t, "max", reqFx.OutputConfig.Effort, fx.raw)
		}
	})

	t.Run("embedded pricing and exact micro-USD settlement calculations", func(t *testing.T) {
		ps := NewPricingService(&config.Config{
			Pricing: config.PricingConfig{
				DataDir:      t.TempDir(),
				FallbackFile: filepath.Join("..", "..", "resources", "model-pricing", "model_prices_and_context_window.json"),
			},
		}, nil)
		require.NoError(t, ps.useFallbackPricing())
		bs := NewBillingService(nil, ps)

		for _, model := range []string{"gpt-6.3-astra", "gpt-7-astra"} {
			// Exact integer settlement check (G-03) below 272k long-context threshold:
			// 50k input ($0.40) + 50k output ($2.00) + 50k cache write ($0.50) + 50k cache read ($0.02) = $2.92 (2,920,000 micro-USD).
			baseCost, err := bs.CalculateCostWithServiceTier(model, UsageTokens{
				InputTokens:         50_000,
				OutputTokens:        50_000,
				CacheCreationTokens: 50_000,
				CacheReadTokens:     50_000,
			}, 1, "")
			require.NoError(t, err, model)
			require.False(t, baseCost.LongContextBillingApplied, model)
			require.Equal(t, int64(400_000), exactMicroUSD(baseCost.InputCost), model)
			require.Equal(t, int64(2_000_000), exactMicroUSD(baseCost.OutputCost), model)
			require.Equal(t, int64(500_000), exactMicroUSD(baseCost.CacheCreationCost), model)
			require.Equal(t, int64(20_000), exactMicroUSD(baseCost.CacheReadCost), model)
			require.Equal(t, int64(2_920_000), exactMicroUSD(baseCost.TotalCost), model)

			// Priority tier (2x base/cache_write/cache_read): 50k each -> $0.80 + $4.00 + $1.00 + $0.04 = $5.84 (5,840,000 micro-USD).
			prioCost, err := bs.CalculateCostWithServiceTier(model, UsageTokens{
				InputTokens:         50_000,
				OutputTokens:        50_000,
				CacheCreationTokens: 50_000,
				CacheReadTokens:     50_000,
			}, 1, "priority")
			require.NoError(t, err, model)
			require.False(t, prioCost.LongContextBillingApplied, model)
			require.Equal(t, int64(800_000), exactMicroUSD(prioCost.InputCost), model)
			require.Equal(t, int64(4_000_000), exactMicroUSD(prioCost.OutputCost), model)
			require.Equal(t, int64(1_000_000), exactMicroUSD(prioCost.CacheCreationCost), model)
			require.Equal(t, int64(40_000), exactMicroUSD(prioCost.CacheReadCost), model)
			require.Equal(t, int64(5_840_000), exactMicroUSD(prioCost.TotalCost), model)

			// Exact OpenAI exclusive long-context boundary (totalInputTokens > 272,000):
			// At 272,000 input + 1,000 output -> base rate (no long-context multiplier).
			atBoundaryCost, err := bs.CalculateCostWithServiceTier(model, UsageTokens{
				InputTokens:  272_000,
				OutputTokens: 1_000,
			}, 1, "")
			require.NoError(t, err, model)
			require.False(t, atBoundaryCost.LongContextBillingApplied, model)
			require.Equal(t, int64(2_176_000), exactMicroUSD(atBoundaryCost.InputCost), model)
			require.Equal(t, int64(40_000), exactMicroUSD(atBoundaryCost.OutputCost), model)
			require.Equal(t, int64(2_216_000), exactMicroUSD(atBoundaryCost.TotalCost), model)

			// At 272,001 input + 1,000 output -> 2x input ($16/1M) & 1.5x output ($60/1M).
			overBoundaryCost, err := bs.CalculateCostWithServiceTier(model, UsageTokens{
				InputTokens:  272_001,
				OutputTokens: 1_000,
			}, 1, "")
			require.NoError(t, err, model)
			require.True(t, overBoundaryCost.LongContextBillingApplied, model)
			require.Equal(t, int64(4_352_016), exactMicroUSD(overBoundaryCost.InputCost), model)
			require.Equal(t, int64(60_000), exactMicroUSD(overBoundaryCost.OutputCost), model)
			require.Equal(t, int64(4_412_016), exactMicroUSD(overBoundaryCost.TotalCost), model)

			// Long context well past threshold (300,000 input + 100,000 output): 2x input ($16/1M) & 1.5x output ($60/1M).
			lcCost, err := bs.CalculateCostWithServiceTier(model, UsageTokens{
				InputTokens:  300_000,
				OutputTokens: 100_000,
			}, 1, "")
			require.NoError(t, err, model)
			require.True(t, lcCost.LongContextBillingApplied, model)
			require.Equal(t, int64(4_800_000), exactMicroUSD(lcCost.InputCost), model)
			require.Equal(t, int64(6_000_000), exactMicroUSD(lcCost.OutputCost), model)
			require.Equal(t, int64(10_800_000), exactMicroUSD(lcCost.TotalCost), model)
		}
		require.Equal(t, "0.177.3", codexCLIVersion)
	})
}

func TestDppsServiceCatalogCache_Delayed304AndAsyncLiveFlag(t *testing.T) {
	c := &dppsServiceCatalogCache{entries: make(map[string]dppsCatalogEntry)}
	key := "acct-overlap"

	// Seed version 1 (clean, complete).
	c.set(key, dppsCatalogEntry{
		resp:         &OpenAIModelsResponse{Body: []byte(`{"models":[{"slug":"gpt-6.3-v1"}]}`), ETag: `"v1"`},
		upstreamETag: `"up-v1"`,
		complete:     true,
	}, time.Now())

	// Delayed 304 fetch captures v1 ETag, pauses, while a newer incomplete 200 (v2) commits.
	entered304 := make(chan struct{})
	release304 := make(chan struct{})
	err304Ch := make(chan error, 1)
	go func() {
		_, _, err := c.refreshLive(context.Background(), key, 0, 0, func(_ context.Context, ifNoneMatch string) (*dppsCatalogEntry, error) {
			require.Equal(t, `"up-v1"`, ifNoneMatch)
			close(entered304)
			<-release304
			return &dppsCatalogEntry{resp: &OpenAIModelsResponse{NotModified: true}}, nil
		})
		err304Ch <- err
	}()
	<-entered304

	// Newer incomplete 200 overwrites cache to version 2 while delayed 304 is in flight.
	v2Body := []byte(`{"models":[{"slug":"gpt-6.3-v2"}]}`)
	_, liveV2, errV2 := c.refreshLive(context.Background(), key, 0, 0, func(context.Context, string) (*dppsCatalogEntry, error) {
		return &dppsCatalogEntry{
			resp:         &OpenAIModelsResponse{Body: v2Body, ETag: `"v2"`},
			upstreamETag: `"up-v2"`,
			complete:     false,
		}, nil
	})
	require.NoError(t, errV2)
	require.True(t, liveV2)

	// Unblock delayed 304: must return live == false and cache must retain v2 incomplete entry.
	close(release304)
	err304Ch2 := make(chan bool, 1)
	_ = err304Ch2
	require.NoError(t, <-err304Ch)
	got, state := c.get(key, time.Now())
	require.Equal(t, dppsCatalogCacheFresh, state)
	require.False(t, got.complete)
	require.Equal(t, string(v2Body), string(got.resp.Body))

	// Delayed 304 must return live == false cleanly when v2 superseded it.
	c2 := &dppsServiceCatalogCache{entries: make(map[string]dppsCatalogEntry)}
	c2.set(key, dppsCatalogEntry{
		resp:         &OpenAIModelsResponse{Body: []byte(`{"models":[{"slug":"gpt-6.3-v1"}]}`), ETag: `"v1"`},
		upstreamETag: `"up-v1"`,
		complete:     true,
	}, time.Now())
	ent304b := make(chan struct{})
	rel304b := make(chan struct{})
	res304Ch := make(chan bool, 1)
	go func() {
		_, live, err := c2.refreshLive(context.Background(), key, 0, 0, func(context.Context, string) (*dppsCatalogEntry, error) {
			close(ent304b)
			<-rel304b
			return &dppsCatalogEntry{resp: &OpenAIModelsResponse{NotModified: true}}, nil
		})
		require.NoError(t, err)
		res304Ch <- live
	}()
	<-ent304b
	_, liveNew, errNew := c2.refreshLive(context.Background(), key, 0, 0, func(context.Context, string) (*dppsCatalogEntry, error) {
		return &dppsCatalogEntry{resp: &OpenAIModelsResponse{Body: v2Body, ETag: `"v2"`}, upstreamETag: `"up-v2"`, complete: false}, nil
	})
	require.NoError(t, errNew)
	require.True(t, liveNew)
	close(rel304b)
	require.False(t, <-res304Ch)

	// Evicted v2 + delayed 304 for v1 must NOT reinstall v1 and must return live == false.
	c2.mu.Lock()
	delete(c2.entries, key)
	c2.mu.Unlock()
	ent304Ev := make(chan struct{})
	rel304Ev := make(chan struct{})
	res304Ev := make(chan bool, 1)
	c2.set(key, dppsCatalogEntry{
		resp:         &OpenAIModelsResponse{Body: []byte(`{"models":[{"slug":"gpt-6.3-v1"}]}`), ETag: `"v1"`},
		upstreamETag: `"up-v1"`,
		complete:     true,
	}, time.Now())
	go func() {
		_, live, err := c2.refreshLive(context.Background(), key, 0, 0, func(context.Context, string) (*dppsCatalogEntry, error) {
			close(ent304Ev)
			<-rel304Ev
			return &dppsCatalogEntry{resp: &OpenAIModelsResponse{NotModified: true}}, nil
		})
		require.NoError(t, err)
		res304Ev <- live
	}()
	<-ent304Ev
	_, _, _ = c2.refreshLive(context.Background(), key, 0, 0, func(context.Context, string) (*dppsCatalogEntry, error) {
		return &dppsCatalogEntry{resp: &OpenAIModelsResponse{Body: v2Body, ETag: `"v2"`}, upstreamETag: `"up-v2"`, complete: false}, nil
	})
	c2.mu.Lock()
	delete(c2.entries, key)
	c2.mu.Unlock()
	close(rel304Ev)
	require.False(t, <-res304Ev)
	_, evState := c2.get(key, time.Now())
	require.Equal(t, dppsCatalogCacheMiss, evState)

	// Older 200 completing after newer 200 must return live == false and keep newer entry.
	entOld200 := make(chan struct{})
	relOld200 := make(chan struct{})
	oldLiveCh := make(chan bool, 1)
	go func() {
		entry, live, err := c2.refreshLive(context.Background(), key, 0, 0, func(context.Context, string) (*dppsCatalogEntry, error) {
			close(entOld200)
			<-relOld200
			return &dppsCatalogEntry{resp: &OpenAIModelsResponse{Body: []byte(`{"models":[{"slug":"gpt-6.3-old"}]}`), ETag: `"old"`}, upstreamETag: `"up-old"`, complete: true}, nil
		})
		require.NoError(t, err)
		require.Equal(t, string(v2Body), string(entry.resp.Body))
		oldLiveCh <- live
	}()
	<-entOld200
	_, liveFast, errFast := c2.refreshLive(context.Background(), key, 0, 0, func(context.Context, string) (*dppsCatalogEntry, error) {
		return &dppsCatalogEntry{resp: &OpenAIModelsResponse{Body: v2Body, ETag: `"v2"`}, upstreamETag: `"up-v2"`, complete: false}, nil
	})
	require.NoError(t, errFast)
	require.True(t, liveFast)
	close(relOld200)
	require.False(t, <-oldLiveCh)
	gotFast, fastState := c2.get(key, time.Now())
	require.Equal(t, dppsCatalogCacheFresh, fastState)
	require.Equal(t, string(v2Body), string(gotFast.resp.Body))

	// refreshAsync inner fresh check must report live == false.
	calledFetch := false
	res := <-c.refreshAsync(key, 0, 0, func(context.Context, string) (*dppsCatalogEntry, error) {
		calledFetch = true
		return nil, nil
	})
	require.NoError(t, res.Err)
	cr, ok := res.Val.(dppsCatalogRefreshResult)
	require.True(t, ok)
	require.False(t, cr.live)
	require.False(t, calledFetch)

	// 1. Same-version eviction: v1 evicted without v2 installed; delayed 304 must return live == false and NOT reinstall v1.
	cSameEv := &dppsServiceCatalogCache{entries: make(map[string]dppsCatalogEntry)}
	cSameEv.set(key, dppsCatalogEntry{
		resp:         &OpenAIModelsResponse{Body: []byte(`{"models":[{"slug":"gpt-6.3-v1"}]}`), ETag: `"v1"`},
		upstreamETag: `"up-v1"`,
		complete:     true,
	}, time.Now())
	entSame := make(chan struct{})
	relSame := make(chan struct{})
	sameEvLive := make(chan bool, 1)
	go func() {
		_, live, err := cSameEv.refreshLive(context.Background(), key, 0, 0, func(context.Context, string) (*dppsCatalogEntry, error) {
			close(entSame)
			<-relSame
			return &dppsCatalogEntry{resp: &OpenAIModelsResponse{NotModified: true}}, nil
		})
		require.NoError(t, err)
		sameEvLive <- live
	}()
	<-entSame
	cSameEv.mu.Lock()
	delete(cSameEv.entries, key)
	cSameEv.mu.Unlock()
	close(relSame)
	require.False(t, <-sameEvLive)
	_, sameState := cSameEv.get(key, time.Now())
	require.Equal(t, dppsCatalogCacheMiss, sameState)

	// 2. Map compaction while an older 200 fetch is still in flight must preserve its keyFetchSeq fence.
	cCompact := &dppsServiceCatalogCache{entries: make(map[string]dppsCatalogEntry)}
	compKey := "acct-compact"
	seq1 := cCompact.beginFetchSeq(compKey)
	defer cCompact.endFetchSeq(compKey)
	seq2 := cCompact.beginFetchSeq(compKey)
	_, wroteSeq2, rejSeq2 := cCompact.setIfNotSuperseded(compKey, seq2, dppsCatalogEntry{
		resp: &OpenAIModelsResponse{Body: v2Body, ETag: `"v2"`},
	}, time.Now())
	cCompact.endFetchSeq(compKey)
	require.True(t, wroteSeq2)
	require.False(t, rejSeq2)
	for i := 0; i <= openAIModelsCacheMaxEntries*4+10; i++ {
		cCompact.set(fmt.Sprintf("filler-%d", i), dppsCatalogEntry{
			resp: &OpenAIModelsResponse{Body: []byte(`{"models":[]}`)},
		}, time.Now())
	}
	_, wroteLateSeq1, rejLateSeq1 := cCompact.setIfNotSuperseded(compKey, seq1, dppsCatalogEntry{
		resp: &OpenAIModelsResponse{Body: []byte(`{"models":[{"slug":"gpt-6.3-v1"}]}`), ETag: `"v1"`},
	}, time.Now())
	require.False(t, wroteLateSeq1)
	require.False(t, rejLateSeq1)
	_, compState := cCompact.get(compKey, time.Now())
	require.Equal(t, dppsCatalogCacheMiss, compState)

	// 3. Uncacheable oversized body:
	// (a) older oversized finishing AFTER newer cacheable returns live == false and keeps newer entry resident;
	cBig := &dppsServiceCatalogCache{entries: make(map[string]dppsCatalogEntry)}
	bigKey := "acct-oversized"
	bigBody := bytes.Repeat([]byte("a"), openAIModelsCacheBodyLimit+1)
	bigSeq1 := cBig.beginFetchSeq(bigKey)
	bigSeq2 := cBig.beginFetchSeq(bigKey)
	_, wroteNew, rejNew := cBig.setIfNotSuperseded(bigKey, bigSeq2, dppsCatalogEntry{
		resp: &OpenAIModelsResponse{Body: v2Body, ETag: `"v2"`},
	}, time.Now())
	cBig.endFetchSeq(bigKey)
	require.True(t, wroteNew)
	require.False(t, rejNew)
	_, wroteOldBig, rejOldBig := cBig.setIfNotSuperseded(bigKey, bigSeq1, dppsCatalogEntry{
		resp: &OpenAIModelsResponse{Body: bigBody, ETag: `"big"`},
	}, time.Now())
	cBig.endFetchSeq(bigKey)
	require.False(t, wroteOldBig)
	require.False(t, rejOldBig)
	gotAfterBig, stateAfterBig := cBig.get(bigKey, time.Now())
	require.Equal(t, dppsCatalogCacheFresh, stateAfterBig)
	require.Equal(t, string(v2Body), string(gotAfterBig.resp.Body))

	// (b) newer oversized finishing BEFORE older normal clears stale entry, returns live == true, and older normal returns live == false.
	bigKeyB := "acct-oversized-b"
	bSeq1 := cBig.beginFetchSeq(bigKeyB)
	cBig.set(bigKeyB, dppsCatalogEntry{resp: &OpenAIModelsResponse{Body: []byte(`{"models":[{"slug":"stale"}]}`)}}, time.Now())
	bSeq2 := cBig.beginFetchSeq(bigKeyB)
	_, wroteNewBig, rejNewBig := cBig.setIfNotSuperseded(bigKeyB, bSeq2, dppsCatalogEntry{
		resp: &OpenAIModelsResponse{Body: bigBody, ETag: `"big2"`},
	}, time.Now())
	cBig.endFetchSeq(bigKeyB)
	require.True(t, wroteNewBig)
	require.False(t, rejNewBig)
	_, clearedState := cBig.get(bigKeyB, time.Now())
	require.Equal(t, dppsCatalogCacheMiss, clearedState)
	_, wroteLateNormal, rejLateNormal := cBig.setIfNotSuperseded(bigKeyB, bSeq1, dppsCatalogEntry{
		resp: &OpenAIModelsResponse{Body: []byte(`{"models":[{"slug":"old"}]}`)},
	}, time.Now())
	cBig.endFetchSeq(bigKeyB)
	require.False(t, wroteLateNormal)
	require.False(t, rejLateNormal)
	_, bFinalState := cBig.get(bigKeyB, time.Now())
	require.Equal(t, dppsCatalogCacheMiss, bFinalState)

	// (c) Distinct oversized keys must retire their nonresident sequence fences in endFetchSeq.
	for i := 0; i < 20; i++ {
		okKey := fmt.Sprintf("acct-oversized-distinct-%d", i)
		okSeq := cBig.beginFetchSeq(okKey)
		_, okWrote, okRej := cBig.setIfNotSuperseded(okKey, okSeq, dppsCatalogEntry{
			resp: &OpenAIModelsResponse{Body: bigBody, ETag: fmt.Sprintf(`"big-%d"`, i)},
		}, time.Now())
		require.True(t, okWrote)
		require.False(t, okRej)
		cBig.endFetchSeq(okKey)
	}
	cBig.mu.Lock()
	require.Equal(t, 1, len(cBig.entries))
	require.Equal(t, len(cBig.entries), len(cBig.keyFetchSeq))
	require.Equal(t, len(cBig.entries), len(cBig.keyVersion))
	require.Equal(t, 0, len(cBig.keyRejectedSeq))
	require.Empty(t, cBig.inFlight)
	cBig.mu.Unlock()

	// 4. Definitive rejection sets keyRejectedSeq so delayed 200 and delayed 304 return rejected==true
	// (distinct from ordinary LRU eviction) even across compaction while in-flight, and endFetchSeq cleans up.
	cRej := &dppsServiceCatalogCache{entries: make(map[string]dppsCatalogEntry)}
	rejKey := "acct-def-rej"
	v1Entry := dppsCatalogEntry{
		resp:         &OpenAIModelsResponse{Body: []byte(`{"models":[{"slug":"gpt-6.3-v1"}]}`), ETag: `"v1"`},
		upstreamETag: `"up-v1"`,
		complete:     true,
		version:      1,
		fetchSeq:     1,
	}
	cRej.set(rejKey, v1Entry, time.Now())
	old200Seq := cRej.beginFetchSeq(rejKey)
	old304Seq := cRej.beginFetchSeq(rejKey)
	defRejSeq := cRej.beginFetchSeq(rejKey)
	cRej.invalidateIfNotSuperseded(rejKey, 901, 902, defRejSeq)
	cRej.endFetchSeq(rejKey)
	for i := 0; i <= openAIModelsCacheMaxEntries*4+10; i++ {
		cRej.set(fmt.Sprintf("rej-filler-%d", i), dppsCatalogEntry{
			resp: &OpenAIModelsResponse{Body: []byte(`{"models":[]}`)},
		}, time.Now())
	}
	got200, wrote200, isRej200 := cRej.setIfNotSuperseded(rejKey, old200Seq, dppsCatalogEntry{
		resp: &OpenAIModelsResponse{Body: []byte(`{"models":[{"slug":"gpt-6.3-retired"}]}`), ETag: `"old200"`},
	}, time.Now())
	require.Nil(t, got200)
	require.False(t, wrote200)
	require.True(t, isRej200)
	cRej.endFetchSeq(rejKey)

	got304, wrote304, isRej304 := cRej.renewIfVersion(rejKey, v1Entry.version, old304Seq, v1Entry, time.Now())
	require.Nil(t, got304)
	require.False(t, wrote304)
	require.True(t, isRej304)
	cRej.endFetchSeq(rejKey)
	cRej.mu.Lock()
	_, hasRejFence := cRej.keyRejectedSeq[rejKey]
	require.False(t, hasRejFence)
	require.Equal(t, defRejSeq, cRej.accountRejectSeq[901])
	require.Equal(t, defRejSeq, cRej.accountRejectSeq[902])
	cRej.mu.Unlock()
}

func TestDppsCanonicalJSONNumberStrings_GrammarScaleAndZeroExponent(t *testing.T) {
	for _, bad := range []string{"", "1e", "1.", ".5", "01", "+1", "1.2.3", "0e999999999", "0e257", "0e-257"} {
		_, ok := dppsCanonicalJSONNumberStrings(bad)
		require.False(t, ok, "expected fail-closed ok=false for %q", bad)
	}

	cFrac, ok := dppsCanonicalJSONNumberStrings("1.2300e-1")
	require.True(t, ok)
	require.Contains(t, cFrac, "0.123")
	require.Contains(t, cFrac, "0.12300")
	require.True(t, dppsNumberContainsAnySecret(json.Number("1.2300e-1"), []string{"12300"}))

	cInt, ok := dppsCanonicalJSONNumberStrings("1.23400e3")
	require.True(t, ok)
	require.Contains(t, cInt, "1234")
	require.Contains(t, cInt, "1234.00")
	require.True(t, dppsNumberContainsAnySecret(json.Number("1.23400e3"), []string{"1234.00"}))

	cZero, ok := dppsCanonicalJSONNumberStrings("0.00")
	require.True(t, ok)
	require.Contains(t, cZero, "0")
	require.Contains(t, cZero, "0.00")
	require.False(t, dppsNumberContainsAnySecret(json.Number("0.00"), []string{"12300", "1234.00"}))
}

func TestDppsEffectiveAuthSecrets_RetainsShortExactCredentials(t *testing.T) {
	acc := &Account{
		ID:       91,
		Platform: PlatformOpenAI,
		Type:     AccountTypeAPIKey,
		Credentials: map[string]any{
			"api_key":                 "sk-valid-long-key",
			"header_override_enabled": true,
			"header_overrides": map[string]string{
				"x-tenant-auth": "k9x",
			},
		},
	}
	secrets := DppsEffectiveAuthSecrets(acc, acc, "", nil)
	require.Contains(t, secrets, "k9x")
	require.True(t, DppsIDContainsAnySecret("k9x", secrets))
	require.True(t, DppsIDContainsAnySecret("K9X", secrets))
	require.True(t, DppsIDContainsAnySecret("openai/k9x", secrets))
	require.True(t, DppsIDContainsAnySecret("openai/K9X", secrets))
	require.True(t, DppsIDContainsAnySecret("vendor/openai/k9x", secrets))
	require.False(t, DppsIDContainsAnySecret("gpt-6.3-k9x", secrets))
	require.False(t, DppsIDContainsAnySecret("openai/gpt-6.3-k9x", secrets))
	require.False(t, DppsIDContainsAnySecret("gpt-6.3-astra", secrets))
}

func TestDppsCodexManifestSanitizesURLUserinfoColdAndCached(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"manifest-urlinfo-v1"`)
		_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-astra","display_name":"GPT-6.3 Astra","description":"See https://user:demo-pass@example.invalid/model and //reluser:rel-pass@example.invalid/model","docs":"https://docs.example.invalid/models/@latest","reldocs":"//docs.example.invalid/models/@latest","api_keys":["val-aaa-one"],"api_tokens":["val-bbb-two"],"jwt_tokens":["val-ccc-six"],"upstream_api_tokens":["val-ddd-four"],"passwds":["val-eee-five"],"max_output_tokens":16384,"meta":{"ref":"https://u2:demo-pass@example.invalid/n","relref":"//rel2:rel-pass@example.invalid/n","https://u3:demo-pass@example.invalid/k":"v","//rel3:rel-pass@example.invalid/k":"v"}}],"notice":"https://u4:demo-pass@example.invalid/env","relnotice":"//rel4:rel-pass@example.invalid/env","https://u5:demo-pass@example.invalid/ek":"v","//rel5:rel-pass@example.invalid/ek":"v","api_keys":["env-val-one"],"api_tokens":["env-val-two"],"jwt_tokens":["env-val-six"],"upstream_api_tokens":["env-val-four"],"passwds":["env-val-five"]}`))
	}))
	defer srv.Close()
	t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

	svc := NewOpenAIGatewayService(
		nil, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple},
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	acc := &Account{
		ID:          98,
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		Credentials: map[string]any{"access_token": "tok-urlinfo-manifest"},
	}
	assertClean := func(resp *OpenAIModelsResponse) {
		t.Helper()
		body := string(resp.Body)
		require.Contains(t, body, `"gpt-6.3-astra"`)
		require.Contains(t, body, `"GPT-6.3 Astra"`)
		require.Contains(t, body, `"max_output_tokens":16384`)
		require.Contains(t, body, `https://docs.example.invalid/models/@latest`)
		require.Contains(t, body, `//docs.example.invalid/models/@latest`)
		for _, bad := range []string{
			"demo-pass", "rel-pass", "user:demo-pass", "u2:demo-pass", "u3:demo-pass", "u4:demo-pass", "u5:demo-pass",
			"reluser:rel-pass", "rel2:rel-pass", "rel3:rel-pass", "rel4:rel-pass", "rel5:rel-pass",
			"val-aaa-one", "val-bbb-two", "val-ccc-six", "val-ddd-four", "val-eee-five",
			"env-val-one", "env-val-two", "env-val-six", "env-val-four", "env-val-five",
			`"api_keys"`, `"api_tokens"`, `"jwt_tokens"`, `"upstream_api_tokens"`, `"passwds"`,
		} {
			require.NotContains(t, body, bad)
		}
	}

	cold, liveCold, _, _, errCold := svc.DppsFetchCodexModelsManifestWithSeq(context.Background(), acc, "", "", false)
	require.NoError(t, errCold)
	require.True(t, liveCold)
	assertClean(cold)

	warm, liveWarm, _, _, errWarm := svc.DppsFetchCodexModelsManifestWithSeq(context.Background(), acc, "", "", false)
	require.NoError(t, errWarm)
	require.False(t, liveWarm)
	assertClean(warm)
	require.EqualValues(t, 1, calls.Load())
}

func TestDppsCodexManifestReasoningSanitizationPreservesInvalidityColdAndCached(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"manifest-lvlsan-v1"`)
		_, _ = w.Write([]byte(`{"models":[` +
			`{"slug":"gpt-6.3-badlvl-str","supported_reasoning_levels":["sk-secret12345678"]},` +
			`{"slug":"gpt-6.3-badlvl-url","supported_reasoning_levels":["//u:rel-pass@example.invalid/x"]},` +
			`{"slug":"gpt-6.3-badlvl-mixed","supported_reasoning_levels":[{"effort":"high"},"sk-secret12345678"]},` +
			`{"slug":"gpt-6.3-oklvl-empty","supported_reasoning_levels":[]}` +
			`]}`))
	}))
	defer srv.Close()
	t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

	svc := NewOpenAIGatewayService(
		nil, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple},
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	acc := &Account{
		ID:          97,
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		Credentials: map[string]any{"access_token": "tok-lvl-san"},
	}
	assertSanitized := func(resp *OpenAIModelsResponse) {
		t.Helper()
		body := string(resp.Body)
		require.NotContains(t, body, "sk-secret12345678")
		require.NotContains(t, body, "rel-pass")
		var doc struct {
			Models []map[string]any `json:"models"`
		}
		require.NoError(t, json.Unmarshal(resp.Body, &doc))
		bySlug := make(map[string]map[string]any, len(doc.Models))
		for _, m := range doc.Models {
			s, _ := m["slug"].(string)
			bySlug[s] = m
		}
		for _, badSlug := range []string{"gpt-6.3-badlvl-str", "gpt-6.3-badlvl-url", "gpt-6.3-badlvl-mixed"} {
			m := bySlug[badSlug]
			require.NotNil(t, m)
			val, exists := m["supported_reasoning_levels"]
			require.True(t, exists, "%s must preserve supported_reasoning_levels:null rather than omitting it", badSlug)
			require.Nil(t, val, "%s must mark supported_reasoning_levels null instead of empty [] or partial", badSlug)
		}
		okM := bySlug["gpt-6.3-oklvl-empty"]
		require.NotNil(t, okM)
		emptySlice, isSlice := okM["supported_reasoning_levels"].([]any)
		require.True(t, isSlice)
		require.Empty(t, emptySlice)
	}

	cold, liveCold, _, _, errCold := svc.DppsFetchCodexModelsManifestWithProvenance(context.Background(), acc, "", "", false)
	require.NoError(t, errCold)
	require.True(t, liveCold)
	assertSanitized(cold)

	warm, liveWarm, _, _, errWarm := svc.DppsFetchCodexModelsManifestWithProvenance(context.Background(), acc, "", "", false)
	require.NoError(t, errWarm)
	require.False(t, liveWarm)
	assertSanitized(warm)
	require.EqualValues(t, 1, calls.Load())

	t.Run("secret_named_reasoning_levels_key_drops_item_cold_and_cached", func(t *testing.T) {
		var secCalls atomic.Int32
		secSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			secCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("ETag", `"manifest-lvlkey-v1"`)
			_, _ = w.Write([]byte(`{"models":[` +
				`{"slug":"gpt-6.3-secret-keyname-null","supported_reasoning_levels":null},` +
				`{"slug":"gpt-6.3-secret-keyname-arr","supported_reasoning_levels":[{"effort":"high"}]},` +
				`{"slug":"gpt-6.3-clean-keep"}` +
				`]}`))
		}))
		defer secSrv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", secSrv.URL)

		secSvc := NewOpenAIGatewayService(
			nil, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple},
			nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
		)
		accKeySec := &Account{
			ID:          197,
			Platform:    PlatformOpenAI,
			Type:        AccountTypeOAuth,
			Status:      StatusActive,
			Schedulable: true,
			Credentials: map[string]any{"access_token": "levels"},
		}
		assertDropped := func(resp *OpenAIModelsResponse, complete bool) {
			t.Helper()
			require.False(t, complete)
			var doc struct {
				Models []map[string]any `json:"models"`
			}
			require.NoError(t, json.Unmarshal(resp.Body, &doc))
			require.Len(t, doc.Models, 1)
			require.Equal(t, "gpt-6.3-clean-keep", doc.Models[0]["slug"])
		}

		cResp, cLive, cComplete, _, cErr := secSvc.DppsFetchCodexModelsManifestWithProvenance(context.Background(), accKeySec, "", "", false)
		require.NoError(t, cErr)
		require.True(t, cLive)
		assertDropped(cResp, cComplete)

		wResp, wLive, wComplete, _, wErr := secSvc.DppsFetchCodexModelsManifestWithProvenance(context.Background(), accKeySec, "", "", false)
		require.NoError(t, wErr)
		require.False(t, wLive)
		assertDropped(wResp, wComplete)
		require.EqualValues(t, 1, secCalls.Load())
	})
}

func TestDppsPinnedShadowSharedOwnerAtomicSnapshot(t *testing.T) {
	svc := NewOpenAIGatewayService(
		nil, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple},
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	const parentID int64 = 920
	cache := svc.dppsCatalogCache()
	provA := DppsCatalogProvenance{cache: cache, accountSeqs: map[int64]uint64{921: 1, parentID: 1}}
	provB := DppsCatalogProvenance{cache: cache, accountSeqs: map[int64]uint64{922: 1, parentID: 1}}

	keepBefore := svc.dppsFilterValidCatalogProvenances([]DppsCatalogProvenance{provA, provB})
	require.Equal(t, []bool{true, true}, keepBefore)

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		cache.mu.Lock()
		cache.recordAccountRejectLocked(parentID, 2)
		cache.mu.Unlock()
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 200; i++ {
			keep := svc.dppsFilterValidCatalogProvenances([]DppsCatalogProvenance{provA, provB})
			require.Len(t, keep, 2)
			require.Equal(t, keep[0], keep[1], "shared credential owner must never keep one shadow and drop its sibling")
		}
	}()
	close(start)
	wg.Wait()

	keepAfter := svc.dppsFilterValidCatalogProvenances([]DppsCatalogProvenance{provA, provB})
	require.Equal(t, []bool{false, false}, keepAfter)
}

func TestDppsCatalogCacheEvictionInvalidatesOldProvenance(t *testing.T) {
	newBareSvc := func() *OpenAIGatewayService {
		return NewOpenAIGatewayService(
			nil, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple},
			nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
		)
	}
	svc1 := newBareSvc()
	p1 := svc1.DppsTestCatalogProvenance(910, 1)
	require.False(t, svc1.DppsIsCatalogProvenanceInvalidated([]DppsCatalogProvenance{p1}))

	keep := make([]*OpenAIGatewayService, 0, 260)
	for i := 0; i < 260; i++ {
		s := newBareSvc()
		_ = s.dppsCatalogCache()
		keep = append(keep, s)
	}
	require.True(t, svc1.DppsIsCatalogProvenanceInvalidated([]DppsCatalogProvenance{p1}))
	// Recreating a replacement cache on svc1 must still fail closed for p1.
	_ = svc1.dppsCatalogCache()
	require.True(t, svc1.DppsIsCatalogProvenanceInvalidated([]DppsCatalogProvenance{p1}))
	runtime.KeepAlive(keep)
}

func TestDppsAccountRejectHistoryPruningFailsClosed(t *testing.T) {
	svc := NewOpenAIGatewayService(
		nil, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple},
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	svc.DppsSetCatalogCacheAccountRejectLimit(2)
	c := svc.dppsCatalogCache()
	c.mu.Lock()
	c.recordAccountRejectLocked(901, 2)
	c.recordAccountRejectLocked(902, 3)
	c.recordAccountRejectLocked(903, 4)
	pruned := c.prunedRejectSeq
	_, has901 := c.accountRejectSeq[901]
	c.mu.Unlock()

	require.GreaterOrEqual(t, pruned, uint64(2))
	require.False(t, has901)
	require.True(t, svc.DppsAnyAccountRejectedAfter(map[int64]uint64{901: 1}))
	require.False(t, svc.DppsAnyAccountRejectedAfter(map[int64]uint64{904: 5}))
}

func TestDppsChatGPTAccountIDAndPersianTetherSecretGuards(t *testing.T) {
	require.False(t, DppsIsSafeModelID("تتر"))
	require.False(t, DppsIsSafeModelID("gpt-6.3-تتر"))
	require.True(t, dppsG17ForbiddenModelRE.MatchString("تتر"))
	require.True(t, dppsG17ForbiddenModelRE.MatchString("gpt-6.3-تتر"))

	accCreds := &Account{
		ID:       951,
		Platform: PlatformOpenAI,
		Type:     AccountTypeOAuth,
		Credentials: map[string]any{
			"chatgpt_account_id": "acct-any-11",
			"client_id":          "non-secret-client-id",
			"model_mapping": map[string]any{
				"key-alias-model": "gpt-6.3-astra",
			},
			"nested": map[string]string{
				"chatgpt-account-id": "acct-str-22",
				"tenant_id":          "non-secret-tenant-id",
			},
		},
	}
	secretsAny := DppsAccountCredentialSecrets(accCreds)
	require.Contains(t, secretsAny, "acct-any-11")
	require.Contains(t, secretsAny, "acct-str-22")
	require.NotContains(t, secretsAny, "non-secret-client-id")
	require.NotContains(t, secretsAny, "non-secret-tenant-id")
	require.NotContains(t, secretsAny, "gpt-6.3-astra")

	accExtraOnly := &Account{
		ID:       952,
		Platform: PlatformOpenAI,
		Type:     AccountTypeOAuth,
		Extra: map[string]any{
			"chatgpt_account_id": "acct-extra-33",
			"chatgpt-account-id": "acct-extra-44",
		},
	}
	secretsExtra := DppsAccountCredentialSecrets(accExtraOnly)
	require.Contains(t, secretsExtra, "acct-extra-33")
	require.Contains(t, secretsExtra, "acct-extra-44")
}

func TestDppsSanitizeOpenAIModelsBody_SiblingAccessTokenStrippedAndAuthorityCleared(t *testing.T) {
	// 1. Standard /v1/models JSON: envelope and sibling item sensitive values (including Bearer)
	//    strip matching sibling model IDs and clear complete=true, without splitting opaque tokens on ':'/'='.
	rawModels := []byte(`{` +
		`"object":"list",` +
		`"access_token":"env-sib-tok-alpha",` +
		`"authorization":"Bearer bearer-sib-tok-gamma",` +
		`"api_credential":"opaque:colon=eq",` +
		`"data":[` +
		`{"id":"gpt-6.3-astra","access_token":"item-sib-tok-beta","api_key":"opaque:colon=eq"},` +
		`{"id":"env-sib-tok-alpha"},` +
		`{"id":"item-sib-tok-beta"},` +
		`{"id":"bearer-sib-tok-gamma"},` +
		`{"id":"gpt-6.3-colon"}` +
		`]}`)
	sanitizedModels, completeModels, err := dppsSanitizeOpenAIModelsBody(rawModels, false, nil)
	require.NoError(t, err)
	require.False(t, completeModels)
	for _, bad := range []string{"access_token", "env-sib-tok-alpha", "item-sib-tok-beta", "bearer-sib-tok-gamma", "opaque:colon=eq"} {
		require.NotContains(t, string(sanitizedModels), bad)
	}
	require.Contains(t, string(sanitizedModels), `"gpt-6.3-astra"`)
	require.Contains(t, string(sanitizedModels), `"gpt-6.3-colon"`)

	// Verify opaque token under sensitive key does not split on ':' or '='.
	parsed := map[string]any{"api_key": "opaque:colonpart=eqpart"}
	collected := dppsCollectBodySensitiveValues(parsed, false, false, nil, make(map[string]struct{}))
	require.Contains(t, collected, "opaque:colonpart=eqpart")
	require.NotContains(t, collected, "colonpart")
	require.NotContains(t, collected, "eqpart")

	// 2. Codex manifest JSON: envelope and sibling item sensitive values strip sibling slugs and set complete=false.
	rawManifest := []byte(`{` +
		`"access_token":"man-env-sib-alpha",` +
		`"models":[` +
		`{"slug":"gpt-6.3-astra","access_token":"man-item-sib-beta"},` +
		`{"slug":"man-env-sib-alpha"},` +
		`{"slug":"man-item-sib-beta"}` +
		`]}`)
	sanitizedManifest, completeManifest, err := dppsSanitizeOpenAIModelsBody(rawManifest, true, nil)
	require.NoError(t, err)
	require.False(t, completeManifest)
	for _, bad := range []string{"access_token", "man-env-sib-alpha", "man-item-sib-beta"} {
		require.NotContains(t, string(sanitizedManifest), bad)
	}
	require.Contains(t, string(sanitizedManifest), `"gpt-6.3-astra"`)

	// 3. Duplicate-key envelope metadata and duplicate-key model entries still collect EVERY
	//    sensitive token into effectiveSecrets, strip matching sibling IDs, and reject over-depth >64.
	rawDupEnv := []byte(`{` +
		`"object":"list",` +
		`"meta":{"note":"a","note":"b","access_token":"dup-env-sib-tok"},` +
		`"data":[{"id":"gpt-6.3-astra"},{"id":"dup-env-sib-tok"}]}`)
	sanDupEnv, compDupEnv, errDupEnv := dppsSanitizeOpenAIModelsBody(rawDupEnv, false, nil)
	require.NoError(t, errDupEnv)
	require.False(t, compDupEnv)
	for _, bad := range []string{"meta", "access_token", "dup-env-sib-tok"} {
		require.NotContains(t, string(sanDupEnv), bad)
	}
	require.Contains(t, string(sanDupEnv), `"gpt-6.3-astra"`)

	rawDupItem := []byte(`{` +
		`"object":"list",` +
		`"data":[` +
		`{"id":"gpt-6.3-astra"},` +
		`{"id":"gpt-6.3-dupitem","nested":{"note":"a","note":"b"},"access_token":"dup-item-sib-1","access_token":"dup-item-sib-2"},` +
		`{"id":"dup-item-sib-1"},` +
		`{"id":"dup-item-sib-2"}` +
		`]}`)
	sanDupItem, compDupItem, errDupItem := dppsSanitizeOpenAIModelsBody(rawDupItem, false, nil)
	require.NoError(t, errDupItem)
	require.False(t, compDupItem)
	for _, bad := range []string{"gpt-6.3-dupitem", "access_token", "dup-item-sib-1", "dup-item-sib-2"} {
		require.NotContains(t, string(sanDupItem), bad)
	}
	require.Contains(t, string(sanDupItem), `"gpt-6.3-astra"`)

	// Over-depth (>64) envelope or entry must fail closed with an error before caching/projecting.
	deepObj := strings.Repeat(`{"a":`, 65) + `{"access_token":"deep-secret-tok"}` + strings.Repeat(`}`, 65)
	_, _, errDeepEnv := dppsSanitizeOpenAIModelsBody([]byte(`{"object":"list","meta":`+deepObj+`,"data":[{"id":"gpt-6.3-astra"}]}`), false, nil)
	require.Error(t, errDeepEnv)
	_, _, errDeepItem := dppsSanitizeOpenAIModelsBody([]byte(`{"object":"list","data":[{"id":"gpt-6.3-astra","deep":`+deepObj+`}]}`), false, nil)
	require.Error(t, errDeepItem)
	_, _, errTrailingItem := dppsSanitizeOpenAIModelsBody([]byte(`{"object":"list","data":[{"id":"gpt-6.3-astra"} trailing]}`), false, nil)
	require.Error(t, errTrailingItem)
}

func TestDppsPolish_HeaderStandaloneFieldsAndOverBudgetNumericFailClosed(t *testing.T) {
	// Polish 2: Standalone authorization/cookie fields use header token extraction
	// while opaque api_key fields retain whole-value semantics (no ':' / '=' splitting).
	raw := []byte(`{` +
		`"object":"list",` +
		`"cookie":"sid=env-cookie-tok",` +
		`"authorization":"Token env-auth-tok",` +
		`"data":[` +
		`{"id":"gpt-6.3-astra","set-cookie":"pref=item-cookie-tok","proxy-authorization":"Token item-auth-tok","api_key":"opaque:colon=eq"},` +
		`{"id":"env-cookie-tok"},` +
		`{"id":"env-auth-tok"},` +
		`{"id":"item-cookie-tok"},` +
		`{"id":"item-auth-tok"},` +
		`{"id":"gpt-6.3-colon"}` +
		`]}`)
	sanitized, respSecrets, complete, err := dppsSanitizeOpenAIModelsBodyWithSecrets(raw, false, nil)
	require.NoError(t, err)
	require.False(t, complete)
	for _, tok := range []string{"env-cookie-tok", "env-auth-tok", "item-cookie-tok", "item-auth-tok", "opaque:colon=eq"} {
		require.Contains(t, respSecrets, tok)
		require.NotContains(t, string(sanitized), tok)
	}
	require.NotContains(t, respSecrets, "colon")
	require.NotContains(t, respSecrets, "eq")
	require.Contains(t, string(sanitized), `"gpt-6.3-astra"`)
	require.Contains(t, string(sanitized), `"gpt-6.3-colon"`)

	// Same standalone header behavior via Codex manifest live & cached reads.
	var manCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		manCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"standalone-hdr-v1"`)
		_, _ = w.Write([]byte(`{"cookie":"sid=man-env-cookie","models":[{"slug":"gpt-6.3-astra","authorization":"Token man-item-auth"},{"slug":"man-env-cookie"},{"slug":"man-item-auth"}]}`))
	}))
	defer srv.Close()
	t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

	svc := NewOpenAIGatewayService(
		nil, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple},
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	acc := &Account{
		ID:          199,
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		Credentials: map[string]any{"access_token": "tok-test-199"},
	}
	for pass := 0; pass < 2; pass++ {
		resp, live, comp, _, secs, ferr := svc.DppsFetchCodexModelsManifestWithSecrets(context.Background(), acc, "", "", false)
		require.NoError(t, ferr)
		require.Equal(t, pass == 0, live)
		require.False(t, comp)
		require.Contains(t, secs, "man-env-cookie")
		require.Contains(t, secs, "man-item-auth")
		require.NotContains(t, string(resp.Body), "man-env-cookie")
		require.NotContains(t, string(resp.Body), "man-item-auth")
		require.Contains(t, string(resp.Body), `"gpt-6.3-astra"`)
	}
	require.EqualValues(t, 1, manCalls.Load())

	// Polish 4: Over-budget exponent/padded numeric value under a sensitive field fails closed.
	_, _, errEnvNum := dppsSanitizeOpenAIModelsBody([]byte(`{"object":"list","api_key":1e5000,"data":[{"id":"gpt-6.3-astra"}]}`), false, nil)
	require.Error(t, errEnvNum)
	_, _, errItemNum := dppsSanitizeOpenAIModelsBody([]byte(`{"object":"list","data":[{"id":"gpt-6.3-astra","access_token":1e5000}]}`), false, nil)
	require.Error(t, errItemNum)
	_, _, errScaledNum := dppsSanitizeOpenAIModelsBody([]byte(`{"object":"list","data":[{"id":"gpt-6.3-astra","tenant_secret":1e300}]}`), false, nil)
	require.Error(t, errScaledNum)
	_, _, errSmallScaleNum := dppsSanitizeOpenAIModelsBody([]byte(`{"object":"list","data":[{"id":"gpt-6.3-astra","client_secret":1e-300}]}`), false, nil)
	require.Error(t, errSmallScaleNum)
}
