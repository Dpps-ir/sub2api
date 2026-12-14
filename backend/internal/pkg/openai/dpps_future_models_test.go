package openai

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDppsFutureGPT6PlusBaseID(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"gpt-6.3-astra", "gpt-6.3-astra"},
		{"openai/GPT_6.3_ASTRA-xhigh", "gpt-6.3-astra"},
		{"gpt-6.3-astra-openai-compact", "gpt-6.3-astra"},
		{"gpt-6.3-astra-2026-12-11", "gpt-6.3-astra"},
		// D-240: locked effort aliases (including compound date/effort forms) must NEVER normalize to a sellable base model.
		{"gpt-6.3-astra-ultra", ""},
		{"gpt-6.3-astra-persistent", ""},
		{"gpt-6.3-astra-ultra-2026-04-01", ""},
		{"gpt-6.3-astra-2026-04-01-ultra", ""},
		{"gpt-6.3-astra-ultra-high", ""},
		{"gpt-6.3-astra-high-ultra", ""},
		{"gpt-6.3-astra-persistent-2026-04-01", ""},
		{"gpt-7-ultra-2026-04-01", ""},
		{"gpt-7-nova-ultra", ""},
		{"gpt-7-persistent", ""},
		{"gpt-6.3-astra-none", "gpt-6.3-astra"},
		{"gpt-6.3-astra-minimal", "gpt-6.3-astra"},
		{"gpt-6.3-astra-none-2026-04-01", "gpt-6.3-astra"},
		{"gpt-6.3-sol-minimal", "gpt-6.3-sol"},
		{"gpt-6.3-terra-astra", ""},
		{"gpt-6.3-terra-astra-none", ""},
		{"gpt-6.3-astra-terra", ""},
		{"gpt-6.3-sol-max", "gpt-6.3-sol"},
		{"gpt-6.4-terra-none", "gpt-6.4-terra"},
		{"gpt-6.4-luna-none", "gpt-6.4-luna"},
		{"gpt-6.4-luna-minimal", "gpt-6.4-luna"},
		{"gpt-7-astra-low", "gpt-7-astra"},
		{"gpt-7-high", "gpt-7"},
		{"gpt-7-openai-compact", "gpt-7"},
		{"gpt-7-2026-12-12", "gpt-7"},
		{"gpt-7", "gpt-7"},
		{"gpt-6.2-astra", ""},
		{"gpt-6.2-sol", ""},
		{"gpt-6.1-sol", ""},
		{"gpt-6-astra", ""},
		{"gpt-5.6-sol", ""},
		{"gpt-image-2.6-flare", ""},
		{"gpt-unknown-model", ""},
		{"gpt-6.3-unknown-high", ""},
		{"gpt-6.3-astra-unknown-2026-04-01", ""},
		{"gpt-6.3-astra-ultra-unknown", ""},
		{"gpt-6.3-unknown-persistent", ""},
		{"gpt-6.3-codex-auto-ultra", ""},
		{"gpt-6.3-codex-auto", ""},
		{"gpt-6.3-astra.ultra", ""},
		{"gpt-6.3-astra.preview", ""},
		{"gpt-6.3-astra-sol-high", ""},
		{"custom/gpt-6.3-astra-ultra", ""},
		{"gpt_image_1", ""},
		{"gpt-6.3-astra_preview", "gpt-6.3-astra-preview"},
		{"gpt-7-astral", "gpt-7-astral"},
		{"gpt-6.3-astra-none-foo", ""},
		{"gpt-6.3-none-astra", ""},
		{"gpt-6.3-sol-minimal-preview", ""},
		{"gpt-6.3-astra-none-unknown", ""},
		{"gpt-6.3-astra-high-high-high-high-high-high-high-high-high-ultra", ""},
		{"codex-auto-review", ""},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, DppsFutureGPT6PlusBaseID(tc.in), tc.in)
	}

	require.Equal(t, "astra", DppsFutureGPT6PlusKnownFamily("gpt-6.3-astra-max"))
	require.Equal(t, "sol", DppsFutureGPT6PlusKnownFamily("gpt-6.4-sol"))
	require.Equal(t, "", DppsFutureGPT6PlusKnownFamily("gpt-7-nova"))
	require.Equal(t, "", DppsFutureGPT6PlusKnownFamily("gpt-6.2-astra"))
}

func TestDppsFutureGPT6PlusInstructionsAndEffort(t *testing.T) {
	require.Contains(t, DppsFutureGPT6PlusBaseInstructions("gpt-6.3-astra"), "GPT-6")
	require.Contains(t, DppsFutureGPT6PlusBaseInstructions("gpt-7-sol"), "GPT-6")
	require.Empty(t, DppsFutureGPT6PlusBaseInstructions("gpt-6.2-astra"))

	// Valid levels including none, minimal, and G-16 max succeed across families; malformed compound tokens remain invalid.
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra", "none"))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra", "minimal"))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-none", ""))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-none-2026-04-01", ""))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-sol-minimal", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-none-foo", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-none-astra", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-sol-minimal-preview", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-none-unknown", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-terra-astra-none", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-terra-astra", "low"))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-terra", "low"))

	// D-240: ultra & persistent are ALWAYS locked across Astra, Sol, Terra, Luna, and future GPT-6.3+/7+ families (including compound aliases).
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra", "ultra"))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra", "persistent"))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-ultra", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-persistent", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-ultra-2026-04-01", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-2026-04-01-ultra", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-ultra-high", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-high-ultra", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-persistent-2026-04-01", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-7-ultra-2026-04-01", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.4-terra", "ultra"))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-7-nova-ultra", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-ultra-unknown", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-unknown-persistent", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-codex-auto-ultra", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-unknown-high", "ultra"))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-high-high-high-high-high-high-high-high-high-ultra", ""))

	// Valid levels including G-16 max and Terra/Luna efforts succeed.
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra", "low"))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra", "max"))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.4-terra", "none"))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.4-terra-none", ""))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.4-luna", "none"))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.4-luna", "minimal"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3-astra-max", "gpt-6.3-astra", "max"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3-astra-none", "gpt-6.3-astra", "none"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3-astra-none-2026-04-01", "gpt-6.3-astra", ""))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3-astra-ultra", "gpt-6.3-astra", ""))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3-astra-ultra-2026-04-01", "gpt-6.3-astra", ""))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3-terra-astra-none", "gpt-6.3-terra-astra", ""))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3-astra-codex-auto-none", "gpt-6.3-astra", ""))
	require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra-codex-auto-none", ""))
	require.Equal(t, "", DppsFutureGPT6PlusBaseID("gpt-6.3-astra-codex-auto-none"))
	require.Equal(t, "gpt-6.3-astra-preview", DppsFutureGPT6PlusBaseID("gpt-6.3-astra_preview"))
	require.Equal(t, "", DppsFutureGPT6PlusBaseID("custom/gpt-6.3-astra-ultra"))
	require.Equal(t, "", DppsFutureGPT6PlusBaseID("gpt-6.3-unknown-high"))
	require.False(t, DppsIsFutureGPT6PlusModel("gpt-6.3-unknown-high"))
	require.Equal(t, "", DppsFutureGPT6PlusKnownFamily("gpt-6.3-terra-astra"))
	require.Equal(t, "", DppsFutureGPT6PlusKnownFamily("gpt-7-astral"))
	require.Equal(t, codexInstructionsTemplate(CodexGPT62SolMetadata), DppsFutureGPT6PlusBaseInstructions("gpt-7-astral"))
	require.Equal(t, codexInstructionsTemplate(CodexGPT62AstraMetadata), DppsFutureGPT6PlusBaseInstructions("gpt-6.3-astra"))

	// Round-5 parity fixture set: invalid/locked spellings MUST fail even with ordinary effort "high".
	for _, badAlias := range []string{
		"gpt-6.3-unknown-high",
		"gpt-6.3-astra.ultra",
		"gpt-6.3-astra.preview",
		"gpt-6.3-codex-auto",
		"gpt-6.3-astra-codex-auto-none",
		"gpt-6.3-astra-sol-high",
		"custom/gpt-6.3-astra-ultra",
	} {
		require.Equal(t, "", DppsFutureGPT6PlusBaseID(badAlias), badAlias)
		require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort(badAlias, "high"), badAlias)
		require.Error(t, DppsValidateFutureGPT6PlusRawEffort(badAlias, "", "high"), badAlias)
	}
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra_preview", "high"))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-astra_preview", "none"))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-7-astral", "none"))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt_image_1", "high"))

	// Round-6 & Round-7 parity: embedded none/minimal modifiers, terminal separators, malformed version tails,
	// GPT-6.0..6.2 legacy aliases, and overflowing numeric versions carrying locked tokens.
	require.Equal(t, "gpt-7-nova", DppsFutureGPT6PlusBaseID("gpt-7-nova-none"))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-7-nova-none", "medium"))
	require.Equal(t, "gpt-7-nova-v2", DppsFutureGPT6PlusBaseID("gpt-7-nova_v2"))
	for _, validAlias := range []string{
		"gpt-4o",
		"gpt-5.4-pro",
		"gpt-6",
		"gpt-6-luna",
		"gpt-6.1-sol",
		"gpt-6.2-astra",
		"gpt-6.2-astra-high",
		"gpt-6.3-astra",
		"gpt-7",
		"gpt-7-nova",
		"gpt-7-nova-high",
		"gpt-7-nova_v2",
	} {
		require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort(validAlias, "high"), validAlias)
		require.NoError(t, DppsValidateFutureGPT6PlusRawEffort(validAlias, validAlias, "high"), validAlias)
	}
	for _, r6Bad := range []string{
		"gpt-7-nova-none-preview",
		"gpt-7-nova-minimal-preview",
		"gpt-6-",
		"gpt-6-nova-",
		"gpt-6.2-astra-",
		"gpt-6x-astra",
		"gpt-6.2x-astra",
		"gpt-6.3-",
		"gpt-6.3x-astra",
		"gpt-6.3.1",
		"gpt-6.2.1",
		"gpt-7-nova-",
		"gpt-7-",
		"gpt-7-nova.",
		"gpt-7-nova_",
		"gpt-6.3__astra",
		"gpt-6.3_-astra",
		"gpt-7x-ultra",
		"gpt-7x-persistent",
		"gpt-7x-astra",
		"gpt-99999999999999999999999-astra-ultra",
		"gpt-6.99999999999999999999999-astra-persistent",
	} {
		require.Equal(t, "", DppsFutureGPT6PlusBaseID(r6Bad), r6Bad)
		require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort(r6Bad, "medium"), r6Bad)
		require.Error(t, DppsValidateFutureGPT6PlusRawEffort(r6Bad, "", "medium"), r6Bad)
	}
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-7x-ultra", "gpt-6.3-astra", "high"))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3x-astra", "gpt-6.3-astra", "high"))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-7-nova-", "gpt-7-nova", "high"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-7_nova", "gpt-7-nova", "high"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2_astra", "gpt-6.2-astra", "high"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2_astra", "gpt-6.2-astra", "none"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2_astra", "gpt-6.2-astra", "minimal"))
	require.Equal(t, "gpt-6.3-astra", DppsFutureGPT6PlusBaseID("gpt-6.3_astra"))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3_astra", "high"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3_astra", "gpt-6.3-astra", "high"))
	for _, allowedEff := range []string{"none", "minimal"} {
		require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3_astra", allowedEff), allowedEff)
		require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3_astra", "gpt-6.3-astra", allowedEff), allowedEff)
	}
	for _, disallowedEff := range []string{"ultra", "persistent"} {
		require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3_astra", disallowedEff), disallowedEff)
		require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3_astra", "gpt-6.3-astra", disallowedEff), disallowedEff)
	}
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3__astra", "gpt-6.3-astra", "high"))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.3_-astra", "gpt-6.3-astra", "high"))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2-nova.preview", "gpt-6.2-nova", "high"))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2-unknown", "gpt-6.2-unknown", "high"))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2-terra-astra", "gpt-6.2-terra-astra", "high"))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2-codex-auto", "gpt-6.2-codex-auto", "high"))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2-nova", "gpt-6.2-nova", "persistent"))
	require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2-nova", "gpt-6.2-nova", "ultra"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2-nova", "gpt-6.2-nova", "high"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-7-nova_v2", "gpt-7-nova-v2", "high"))
	errOverflowLocked := DppsValidateFutureGPT6PlusReasoningEffort("gpt-99999999999999999999999-astra-ultra", "medium")
	require.Error(t, errOverflowLocked)
	require.Contains(t, errOverflowLocked.Error(), "ultra")

	// Round-9 Finding 6: explicit .0 versions accepted cleanly, while gpt-6-astra-minimal/none and
	// gpt-6-sol-minimal are rejected independently regardless of resolved model.
	for _, zeroMinor := range []string{"gpt-6.0-luna", "gpt-7.0-nova", "gpt-7.0-astra-max"} {
		require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort(zeroMinor, "high"), zeroMinor)
		require.NoError(t, DppsValidateFutureGPT6PlusRawEffort(zeroMinor, zeroMinor, "high"), zeroMinor)
	}
	wantSevenBase, wantSevenEff, okSeven := DppsFutureGPT6PlusSplitCompat("gpt-7.0-astra-max")
	require.True(t, okSeven)
	require.Equal(t, "gpt-7.0-astra", wantSevenBase)
	require.Equal(t, "max", wantSevenEff)

	baseDate, effDate, okDate := DppsFutureGPT6PlusSplitCompat("gpt-6.3-astra-2026-08-01-max")
	require.True(t, okDate)
	require.Equal(t, "gpt-6.3-astra", baseDate)
	require.Equal(t, "max", effDate)

	for _, okSixZero := range []string{"gpt-6-astra-minimal", "gpt-6-astra-none", "gpt-6.0-astra-minimal", "gpt-6-sol-minimal"} {
		require.NoError(t, DppsValidateFutureGPT6PlusRawEffort(okSixZero, "gpt-7-nova", "high"), okSixZero)
		require.NoError(t, DppsValidateFutureGPT6PlusRawEffort(okSixZero, "gpt-6-sol", "high"), okSixZero)
	}
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.1-sol-none", "gpt-7-nova", "high"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.1-sol-none", "gpt-6.1-terra", "high"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.1-sol-none", "gpt-6-sol", ""))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.1-sol", "gpt-6-sol", "minimal"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6-sol", "gpt-6-sol", "minimal"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.1-terra-minimal", "gpt-7-nova", "high"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6-sol-none", "gpt-6-sol", "high"))

	// Round-9 Finding 8 (G-04): validation errors never echo request-derived labels or values.
	for _, secretSample := range []string{
		"gpt-6.3-opaqueval-ultra",
		"gpt-6.3-opaqueval.bad",
		"gpt-6.3-terra-astra-opaqueval",
		"gpt-6.3-astra-opaqueval-ultra",
	} {
		verr := DppsValidateFutureGPT6PlusReasoningEffort(secretSample, "high")
		require.Error(t, verr, secretSample)
		require.NotContains(t, verr.Error(), "opaqueval", secretSample)
	}
	effErr := DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.3-opaqueval", "ultra")
	require.Error(t, effErr)
	require.NotContains(t, effErr.Error(), "opaqueval")

	// None/minimal efforts pass through verbatim across 6.x families; ultra/persistent remain locked.
	for _, okSol := range []string{"gpt-6-preview-sol-none", "gpt-6.0-sol-none", "gpt-6-preview-sol-minimal", "gpt-6-sol-minimal"} {
		require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort(okSol, "high"), okSol)
		require.NoError(t, DppsValidateFutureGPT6PlusRawEffort(okSol, "gpt-6-sol", "high"), okSol)
	}
	for _, eff := range []string{"none", "minimal"} {
		require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6-preview-sol", eff), eff)
		require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6-preview-sol", "gpt-6-sol", eff), eff)
		require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6-astra", eff), eff)
		require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6.1-sol", eff), eff)
	}
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6-sol", "none"))
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-6-sol", "minimal"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6-sol", "gpt-6-sol", "minimal"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.1-sol", "gpt-6-sol", "minimal"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6-sol-none", "gpt-6-sol", "high"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.1-sol-none", "gpt-6-sol", ""))
	for _, ultraOrLocked := range []string{"ultra", "persistent"} {
		require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6-sol", "gpt-6-sol", ultraOrLocked))
	}
	for _, target := range []string{"gpt-6.1-sol", "gpt-6.2-sol", "gpt-6.3-sol", "gpt-6.3-astra"} {
		for _, eff := range []string{"none", "minimal"} {
			require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("my-alias", target, eff), target+":"+eff)
		}
	}
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("my-alias", "gpt-6.1-terra", "none"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("my-alias", "gpt-6.1-terra", "minimal"))
	for _, eff := range []string{"none", "minimal"} {
		require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("my-alias", "gpt-6.2-terra", eff), "gpt-6.2-terra:"+eff)
	}
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2-astra", "gpt-6-sol", "minimal"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2-terra", "gpt-6.1-terra", "none"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.1-terra", "gpt-6-sol", "minimal"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.1-sol", "gpt-6-sol", "minimal"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6-sol", "gpt-6-sol", "minimal"))
	// Round-16 H4/legacy-policy closure: global locked reasoning levels ultra/persistent fail closed across legacy models too.
	for _, badGlobalEff := range []string{"ultra", "persistent", " ULTRA "} {
		require.Error(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-5.4-pro", badGlobalEff), badGlobalEff)
		require.Error(t, DppsValidateFutureGPT6PlusRawEffort("gpt-5.4-pro", "gpt-5.4-pro", badGlobalEff), badGlobalEff)
	}
	require.NoError(t, DppsValidateFutureGPT6PlusReasoningEffort("gpt-5.4-pro", "high"))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.1-terra-2026-08-01-minimal", "gpt-6.1-terra", ""))
	require.NoError(t, DppsValidateFutureGPT6PlusRawEffort("gpt-6.2-terra-none", "gpt-6.2-terra", ""))
	for _, fx := range []struct {
		raw, base, eff string
	}{
		{"gpt-6.3-astra-2026-08-01-max", "gpt-6.3-astra", "max"},
		{"gpt-6.3-astra-max-2026-08-01", "gpt-6.3-astra", "max"},
		{"gpt-7.0-nova-2026-09-01-max", "gpt-7.0-nova", "max"},
	} {
		b, e, ok := DppsFutureGPT6PlusSplitCompat(fx.raw)
		require.True(t, ok, fx.raw)
		require.Equal(t, fx.base, b, fx.raw)
		require.Equal(t, fx.eff, e, fx.raw)
	}
}
