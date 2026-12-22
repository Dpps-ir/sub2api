//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type freeTierSyncRepoStub struct {
	AccountRepository
	acc        *Account
	updated    map[string]any
	credsSaved map[string]any
}

func (r *freeTierSyncRepoStub) GetByID(_ context.Context, _ int64) (*Account, error) {
	if r.acc == nil {
		return nil, ErrAccountNotFound
	}
	cp := *r.acc
	cp.Credentials = shallowCopyMap(r.acc.Credentials)
	return &cp, nil
}

func (r *freeTierSyncRepoStub) UpdateCredentials(_ context.Context, _ int64, creds map[string]any) error {
	r.credsSaved = shallowCopyMap(creds)
	return nil
}

func (r *freeTierSyncRepoStub) UpdateExtra(_ context.Context, _ int64, updates map[string]any) error {
	r.updated = shallowCopyMap(updates)
	return nil
}

func TestDPPSFreeTierExclusionAndSync(t *testing.T) {
	freeByPlan := &Account{
		ID: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true,
		Credentials: map[string]any{"plan_type": "free"},
	}
	freeByFlag := &Account{
		ID: 2, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true,
		Credentials: map[string]any{"plan_type": "plus"},
		Extra:       map[string]any{"codex_free_tier_detected": true},
	}
	plus := &Account{
		ID: 3, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true,
		Credentials: map[string]any{"plan_type": "plus"},
	}

	require.True(t, isOpenAICodexFreeTierAccount(freeByPlan))
	require.True(t, isOpenAICodexFreeTierAccount(freeByFlag))
	require.False(t, isOpenAICodexFreeTierAccount(plus))

	for _, model := range []string{"gpt-6.3-astra", "gpt-6.2-sol", "gpt-6.1-terra", "gpt-6-astra", "gpt-6-sol", "gpt-5.6-sol", "gpt-5.6-terra", "codex-auto-review", "gpt-5.4", "gpt-5.4-mini", "gpt-5.2"} {
		require.False(t, supportsOpenAIRequestModel(freeByPlan, model, false), "free plan must not serve %s", model)
		require.False(t, supportsOpenAIRequestModel(freeByFlag, model, false), "flagged free seat must not serve %s", model)
		require.True(t, supportsOpenAIRequestModel(plus, model, false), "plus must serve %s", model)
	}
	// gpt-5.5 is retired on all ChatGPT OAuth subscriptions regardless of tier.
	require.False(t, supportsOpenAIRequestModel(plus, "gpt-5.5", false))
	// gpt-6-luna remains eligible on Free seats.
	require.True(t, supportsOpenAIRequestModel(freeByPlan, "gpt-6-luna", false))
	require.True(t, supportsOpenAIRequestModel(freeByFlag, "gpt-6-luna", false))

	// syncFreeTierPlanType downgrades plus -> free in credentials.
	repo := &freeTierSyncRepoStub{acc: plus}
	svc := &OpenAIGatewayService{accountRepo: repo}
	svc.syncFreeTierPlanType(context.Background(), plus.ID)
	require.Equal(t, "free", repo.credsSaved["plan_type"])

	// Normalize() must detect 43200m primary with 0m secondary as Free-tier window.
	pwin, swin := 43200, 0
	snap := &OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pwin, SecondaryWindowMinutes: &swin}
	norm := snap.Normalize()
	require.NotNil(t, norm)
	require.True(t, norm.IsFreeTierWindow, "43200m primary + 0m secondary must trigger IsFreeTierWindow")

	// Existing extra (43200m primary, 0m 5h window) excludes stale plan_type=plus immediately.
	stalePlusWithFreeWin := &Account{
		ID: 4, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true,
		Credentials: map[string]any{"plan_type": "plus"},
		Extra: map[string]any{
			"codex_primary_window_minutes": float64(43200),
			"codex_5h_window_minutes":      float64(0),
		},
	}
	require.True(t, isOpenAICodexFreeTierAccount(stalePlusWithFreeWin))
	require.False(t, supportsOpenAIRequestModel(stalePlusWithFreeWin, "gpt-6.3-astra", false))
	require.True(t, supportsOpenAIRequestModel(stalePlusWithFreeWin, "gpt-6-luna", false))

	// DppsSeat projection must expose FreeTierDetected from plan_type=free, extra flag, or 43200m/0m window.
	now := time.Now()
	seatFreePlan := dppsAccountToSeatWithDefaults(freeByPlan, OpsOpenAIAccountQuotaAutoPauseSettings{}, now)
	require.True(t, seatFreePlan.FreeTierDetected)
	seatFreeFlag := dppsAccountToSeatWithDefaults(freeByFlag, OpsOpenAIAccountQuotaAutoPauseSettings{}, now)
	require.True(t, seatFreeFlag.FreeTierDetected)
	seatStaleWin := dppsAccountToSeatWithDefaults(stalePlusWithFreeWin, OpsOpenAIAccountQuotaAutoPauseSettings{}, now)
	require.True(t, seatStaleWin.FreeTierDetected)
	seatPlus := dppsAccountToSeatWithDefaults(plus, OpsOpenAIAccountQuotaAutoPauseSettings{}, now)
	require.False(t, seatPlus.FreeTierDetected)
}

func TestDPPSFreeTierTrackerAndMissingHeaders(t *testing.T) {
	dppsGlobalFreeTierTracker.Reset()
	t.Cleanup(dppsGlobalFreeTierTracker.Reset)
	now := time.Now()

	// Missing window-minute headers must NOT clobber codex_free_tier_detected to false.
	u5 := 10.0
	missingWinUpdates := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryUsedPercent: &u5}, now)
	_, hasFlag := missingWinUpdates["codex_free_tier_detected"]
	require.False(t, hasFlag, "missing window-minute headers must not write codex_free_tier_detected=false")

	// Newly-seen paid account omits flag (scheduler-neutral).
	pPaid, sPaid := 300, 10080
	paid1 := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pPaid, SecondaryWindowMinutes: &sPaid}, now)
	require.Equal(t, false, paid1["codex_free_tier_detected"])
	require.False(t, dppsFilterCodexFreeTierUpdate(42, paid1, &pPaid))
	_, hasFlag = paid1["codex_free_tier_detected"]
	require.False(t, hasFlag)

	// Steady-state paid omits flag.
	paid2 := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pPaid, SecondaryWindowMinutes: &sPaid}, now)
	require.False(t, dppsFilterCodexFreeTierUpdate(42, paid2, &pPaid))
	_, hasFlag = paid2["codex_free_tier_detected"]
	require.False(t, hasFlag)

	// Transition paid -> free retains flag and triggers sync/warn.
	pFree, sFree := 43200, 0
	free1 := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pFree, SecondaryWindowMinutes: &sFree}, now)
	require.True(t, dppsFilterCodexFreeTierUpdate(42, free1, &pFree))
	require.Equal(t, true, free1["codex_free_tier_detected"])

	// Steady-state free omits flag (no WARN spam, no GetByID, no scheduler_outbox storm).
	free2 := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pFree, SecondaryWindowMinutes: &sFree}, now)
	require.False(t, dppsFilterCodexFreeTierUpdate(42, free2, &pFree))
	_, hasFlag = free2["codex_free_tier_detected"]
	require.False(t, hasFlag)

	// Recovery free -> paid retains flag=false so scheduler re-enables account.
	paid3 := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pPaid, SecondaryWindowMinutes: &sPaid}, now)
	require.False(t, dppsFilterCodexFreeTierUpdate(42, paid3, &pPaid))
	require.Equal(t, false, paid3["codex_free_tier_detected"])

	// Re-downgrade paid -> free fires again.
	free3 := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pFree, SecondaryWindowMinutes: &sFree}, now)
	require.True(t, dppsFilterCodexFreeTierUpdate(42, free3, &pFree))
	require.Equal(t, true, free3["codex_free_tier_detected"])
}

func TestDPPSPersistentReasoningPassthroughPreserved(t *testing.T) {
	reqBody := map[string]any{
		"model":      "gpt-6.3-astra",
		"background": true,
		"reasoning": map[string]any{
			"effort": "disabled",
			"experimental": map[string]any{
				"persistent": map[string]any{
					"deadline": "24h",
				},
			},
		},
		"tools": []any{
			map[string]any{"type": "clock"},
		},
		"input": []any{
			map[string]any{"type": "message", "role": "user", "content": "keep watching"},
			map[string]any{"type": "reasoning_deadline", "deadline": "24h"},
		},
	}
	_ = ensureCodexReasoningInclude(reqBody)
	reasoning := reqBody["reasoning"].(map[string]any)
	require.Equal(t, "disabled", reasoning["effort"])
	exp := reasoning["experimental"].(map[string]any)
	pers := exp["persistent"].(map[string]any)
	require.Equal(t, "24h", pers["deadline"])
	require.Equal(t, true, reqBody["background"])
	tools := reqBody["tools"].([]any)
	require.Equal(t, "clock", tools[0].(map[string]any)["type"])

	filtered := filterCodexInputWithOptions(reqBody["input"].([]any), codexInputFilterOptions{})
	var sawDeadline bool
	for _, raw := range filtered {
		if m, ok := raw.(map[string]any); ok && m["type"] == "reasoning_deadline" {
			sawDeadline = true
			require.Equal(t, "24h", m["deadline"])
		}
	}
	require.True(t, sawDeadline, "reasoning_deadline item must survive codex input filtering")
}
