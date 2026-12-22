//go:build unit

package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type freeTierSyncRepoStub struct {
	AccountRepository
	acc        *Account
	getErr     error
	updated    map[string]any
	credsSaved map[string]any
	bulkCreds  map[string]any
}

func (r *freeTierSyncRepoStub) GetByID(_ context.Context, _ int64) (*Account, error) {
	if r.getErr != nil {
		return nil, r.getErr
	}
	if r.acc == nil {
		return nil, ErrAccountNotFound
	}
	cp := *r.acc
	cp.Credentials = shallowCopyMap(r.acc.Credentials)
	cp.Extra = shallowCopyMap(r.acc.Extra)
	return &cp, nil
}

func (r *freeTierSyncRepoStub) UpdateCredentials(_ context.Context, _ int64, creds map[string]any) error {
	r.credsSaved = shallowCopyMap(creds)
	return nil
}

func (r *freeTierSyncRepoStub) BulkUpdate(_ context.Context, _ []int64, updates AccountBulkUpdate) (int64, error) {
	r.bulkCreds = shallowCopyMap(updates.Credentials)
	return 1, nil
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

	// syncFreeTierPlanType downgrades plus -> free via targeted BulkUpdate JSONB merge
	// (never overwriting full credentials map).
	repo := &freeTierSyncRepoStub{acc: plus}
	svc := &OpenAIGatewayService{accountRepo: repo}
	svc.syncFreeTierPlanType(context.Background(), plus.ID)
	require.Equal(t, "free", repo.bulkCreds["plan_type"])
	require.Nil(t, repo.credsSaved)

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

	// Missing or zero-valued window-minute headers must NOT clobber codex_free_tier_detected to false.
	u5 := 10.0
	missingWinUpdates := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryUsedPercent: &u5}, now)
	_, hasFlag := missingWinUpdates["codex_free_tier_detected"]
	require.False(t, hasFlag, "missing window-minute headers must not write codex_free_tier_detected=false")
	zeroWin := 0
	zeroWinUpdates := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &zeroWin, SecondaryWindowMinutes: &zeroWin}, now)
	_, hasFlag = zeroWinUpdates["codex_free_tier_detected"]
	require.False(t, hasFlag, "zero window-minute headers must not write codex_free_tier_detected=false")

	// P1-01: Persisted free -> pod restart (cold tracker) -> paid response MUST retain flag=false.
	pPaid, sPaid := 300, 10080
	pFree, sFree := 43200, 0
	persistedFreeRepo := &freeTierSyncRepoStub{
		acc: &Account{
			ID: 101, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive,
			Credentials: map[string]any{"plan_type": "free"},
			Extra:       map[string]any{"codex_free_tier_detected": true},
		},
	}
	require.True(t, dppsEnsureFreeTierSeeded(context.Background(), persistedFreeRepo, 101))
	restartPaid := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pPaid, SecondaryWindowMinutes: &sPaid}, now)
	obs, wrote, trFree, trPaid := dppsFilterCodexFreeTierUpdate(101, restartPaid, &pPaid, true)
	require.False(t, obs)
	require.True(t, wrote)
	require.False(t, trFree)
	require.True(t, trPaid)
	require.Equal(t, false, restartPaid["codex_free_tier_detected"], "cold restart must clear persisted free flag on paid recovery")
	dppsGlobalFreeTierTracker.Commit(101, obs)
	dppsClearFreeTierPlanType(context.Background(), persistedFreeRepo, 101)
	require.Equal(t, "", persistedFreeRepo.bulkCreds["plan_type"])

	// P1-01 (GetByID failure): unseeded cold state MUST fail open and keep flag=false.
	dppsGlobalFreeTierTracker.Reset()
	errRepo := &freeTierSyncRepoStub{getErr: errors.New("db down")}
	require.False(t, dppsEnsureFreeTierSeeded(context.Background(), errRepo, 102))
	failOpenPaid := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pPaid, SecondaryWindowMinutes: &sPaid}, now)
	_, wrote, _, _ = dppsFilterCodexFreeTierUpdate(102, failOpenPaid, &pPaid, false)
	require.True(t, wrote)
	require.Equal(t, false, failOpenPaid["codex_free_tier_detected"])

	// P1-02: Failed UpdateExtra MUST NOT advance cached state; retry keeps flag.
	dppsGlobalFreeTierTracker.Reset()
	dppsGlobalFreeTierTracker.SeedIfUnknown(42, false)
	paid1 := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pPaid, SecondaryWindowMinutes: &sPaid}, now)
	obs, wrote, trFree, trPaid = dppsFilterCodexFreeTierUpdate(42, paid1, &pPaid, true)
	require.False(t, obs)
	require.False(t, wrote, "steady-state paid must return wroteFlag=false so delayed writes cannot clobber concurrent commits")
	require.False(t, trFree)
	require.False(t, trPaid)
	_, hasFlag = paid1["codex_free_tier_detected"]
	require.False(t, hasFlag, "steady-state paid seeded false omits flag")

	// Transition paid -> free retains flag, does NOT commit until Commit() is called.
	freeAttempt1 := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pFree, SecondaryWindowMinutes: &sFree}, now)
	obs, wrote, trFree, trPaid = dppsFilterCodexFreeTierUpdate(42, freeAttempt1, &pFree, true)
	require.True(t, obs)
	require.True(t, wrote)
	require.True(t, trFree)
	require.False(t, trPaid)
	require.Equal(t, true, freeAttempt1["codex_free_tier_detected"])
	// Simulate failed UpdateExtra (no Commit): next attempt MUST still retain flag=true.
	freeAttempt2 := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pFree, SecondaryWindowMinutes: &sFree}, now)
	obs, wrote, trFree, trPaid = dppsFilterCodexFreeTierUpdate(42, freeAttempt2, &pFree, true)
	require.True(t, obs)
	require.True(t, wrote)
	require.True(t, trFree)
	require.False(t, trPaid)
	require.Equal(t, true, freeAttempt2["codex_free_tier_detected"])
	// Now DB write succeeds: Commit.
	dppsGlobalFreeTierTracker.Commit(42, obs)

	// Steady-state free omits flag and returns wroteFlag=false (no WARN spam, no outbox storm, no clobber).
	freeSteady := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pFree, SecondaryWindowMinutes: &sFree}, now)
	obs, wrote, trFree, trPaid = dppsFilterCodexFreeTierUpdate(42, freeSteady, &pFree, true)
	require.True(t, obs)
	require.False(t, wrote)
	require.False(t, trFree)
	require.False(t, trPaid)
	_, hasFlag = freeSteady["codex_free_tier_detected"]
	require.False(t, hasFlag)

	// Recovery free -> paid retains flag=false; without Commit, retry still retains flag=false.
	paidRec1 := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pPaid, SecondaryWindowMinutes: &sPaid}, now)
	_, wrote, trFree, trPaid = dppsFilterCodexFreeTierUpdate(42, paidRec1, &pPaid, true)
	require.True(t, wrote)
	require.False(t, trFree)
	require.True(t, trPaid)
	require.Equal(t, false, paidRec1["codex_free_tier_detected"])
	paidRec2 := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pPaid, SecondaryWindowMinutes: &sPaid}, now)
	obs, wrote, _, trPaid = dppsFilterCodexFreeTierUpdate(42, paidRec2, &pPaid, true)
	require.True(t, wrote)
	require.True(t, trPaid)
	require.Equal(t, false, paidRec2["codex_free_tier_detected"])
	dppsGlobalFreeTierTracker.Commit(42, obs)

	// Re-downgrade paid -> free fires again.
	free3 := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pFree, SecondaryWindowMinutes: &sFree}, now)
	_, wrote, trFree, trPaid = dppsFilterCodexFreeTierUpdate(42, free3, &pFree, true)
	require.True(t, wrote)
	require.True(t, trFree)
	require.False(t, trPaid)
	require.Equal(t, true, free3["codex_free_tier_detected"])

	// Restart while already free: seeded true suppresses WARN spam and outbox churn.
	dppsGlobalFreeTierTracker.Reset()
	require.True(t, dppsEnsureFreeTierSeeded(context.Background(), persistedFreeRepo, 101))
	freeRestart := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pFree, SecondaryWindowMinutes: &sFree}, now)
	_, wrote, trFree, trPaid = dppsFilterCodexFreeTierUpdate(101, freeRestart, &pFree, true)
	require.False(t, wrote)
	require.False(t, trFree)
	require.False(t, trPaid)
	_, hasFlag = freeRestart["codex_free_tier_detected"]
	require.False(t, hasFlag)

	// Cross-pod staleness TTL refresh: stale false entry expires after TTL and re-seeds DB true so paid recovery writes false.
	dppsGlobalFreeTierTracker.Reset()
	fakeClock := now
	dppsGlobalFreeTierTracker.nowFn = func() time.Time { return fakeClock }
	dppsGlobalFreeTierTracker.Commit(101, false)
	fakeClock = fakeClock.Add(dppsFreeTierCacheTTL + time.Second)
	_, stillKnown := dppsGlobalFreeTierTracker.Lookup(101)
	require.False(t, stillKnown, "expired cache entry must force DB re-seed")
	require.True(t, dppsEnsureFreeTierSeeded(context.Background(), persistedFreeRepo, 101))
	ttlPaid := buildCodexUsageExtraUpdates(&OpenAICodexUsageSnapshot{PrimaryWindowMinutes: &pPaid, SecondaryWindowMinutes: &sPaid}, fakeClock)
	_, wrote, _, trPaid = dppsFilterCodexFreeTierUpdate(101, ttlPaid, &pPaid, true)
	require.True(t, wrote)
	require.True(t, trPaid)
	require.Equal(t, false, ttlPaid["codex_free_tier_detected"])

	// SeedIfUnknown never overwrites an already-committed fresh live transition.
	dppsGlobalFreeTierTracker.Reset()
	dppsGlobalFreeTierTracker.Commit(200, true)
	dppsGlobalFreeTierTracker.SeedIfUnknown(200, false)
	val, known := dppsGlobalFreeTierTracker.Lookup(200)
	require.True(t, known)
	require.True(t, val)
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
