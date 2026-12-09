package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fakeOpsAdvancedStore struct {
	cfg *OpsAdvancedSettings
}

func (f *fakeOpsAdvancedStore) GetOpsAdvancedSettings(_ context.Context) (*OpsAdvancedSettings, error) {
	if f.cfg == nil {
		f.cfg = defaultOpsAdvancedSettings()
	}
	cp := *f.cfg
	return &cp, nil
}

func (f *fakeOpsAdvancedStore) UpdateOpsAdvancedSettings(_ context.Context, cfg *OpsAdvancedSettings) (*OpsAdvancedSettings, error) {
	cp := *cfg
	normalizeOpsAdvancedSettings(&cp)
	f.cfg = &cp
	out := cp
	return &out, nil
}

type fakeAutoPauseSettingRepo struct {
	SettingRepository
	vals map[string]string
}

func (f *fakeAutoPauseSettingRepo) GetValue(_ context.Context, key string) (string, error) {
	if v, ok := f.vals[key]; ok {
		return v, nil
	}
	return "", ErrSettingNotFound
}

func (f *fakeAutoPauseSettingRepo) Set(_ context.Context, key, value string) error {
	if f.vals == nil {
		f.vals = map[string]string{}
	}
	f.vals[key] = value
	return nil
}

type fakeTempUnschedClearer struct {
	cleared []int64
}

func (f *fakeTempUnschedClearer) ClearTempUnschedulable(_ context.Context, accountID int64) error {
	f.cleared = append(f.cleared, accountID)
	return nil
}

func TestDppsSeatAutoPause_ComputePerWindowAndLivePause(t *testing.T) {
	now := time.Date(2026, 12, 9, 17, 30, 0, 0, time.UTC)
	reset5h := now.Add(2 * time.Hour)
	reset7d := now.Add(27 * time.Hour)
	defaults := OpsOpenAIAccountQuotaAutoPauseSettings{
		DefaultThreshold5h: 0.90,
		DefaultThreshold7d: 0.0, // weekly off globally
	}

	// Case 1: Account 2 scenario (5h 0% used, 7d 90% used; global 5h=90%, 7d=off).
	// Neither window should be paused under per-window defaults!
	acc2 := &Account{
		ID:       2,
		Platform: PlatformOpenAI,
		Type:     AccountTypeOAuth,
		Extra: map[string]any{
			"codex_5h_used_percent":   0.0,
			"codex_5h_reset_at":       reset5h.Format(time.RFC3339),
			"codex_7d_used_percent":   90.0,
			"codex_7d_reset_at":       reset7d.Format(time.RFC3339),
			"codex_usage_updated_at":  now.Add(-2 * time.Minute).Format(time.RFC3339),
		},
	}
	ap, pu := dppsComputeSeatAutoPause(acc2, defaults, now)
	require.Equal(t, DppsAutoPauseModeInherit, ap.Window5h.Mode)
	require.NotNil(t, ap.Window5h.EffectivePercent)
	require.Equal(t, 90, *ap.Window5h.EffectivePercent)
	require.False(t, ap.Window5h.Paused)
	require.Equal(t, DppsAutoPauseModeInherit, ap.Window7d.Mode)
	require.Nil(t, ap.Window7d.EffectivePercent)
	require.False(t, ap.Window7d.Paused)
	require.Nil(t, pu)

	// Case 2: 5h at 91% used -> paused on 5h until reset5h; 7d stays unpaused.
	acc1 := &Account{
		ID:       1,
		Platform: PlatformOpenAI,
		Type:     AccountTypeOAuth,
		Extra: map[string]any{
			"codex_5h_used_percent":  91.0,
			"codex_5h_reset_at":      reset5h.Format(time.RFC3339),
			"codex_7d_used_percent":  30.0,
			"codex_7d_reset_at":      reset7d.Format(time.RFC3339),
			"codex_usage_updated_at": now.Add(-1 * time.Minute).Format(time.RFC3339),
		},
	}
	ap1, pu1 := dppsComputeSeatAutoPause(acc1, defaults, now)
	require.True(t, ap1.Window5h.Paused)
	require.NotNil(t, ap1.Window5h.PausedUntil)
	require.True(t, ap1.Window5h.PausedUntil.Equal(reset5h))
	require.False(t, ap1.Window7d.Paused)
	require.NotNil(t, pu1)
	require.True(t, pu1.Equal(reset5h))

	// Case 3: Per-account 5h disabled -> 91% 5h is NOT paused.
	acc1.Extra["auto_pause_5h_disabled"] = true
	ap1Off, pu1Off := dppsComputeSeatAutoPause(acc1, defaults, now)
	require.Equal(t, DppsAutoPauseModeOff, ap1Off.Window5h.Mode)
	require.Nil(t, ap1Off.Window5h.EffectivePercent)
	require.False(t, ap1Off.Window5h.Paused)
	require.Nil(t, pu1Off)

	// Case 4: Custom 7d threshold 85% -> 90% 7d IS paused until reset7d even while global 7d is off.
	acc2.Extra["auto_pause_7d_threshold"] = 0.85
	ap2Custom, pu2Custom := dppsComputeSeatAutoPause(acc2, defaults, now)
	require.Equal(t, DppsAutoPauseModeCustom, ap2Custom.Window7d.Mode)
	require.NotNil(t, ap2Custom.Window7d.ThresholdPercent)
	require.Equal(t, 85, *ap2Custom.Window7d.ThresholdPercent)
	require.True(t, ap2Custom.Window7d.Paused)
	require.NotNil(t, pu2Custom)
	require.True(t, pu2Custom.Equal(reset7d))

	// Case 5: Legacy temp_unschedulable_until with threshold reason on 7d is surfaced on Window7d.
	legacyReason := BuildDetailedAccountSchedulingThresholdReason(AccountSchedulingThresholdReasonInput{
		Platform:         PlatformOpenAI,
		Window:           "7d",
		ThresholdPercent: 90,
		UsedPercent:      90,
		Until:            reset7d,
		Now:              now,
	})
	accLegacy := &Account{
		ID:                      9,
		Platform:                PlatformOpenAI,
		Type:                    AccountTypeOAuth,
		TempUnschedulableUntil:  &reset7d,
		TempUnschedulableReason: legacyReason,
	}
	apLeg, puLeg := dppsComputeSeatAutoPause(accLegacy, defaults, now)
	require.False(t, apLeg.Window5h.Paused)
	require.True(t, apLeg.Window7d.Paused)
	require.NotNil(t, puLeg)
	require.True(t, puLeg.Equal(reset7d))
}

func TestDppsSeatService_SetAutoPauseDefaultsRetiresLegacyAndClearsLocks(t *testing.T) {
	ctx := context.Background()
	ops := &fakeOpsAdvancedStore{cfg: defaultOpsAdvancedSettings()}
	ops.cfg.DisplayOpenAITokenStats = true // unrelated field must survive
	settingRepo := &fakeAutoPauseSettingRepo{
		vals: map[string]string{
			SettingKeyAccountSchedulingThresholds: `{"anthropic":85,"grok":100,"openai":90}`,
		},
	}
	clearer := &fakeTempUnschedClearer{}
	repo := &dppsSeatTestRepo{
		clearLegacyFn: func(context.Context) ([]int64, error) {
			return []int64{2, 4}, nil
		},
	}
	svc := NewDppsSeatService(repo, nil, nil, nil, nil)
	svc.SetAutoPauseDeps(ops, settingRepo, nil, clearer)

	p90 := 90
	out, err := svc.SetAutoPauseDefaults(ctx, DppsAutoPauseDefaults{
		DefaultThreshold5hPercent: &p90,
		DefaultThreshold7dPercent: nil,
	})
	require.NoError(t, err)
	require.NotNil(t, out.DefaultThreshold5hPercent)
	require.Equal(t, 90, *out.DefaultThreshold5hPercent)
	require.Nil(t, out.DefaultThreshold7dPercent)
	require.True(t, ops.cfg.DisplayOpenAITokenStats, "unrelated ops advanced setting must be preserved")
	require.InDelta(t, 0.90, ops.cfg.OpenAIAccountQuotaAutoPause.DefaultThreshold5h, 1e-9)
	require.Equal(t, 0.0, ops.cfg.OpenAIAccountQuotaAutoPause.DefaultThreshold7d)

	// Legacy openai threshold retired to 100 while anthropic stayed 85.
	var stored map[string]int
	require.NoError(t, json.Unmarshal([]byte(settingRepo.vals[SettingKeyAccountSchedulingThresholds]), &stored))
	require.Equal(t, 100, stored[PlatformOpenAI])
	require.Equal(t, 85, stored[PlatformAnthropic])
	require.Equal(t, []int64{2, 4}, clearer.cleared)

	// Validation rejects out-of-range values.
	zero := 0
	hundred := 100
	_, err = svc.SetAutoPauseDefaults(ctx, DppsAutoPauseDefaults{DefaultThreshold5hPercent: &zero})
	require.Error(t, err)
	_, err = svc.SetAutoPauseDefaults(ctx, DppsAutoPauseDefaults{DefaultThreshold7dPercent: &hundred})
	require.Error(t, err)
}

func TestDppsSeatService_SetSeatAutoPauseValidationAndClearCache(t *testing.T) {
	ctx := context.Background()
	ops := &fakeOpsAdvancedStore{cfg: defaultOpsAdvancedSettings()}
	ops.cfg.OpenAIAccountQuotaAutoPause.DefaultThreshold5h = 0.90
	clearer := &fakeTempUnschedClearer{}
	repo := &dppsSeatTestRepo{
		setAutoPauseFn: func(_ context.Context, accountID int64, patch DppsSeatAutoPausePatch) (*Account, bool, error) {
			extra := map[string]any{}
			if patch.Window7d != nil && patch.Window7d.Mode == DppsAutoPauseModeOff {
				extra["auto_pause_7d_disabled"] = true
			}
			return &Account{ID: accountID, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Extra: extra}, true, nil
		},
	}
	svc := NewDppsSeatService(repo, nil, nil, nil, nil)
	svc.SetAutoPauseDeps(ops, nil, nil, clearer)

	res, err := svc.SetSeatAutoPause(ctx, 2, DppsSeatAutoPausePatch{
		Window7d: &DppsWindowAutoPausePatch{Mode: DppsAutoPauseModeOff},
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), res.ID)
	require.Equal(t, DppsAutoPauseModeInherit, res.AutoPause.Window5h.Mode)
	require.Equal(t, DppsAutoPauseModeOff, res.AutoPause.Window7d.Mode)
	require.Equal(t, []int64{2}, clearer.cleared)

	// Validation failures.
	p95 := 95
	p100 := 100
	_, err = svc.SetSeatAutoPause(ctx, 0, DppsSeatAutoPausePatch{Window5h: &DppsWindowAutoPausePatch{Mode: DppsAutoPauseModeOff}})
	require.Error(t, err)
	_, err = svc.SetSeatAutoPause(ctx, 2, DppsSeatAutoPausePatch{})
	require.Error(t, err)
	_, err = svc.SetSeatAutoPause(ctx, 2, DppsSeatAutoPausePatch{Window5h: &DppsWindowAutoPausePatch{Mode: "bogus"}})
	require.Error(t, err)
	_, err = svc.SetSeatAutoPause(ctx, 2, DppsSeatAutoPausePatch{Window5h: &DppsWindowAutoPausePatch{Mode: DppsAutoPauseModeCustom}})
	require.Error(t, err)
	_, err = svc.SetSeatAutoPause(ctx, 2, DppsSeatAutoPausePatch{Window5h: &DppsWindowAutoPausePatch{Mode: DppsAutoPauseModeCustom, ThresholdPercent: &p100}})
	require.Error(t, err)
	_, err = svc.SetSeatAutoPause(ctx, 2, DppsSeatAutoPausePatch{Window5h: &DppsWindowAutoPausePatch{Mode: DppsAutoPauseModeOff, ThresholdPercent: &p95}})
	require.Error(t, err)
}
