package service

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"strings"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const (
	// DppsAutoPauseModeInherit follows the global default threshold for the window.
	DppsAutoPauseModeInherit = "inherit"
	// DppsAutoPauseModeOff explicitly disables auto-pause for the window (account runs to 100%).
	DppsAutoPauseModeOff = "off"
	// DppsAutoPauseModeCustom sets a per-account threshold percent (1..99) for the window.
	DppsAutoPauseModeCustom = "custom"
)

// DppsSeatWindowAutoPause describes the effective and configured auto-pause state of one quota window (5h or 7d).
type DppsSeatWindowAutoPause struct {
	Mode             string     `json:"mode"`
	ThresholdPercent *int       `json:"threshold_percent"`
	EffectivePercent *int       `json:"effective_percent"`
	Paused           bool       `json:"paused"`
	PausedUntil      *time.Time `json:"paused_until"`
}

// DppsSeatAutoPause holds independent 5-hour and weekly auto-pause state for an OpenAI OAuth seat.
type DppsSeatAutoPause struct {
	Window5h DppsSeatWindowAutoPause `json:"window_5h"`
	Window7d DppsSeatWindowAutoPause `json:"window_7d"`
}

// DppsAutoPauseDefaults is the global default 5-hour and weekly auto-pause thresholds in whole percent (1..99, nil = off).
type DppsAutoPauseDefaults struct {
	DefaultThreshold5hPercent *int `json:"default_threshold_5h_percent"`
	DefaultThreshold7dPercent *int `json:"default_threshold_7d_percent"`
}

// DppsWindowAutoPausePatch requests a new configuration for one window.
type DppsWindowAutoPausePatch struct {
	Mode             string `json:"mode"`
	ThresholdPercent *int   `json:"threshold_percent,omitempty"`
}

// DppsSeatAutoPausePatch updates 5-hour, weekly, or both auto-pause settings on one seat.
// An omitted window is left unchanged.
type DppsSeatAutoPausePatch struct {
	Window5h *DppsWindowAutoPausePatch `json:"window_5h,omitempty"`
	Window7d *DppsWindowAutoPausePatch `json:"window_7d,omitempty"`
}

// DppsSetSeatAutoPauseResult is returned by PUT /api/v1/dpps/seats/:id/auto-pause.
type DppsSetSeatAutoPauseResult struct {
	ID          int64             `json:"id"`
	AutoPause   DppsSeatAutoPause `json:"auto_pause"`
	PausedUntil *time.Time        `json:"paused_until"`
}

type dppsOpsAdvancedSettingsStore interface {
	GetOpsAdvancedSettings(ctx context.Context) (*OpsAdvancedSettings, error)
	UpdateOpsAdvancedSettings(ctx context.Context, cfg *OpsAdvancedSettings) (*OpsAdvancedSettings, error)
}

type dppsOpenAIQuotaDefaultsReader interface {
	GetOpenAIQuotaAutoPauseSettings(ctx context.Context) OpsOpenAIAccountQuotaAutoPauseSettings
}

type dppsTempUnschedClearer interface {
	ClearTempUnschedulable(ctx context.Context, accountID int64) error
}

// SetAutoPauseDeps wires optional runtime services used by the per-window auto-pause endpoints.
func (s *DppsSeatService) SetAutoPauseDeps(
	ops dppsOpsAdvancedSettingsStore,
	settingRepo SettingRepository,
	defaultsReader dppsOpenAIQuotaDefaultsReader,
	tempUnschedClearer dppsTempUnschedClearer,
) {
	if s == nil {
		return
	}
	s.opsSettings = ops
	s.settingRepo = settingRepo
	s.quotaDefaultsReader = defaultsReader
	s.tempUnschedClearer = tempUnschedClearer
}

// ValidateDppsAutoPauseDefaults validates global 5h/7d default threshold percentages (nil = off, or 1..99).
func ValidateDppsAutoPauseDefaults(d DppsAutoPauseDefaults) error {
	if d.DefaultThreshold5hPercent != nil && (*d.DefaultThreshold5hPercent < 1 || *d.DefaultThreshold5hPercent > 99) {
		return infraerrors.BadRequest("INVALID_REQUEST", "default_threshold_5h_percent must be an integer 1..99 or null")
	}
	if d.DefaultThreshold7dPercent != nil && (*d.DefaultThreshold7dPercent < 1 || *d.DefaultThreshold7dPercent > 99) {
		return infraerrors.BadRequest("INVALID_REQUEST", "default_threshold_7d_percent must be an integer 1..99 or null")
	}
	return nil
}

// ValidateDppsWindowAutoPausePatch validates one window's mode and optional threshold percentage.
func ValidateDppsWindowAutoPausePatch(p *DppsWindowAutoPausePatch) error {
	if p == nil {
		return nil
	}
	switch p.Mode {
	case DppsAutoPauseModeInherit, DppsAutoPauseModeOff:
		if p.ThresholdPercent != nil {
			return infraerrors.BadRequest("INVALID_REQUEST", "threshold_percent must be omitted or null unless mode is custom")
		}
		return nil
	case DppsAutoPauseModeCustom:
		if p.ThresholdPercent == nil || *p.ThresholdPercent < 1 || *p.ThresholdPercent > 99 {
			return infraerrors.BadRequest("INVALID_REQUEST", "threshold_percent must be an integer 1..99 when mode is custom")
		}
		return nil
	default:
		return infraerrors.BadRequest("INVALID_REQUEST", "mode must be inherit, off, or custom")
	}
}

// ValidateDppsSeatAutoPausePatch checks that at least one window is patched and each patch is valid.
func ValidateDppsSeatAutoPausePatch(patch DppsSeatAutoPausePatch) error {
	if patch.Window5h == nil && patch.Window7d == nil {
		return infraerrors.BadRequest("INVALID_REQUEST", "at least one of window_5h or window_7d is required")
	}
	if err := ValidateDppsWindowAutoPausePatch(patch.Window5h); err != nil {
		return err
	}
	if err := ValidateDppsWindowAutoPausePatch(patch.Window7d); err != nil {
		return err
	}
	return nil
}

// GetAutoPauseDefaults returns the global default 5-hour and weekly auto-pause thresholds.
func (s *DppsSeatService) GetAutoPauseDefaults(ctx context.Context) (*DppsAutoPauseDefaults, error) {
	if s == nil {
		return nil, infraerrors.ServiceUnavailable("SEAT_SERVICE_UNAVAILABLE", "seat service unavailable")
	}
	if s.opsSettings != nil {
		cfg, err := s.opsSettings.GetOpsAdvancedSettings(ctx)
		if err != nil {
			return nil, err
		}
		if cfg == nil {
			return &DppsAutoPauseDefaults{}, nil
		}
		res := dppsAutoPauseDefaultsFromOps(cfg.OpenAIAccountQuotaAutoPause)
		return &res, nil
	}
	if s.quotaDefaultsReader != nil {
		res := dppsAutoPauseDefaultsFromOps(s.quotaDefaultsReader.GetOpenAIQuotaAutoPauseSettings(ctx))
		return &res, nil
	}
	return nil, infraerrors.ServiceUnavailable("SEAT_SERVICE_UNAVAILABLE", "auto-pause settings store unavailable")
}

// SetAutoPauseDefaults persists global 5-hour and weekly auto-pause thresholds, retires the legacy single-threshold
// OpenAI lock (setting account_scheduling_thresholds.openai = 100), and clears legacy threshold temp-unschedulable locks.
func (s *DppsSeatService) SetAutoPauseDefaults(ctx context.Context, req DppsAutoPauseDefaults) (*DppsAutoPauseDefaults, error) {
	if err := ValidateDppsAutoPauseDefaults(req); err != nil {
		return nil, err
	}
	if s == nil || s.opsSettings == nil {
		return nil, infraerrors.ServiceUnavailable("SEAT_SERVICE_UNAVAILABLE", "auto-pause settings store unavailable")
	}

	cfg, err := s.opsSettings.GetOpsAdvancedSettings(ctx)
	if err != nil {
		return nil, err
	}
	if cfg == nil {
		cfg = defaultOpsAdvancedSettings()
	}
	cfg.OpenAIAccountQuotaAutoPause.DefaultThreshold5h = dppsPercentPtrToRatio(req.DefaultThreshold5hPercent)
	cfg.OpenAIAccountQuotaAutoPause.DefaultThreshold7d = dppsPercentPtrToRatio(req.DefaultThreshold7dPercent)

	updated, err := s.opsSettings.UpdateOpsAdvancedSettings(ctx, cfg)
	if err != nil {
		return nil, err
	}

	// Retire the legacy single-threshold OpenAI pause (D-306) so it never competes with per-window auto-pause.
	if err := s.disableLegacyOpenAISchedulingThreshold(ctx); err != nil {
		slog.Warn("dpps_auto_pause_disable_legacy_threshold_failed", "error", err)
	}
	if s.seatRepo != nil {
		clearedIDs, clearErr := s.seatRepo.ClearLegacyThresholdPauses(ctx)
		if clearErr != nil {
			slog.Warn("dpps_auto_pause_clear_legacy_pauses_failed", "error", clearErr)
		} else if s.tempUnschedClearer != nil {
			for _, id := range clearedIDs {
				if err := s.tempUnschedClearer.ClearTempUnschedulable(ctx, id); err != nil {
					slog.Warn("dpps_auto_pause_clear_temp_unsched_cache_failed", "account_id", id, "error", err)
				}
			}
		}
	}

	var out DppsAutoPauseDefaults
	if updated != nil {
		out = dppsAutoPauseDefaultsFromOps(updated.OpenAIAccountQuotaAutoPause)
	}
	return &out, nil
}

// SetSeatAutoPause updates per-window (5h and/or weekly) auto-pause configuration on one OpenAI OAuth seat.
func (s *DppsSeatService) SetSeatAutoPause(ctx context.Context, accountID int64, patch DppsSeatAutoPausePatch) (*DppsSetSeatAutoPauseResult, error) {
	if accountID <= 0 {
		return nil, ErrDppsInvalidAccountID
	}
	if err := ValidateDppsSeatAutoPausePatch(patch); err != nil {
		return nil, err
	}
	if s == nil || s.seatRepo == nil {
		return nil, infraerrors.ServiceUnavailable("SEAT_SERVICE_UNAVAILABLE", "seat service unavailable")
	}

	acc, clearedLegacy, err := s.seatRepo.SetAccountAutoPause(ctx, accountID, patch)
	if err != nil {
		return nil, err
	}
	if clearedLegacy && s.tempUnschedClearer != nil {
		if clearErr := s.tempUnschedClearer.ClearTempUnschedulable(ctx, accountID); clearErr != nil {
			slog.Warn("dpps_seat_auto_pause_clear_temp_unsched_cache_failed", "account_id", accountID, "error", clearErr)
		}
	}
	if acc == nil {
		return nil, ErrDppsSeatNotFound
	}
	defaults := s.currentQuotaAutoPauseSettings(ctx)
	autoPause, pausedUntil := dppsComputeSeatAutoPause(acc, defaults, s.currentTime())
	return &DppsSetSeatAutoPauseResult{
		ID:          accountID,
		AutoPause:   autoPause,
		PausedUntil: pausedUntil,
	}, nil
}

func (s *DppsSeatService) currentQuotaAutoPauseSettings(ctx context.Context) OpsOpenAIAccountQuotaAutoPauseSettings {
	if s == nil {
		return OpsOpenAIAccountQuotaAutoPauseSettings{}
	}
	if s.opsSettings != nil {
		if cfg, err := s.opsSettings.GetOpsAdvancedSettings(ctx); err == nil && cfg != nil {
			return cfg.OpenAIAccountQuotaAutoPause
		}
	}
	if s.quotaDefaultsReader != nil {
		return s.quotaDefaultsReader.GetOpenAIQuotaAutoPauseSettings(ctx)
	}
	return OpsOpenAIAccountQuotaAutoPauseSettings{}
}

// disableLegacyOpenAISchedulingThreshold sets ONLY account_scheduling_thresholds["openai"] = 100
// while preserving every other platform threshold and setting untouched.
func (s *DppsSeatService) disableLegacyOpenAISchedulingThreshold(ctx context.Context) error {
	if s == nil || s.settingRepo == nil {
		return nil
	}
	thresholds := defaultAccountSchedulingThresholds()
	raw, err := s.settingRepo.GetValue(ctx, SettingKeyAccountSchedulingThresholds)
	if err != nil && !errors.Is(err, ErrSettingNotFound) {
		return err
	}
	if strings.TrimSpace(raw) != "" {
		var parsed map[string]int
		if jerr := json.Unmarshal([]byte(raw), &parsed); jerr == nil {
			for k, v := range parsed {
				thresholds[k] = v
			}
		}
	}
	if thresholds[PlatformOpenAI] == 100 {
		return nil
	}
	thresholds[PlatformOpenAI] = 100
	encoded, err := json.Marshal(thresholds)
	if err != nil {
		return err
	}
	if err := s.settingRepo.Set(ctx, SettingKeyAccountSchedulingThresholds, string(encoded)); err != nil {
		return err
	}
	accountSchedulingThresholdsSF.Forget(SettingKeyAccountSchedulingThresholds)
	accountSchedulingThresholdsCache.Store(&cachedAccountSchedulingThresholds{
		thresholds: cloneAccountSchedulingThresholds(thresholds),
		expiresAt:  time.Now().Add(accountSchedulingThresholdsCacheTTL).UnixNano(),
	})
	return nil
}

func dppsAutoPauseDefaultsFromOps(ops OpsOpenAIAccountQuotaAutoPauseSettings) DppsAutoPauseDefaults {
	return DppsAutoPauseDefaults{
		DefaultThreshold5hPercent: dppsRatioToPercentPtr(ops.DefaultThreshold5h),
		DefaultThreshold7dPercent: dppsRatioToPercentPtr(ops.DefaultThreshold7d),
	}
}

func dppsRatioToPercentPtr(ratio float64) *int {
	clamped := clamp01(ratio)
	if clamped <= 0 || clamped >= 1 {
		return nil
	}
	pct := int(math.Round(clamped * 100))
	if pct < 1 {
		pct = 1
	}
	if pct > 99 {
		pct = 99
	}
	return &pct
}

func dppsPercentPtrToRatio(pct *int) float64 {
	if pct == nil || *pct <= 0 || *pct >= 100 {
		return 0
	}
	return float64(*pct) / 100.0
}

func dppsComputeSeatAutoPause(acc *Account, defaults OpsOpenAIAccountQuotaAutoPauseSettings, now time.Time) (DppsSeatAutoPause, *time.Time) {
	w5 := dppsComputeWindowAutoPause(acc, "5h", defaults.DefaultThreshold5h, now)
	w7 := dppsComputeWindowAutoPause(acc, "7d", defaults.DefaultThreshold7d, now)

	var pausedUntil *time.Time
	pickLater := func(t *time.Time) {
		if t == nil || !t.After(now) {
			return
		}
		u := t.UTC()
		if pausedUntil == nil || u.After(*pausedUntil) {
			pausedUntil = &u
		}
	}
	if acc != nil && acc.TempUnschedulableUntil != nil && acc.TempUnschedulableUntil.After(now) {
		pickLater(acc.TempUnschedulableUntil)
	}
	if w5.Paused {
		pickLater(w5.PausedUntil)
	}
	if w7.Paused {
		pickLater(w7.PausedUntil)
	}
	return DppsSeatAutoPause{Window5h: w5, Window7d: w7}, pausedUntil
}

func dppsComputeWindowAutoPause(acc *Account, window string, defaultRatio float64, now time.Time) DppsSeatWindowAutoPause {
	disabledKey := "auto_pause_" + window + "_disabled"
	thresholdKey := "auto_pause_" + window + "_threshold"

	var extra map[string]any
	if acc != nil {
		extra = acc.Extra
	}

	disabled := resolveAccountExtraBool(extra, disabledKey)
	customRaw, hasCustom := resolveAccountExtraNumber(extra, thresholdKey)
	customRatio := clamp01(customRaw)
	defaultClamped := clamp01(defaultRatio)

	out := DppsSeatWindowAutoPause{Mode: DppsAutoPauseModeInherit}
	var effectiveRatio float64
	if disabled {
		out.Mode = DppsAutoPauseModeOff
	} else if hasCustom && customRatio > 0 && customRatio < 1 {
		out.Mode = DppsAutoPauseModeCustom
		out.ThresholdPercent = dppsRatioToPercentPtr(customRatio)
		out.EffectivePercent = dppsRatioToPercentPtr(customRatio)
		effectiveRatio = customRatio
	} else {
		out.Mode = DppsAutoPauseModeInherit
		if defaultClamped > 0 && defaultClamped < 1 {
			out.EffectivePercent = dppsRatioToPercentPtr(defaultClamped)
			effectiveRatio = defaultClamped
		}
	}

	// 1. Live per-window quota auto-pause check (matches shouldAutoPauseOpenAIAccountByQuota).
	if !disabled && effectiveRatio > 0 && acc != nil {
		if utilization, ok := resolveOpenAIQuotaUtilization(extra, window, now); ok && utilization >= effectiveRatio {
			out.Paused = true
			if resetAt, hasReset := dppsWindowResetTime(extra, window, now); hasReset {
				u := resetAt.UTC()
				out.PausedUntil = &u
			}
		}
	}

	// 2. Legacy single-threshold temp_unschedulable_until still active in DB for this window.
	if !out.Paused && acc != nil && acc.TempUnschedulableUntil != nil && acc.TempUnschedulableUntil.After(now) {
		if payload, ok := parseTempUnschedReasonPayload(acc.TempUnschedulableReason); ok &&
			payload.Source == AccountSchedulingThresholdReasonSource &&
			strings.EqualFold(payload.Window, window) {
			out.Paused = true
			u := acc.TempUnschedulableUntil.UTC()
			out.PausedUntil = &u
		}
	}

	return out
}

func dppsWindowResetTime(extra map[string]any, window string, now time.Time) (time.Time, bool) {
	if len(extra) == 0 {
		return time.Time{}, false
	}
	if p := buildCodexUsageProgressFromExtra(extra, window, now); p != nil && p.ResetsAt != nil && p.ResetsAt.After(now) {
		return p.ResetsAt.UTC(), true
	}
	if t, ok := openAICodexWindowResetAt(extra, window); ok && t.After(now) {
		return t.UTC(), true
	}
	return time.Time{}, false
}
