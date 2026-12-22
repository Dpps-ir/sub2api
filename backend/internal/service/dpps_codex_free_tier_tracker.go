package service

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"
)

const dppsFreeTierCacheTTL = 5 * time.Minute

type dppsFreeTierCacheEntry struct {
	free      bool
	updatedAt time.Time
}

// dppsCodexFreeTierTracker caches the last DB-persisted Free-tier flag per
// account with a bounded TTL so steady-state Codex responses do not emit WARN
// log spam, redundant GetByID reads, or scheduler_outbox write amplification
// (codex_free_tier_detected is intentionally scheduler-affecting on real
// transitions).
//
// Invariants:
//  1. Cold or TTL-expired entries are seeded from authoritative persisted state
//     (DB via GetByID, or a caller-held Account.Extra) before suppressing a
//     recovery write (false). If seeding fails, fail open (keep the flag in
//     updates so Postgres converges; commit once UpdateExtra succeeds).
//  2. State is committed ONLY when codex_free_tier_detected was actually
//     written (wroteFlag == true) AND accountRepo.UpdateExtra succeeded, so a
//     transient DB error never drops a transition and a delayed steady-state
//     flag-less write can never clobber a concurrent transition.
type dppsCodexFreeTierTracker struct {
	mu    sync.Mutex
	state map[int64]dppsFreeTierCacheEntry
	ttl   time.Duration
	nowFn func() time.Time
}

var dppsGlobalFreeTierTracker = &dppsCodexFreeTierTracker{
	state: make(map[int64]dppsFreeTierCacheEntry),
	ttl:   dppsFreeTierCacheTTL,
	nowFn: time.Now,
}

func (t *dppsCodexFreeTierTracker) now() time.Time {
	if t != nil && t.nowFn != nil {
		return t.nowFn()
	}
	return time.Now()
}

func (t *dppsCodexFreeTierTracker) effectiveTTL() time.Duration {
	if t != nil && t.ttl > 0 {
		return t.ttl
	}
	return dppsFreeTierCacheTTL
}

// Lookup returns the cached persisted Free-tier flag for accountID when fresh
// (within TTL). Expired entries return known=false so callers re-seed from DB.
func (t *dppsCodexFreeTierTracker) Lookup(accountID int64) (persistedFree, known bool) {
	if t == nil || accountID <= 0 {
		return false, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	entry, exists := t.state[accountID]
	if !exists || t.now().Sub(entry.updatedAt) >= t.effectiveTTL() {
		return false, false
	}
	return entry.free, true
}

// SeedIfUnknown records persistedFree when accountID has no fresh entry,
// preventing a stale read from overwriting a newer committed transition.
func (t *dppsCodexFreeTierTracker) SeedIfUnknown(accountID int64, persistedFree bool) {
	if t == nil || accountID <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	if entry, exists := t.state[accountID]; exists && now.Sub(entry.updatedAt) < t.effectiveTTL() {
		return
	}
	t.state[accountID] = dppsFreeTierCacheEntry{free: persistedFree, updatedAt: now}
}

// Commit records isFree after an UpdateExtra that wrote codex_free_tier_detected
// has succeeded.
func (t *dppsCodexFreeTierTracker) Commit(accountID int64, isFree bool) {
	if t == nil || accountID <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state[accountID] = dppsFreeTierCacheEntry{free: isFree, updatedAt: t.now()}
}

// Reset clears tracked state and restores default TTL/clock (for unit tests).
func (t *dppsCodexFreeTierTracker) Reset() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	clear(t.state)
	t.ttl = dppsFreeTierCacheTTL
	t.nowFn = time.Now
}

func dppsAccountFreeTierFlag(acc *Account) bool {
	if acc == nil || acc.Extra == nil {
		return false
	}
	flagged, ok := acc.Extra["codex_free_tier_detected"].(bool)
	return ok && flagged
}

// dppsEnsureFreeTierSeeded loads the authoritative DB codex_free_tier_detected
// flag when cold or TTL-expired. On GetByID failure it returns false so the
// caller fails open (keeps the flag in updates and commits only if UpdateExtra
// succeeds).
func dppsEnsureFreeTierSeeded(ctx context.Context, repo AccountRepository, accountID int64) bool {
	if accountID <= 0 {
		return false
	}
	if _, known := dppsGlobalFreeTierTracker.Lookup(accountID); known {
		return true
	}
	if repo == nil {
		return false
	}
	acc, err := repo.GetByID(ctx, accountID)
	if err != nil || acc == nil {
		return false
	}
	dppsGlobalFreeTierTracker.SeedIfUnknown(accountID, dppsAccountFreeTierFlag(acc))
	return true
}

// dppsFilterCodexFreeTierUpdate strips codex_free_tier_detected from steady-state
// updates so routine writes stay scheduler-neutral without mutating the tracker
// cache. Callers MUST invoke dppsGlobalFreeTierTracker.Commit(accountID,
// observedFree) ONLY after UpdateExtra succeeds AND wroteFlag is true.
func dppsFilterCodexFreeTierUpdate(accountID int64, updates map[string]any, primaryWindowMinutes *int, seeded bool) (observedFree, wroteFlag, transitionedToFree, transitionedToPaid bool) {
	if len(updates) == 0 || accountID <= 0 {
		return false, false, false, false
	}
	isFree, present := updates["codex_free_tier_detected"].(bool)
	if !present {
		return false, false, false, false
	}
	if !seeded {
		// Unseeded cold state: fail open (keep flag in updates) so a recovery
		// (true->false) or downgrade (false->true) is never suppressed.
		if isFree {
			dppsWarnFreeTierDetected(accountID, primaryWindowMinutes)
			return true, true, true, false
		}
		return false, true, false, false
	}
	prevFree, prevKnown := dppsGlobalFreeTierTracker.Lookup(accountID)
	if !prevKnown {
		if isFree {
			dppsWarnFreeTierDetected(accountID, primaryWindowMinutes)
			return true, true, true, false
		}
		return false, true, false, false
	}
	if isFree {
		if !prevFree {
			dppsWarnFreeTierDetected(accountID, primaryWindowMinutes)
			return true, true, true, false
		}
		// Steady-state Free seat: omit flag so UpdateExtra stays scheduler-neutral.
		// wroteFlag=false ensures a delayed steady-state write cannot clobber a concurrent Commit.
		delete(updates, "codex_free_tier_detected")
		return true, false, false, false
	}
	// Recovery from Free -> paid must remain in updates so the scheduler re-enables the seat.
	if prevFree {
		return false, true, false, true
	}
	// Steady-state paid seat: omit flag so UpdateExtra stays scheduler-neutral.
	// wroteFlag=false ensures a delayed steady-state write cannot clobber a concurrent Commit.
	delete(updates, "codex_free_tier_detected")
	return false, false, false, false
}

func dppsWarnFreeTierDetected(accountID int64, primaryWindowMinutes *int) {
	pwin := 0
	if primaryWindowMinutes != nil {
		pwin = *primaryWindowMinutes
	}
	slog.Warn("openai_codex_free_tier_window_detected",
		"account_id", accountID,
		"primary_window_minutes", pwin,
	)
}

// dppsSyncFreeTierPlanType performs a targeted single-key JSONB merge to set
// credentials.plan_type="free" without clobbering concurrent OAuth token
// rotations (unlike full-map UpdateCredentials).
func dppsSyncFreeTierPlanType(ctx context.Context, repo AccountRepository, accountID int64) {
	if repo == nil || accountID <= 0 {
		return
	}
	acc, err := repo.GetByID(ctx, accountID)
	if err != nil || acc == nil || acc.Platform != PlatformOpenAI || !acc.IsOpenAIOAuth() || acc.IsCredentialShadow() {
		return
	}
	currentPlan := strings.ToLower(strings.TrimSpace(acc.GetCredential("plan_type")))
	if currentPlan == "free" {
		return
	}
	if _, err := repo.BulkUpdate(ctx, []int64{accountID}, AccountBulkUpdate{
		Credentials: map[string]any{"plan_type": "free"},
	}); err != nil {
		slog.Warn("openai_codex_plan_type_downgrade_sync_failed", "account_id", accountID, "err", err)
		return
	}
	slog.Warn("openai_codex_plan_type_downgraded_to_free", "account_id", accountID, "previous_plan_type", currentPlan)
}

// dppsClearFreeTierPlanType clears a stale credentials.plan_type="free" via a
// targeted single-key JSONB merge when live paid rate-limit headers confirm the
// seat has recovered from Free tier before its next OAuth token refresh.
func dppsClearFreeTierPlanType(ctx context.Context, repo AccountRepository, accountID int64) {
	if repo == nil || accountID <= 0 {
		return
	}
	acc, err := repo.GetByID(ctx, accountID)
	if err != nil || acc == nil || acc.Platform != PlatformOpenAI || !acc.IsOpenAIOAuth() || acc.IsCredentialShadow() {
		return
	}
	currentPlan := strings.ToLower(strings.TrimSpace(acc.GetCredential("plan_type")))
	if currentPlan != "free" {
		return
	}
	if _, err := repo.BulkUpdate(ctx, []int64{accountID}, AccountBulkUpdate{
		Credentials: map[string]any{"plan_type": ""},
	}); err != nil {
		slog.Warn("openai_codex_plan_type_recovery_sync_failed", "account_id", accountID, "err", err)
		return
	}
	slog.Info("openai_codex_plan_type_recovered_from_free", "account_id", accountID)
}
