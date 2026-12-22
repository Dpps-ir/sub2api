package service

import (
	"log/slog"
	"sync"
)

// dppsCodexFreeTierTracker tracks the last observed Free-tier state per account
// so steady-state Codex responses do not emit WARN log spam, redundant GetByID
// reads, or scheduler_outbox write amplification (codex_free_tier_detected is
// intentionally scheduler-affecting on real transitions).
type dppsCodexFreeTierTracker struct {
	mu    sync.Mutex
	state map[int64]bool
}

var dppsGlobalFreeTierTracker = &dppsCodexFreeTierTracker{
	state: make(map[int64]bool),
}

// Record records isFree for accountID and returns whether the state was
// previously known, its previous value, and whether it changed.
func (t *dppsCodexFreeTierTracker) Record(accountID int64, isFree bool) (prevKnown, prevFree, changed bool) {
	if t == nil || accountID <= 0 {
		return false, false, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	prevFree, prevKnown = t.state[accountID]
	t.state[accountID] = isFree
	if !prevKnown {
		return false, false, isFree
	}
	return true, prevFree, prevFree != isFree
}

// Reset clears tracked state (intended for unit tests).
func (t *dppsCodexFreeTierTracker) Reset() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	clear(t.state)
}

// dppsFilterCodexFreeTierUpdate strips codex_free_tier_detected from steady-state
// updates so routine writes stay scheduler-neutral. It returns transitionedToFree=true
// when the account newly entered Free-tier state on this observation.
func dppsFilterCodexFreeTierUpdate(accountID int64, updates map[string]any, primaryWindowMinutes *int) (transitionedToFree bool) {
	if len(updates) == 0 || accountID <= 0 {
		return false
	}
	isFree, present := updates["codex_free_tier_detected"].(bool)
	if !present {
		return false
	}
	prevKnown, prevFree, changed := dppsGlobalFreeTierTracker.Record(accountID, isFree)
	if isFree {
		if !prevKnown || !prevFree {
			pwin := 0
			if primaryWindowMinutes != nil {
				pwin = *primaryWindowMinutes
			}
			slog.Warn("openai_codex_free_tier_window_detected",
				"account_id", accountID,
				"primary_window_minutes", pwin,
			)
			return true
		}
		// Steady-state Free seat: omit flag so UpdateExtra stays scheduler-neutral.
		delete(updates, "codex_free_tier_detected")
		return false
	}
	// Recovery from Free -> paid must remain in updates so the scheduler re-enables the seat.
	if prevKnown && changed {
		return false
	}
	// Steady-state or newly-seen paid seat: omit flag so UpdateExtra stays scheduler-neutral.
	delete(updates, "codex_free_tier_detected")
	return false
}
