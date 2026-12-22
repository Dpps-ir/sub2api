package service

import (
	"net/http"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
)

// DPPSCodexRetryBudget belongs to a single Responses request. The scheduler
// owns route eligibility and accounts for each original upstream failure.
type DPPSCodexRetryBudget struct {
	used      bool
	compacted bool
	capacity  *UpstreamFailoverError
}

// DPPSPlanGatedExhaustedReason marks a synthesized capacity 503 produced when
// OAuth attempts failed with plan-gated 400 and no prior 429/5xx was observed.
const DPPSPlanGatedExhaustedReason = GatewayFailureReason("dpps_plan_gated_exhausted")

const (
	dppsCodexBriefRetry          = 2 * time.Second
	dppsCodexCompactedBriefRetry = 5 * time.Second
)

// SetCompacted records whether the request payload carries a compaction
// checkpoint. Compacted sessions prefer a slightly longer same-account wait
// on transient 429 before switching seats to preserve encrypted lineage.
func (budget *DPPSCodexRetryBudget) SetCompacted(compacted bool) {
	if budget != nil {
		budget.compacted = compacted
	}
}

func (budget *DPPSCodexRetryBudget) briefRetryLimit() time.Duration {
	if budget != nil && budget.compacted {
		return dppsCodexCompactedBriefRetry
	}
	return dppsCodexBriefRetry
}

func isDPPSCodexOAuth(req *http.Request, account *Account) bool {
	return account != nil && account.Platform == PlatformOpenAI && isOpenAIOAuthAccount(account) &&
		req != nil && openai.IsCodexOfficialClientByHeaders(req.UserAgent(), req.Header.Get("Originator"))
}

// ExhaustionCause selects the error for the client when switching stops. A
// plan-gated rejection from an OAuth account is a seat-entitlement/capacity
// failure rather than an invalid client request (even if no prior 429 occurred
// or the caller is not an official Codex client). Keep only the wait hint
// across switches so private upstream details never leak.
func (budget *DPPSCodexRetryBudget) ExhaustionCause(req *http.Request, account *Account, failure *UpstreamFailoverError) *UpstreamFailoverError {
	previous := budget.capacity
	budget.capacity = nil
	if !failure.ShouldRetryNextAccount() || failure.IsCredentialFailure() || failure.RequestScopedTransient {
		return failure
	}
	if account == nil || account.Platform != PlatformOpenAI || !isOpenAIOAuthAccount(account) {
		return failure
	}
	switch failure.StatusCode {
	case http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusBadGateway, 529:
		budget.capacity = &UpstreamFailoverError{StatusCode: failure.StatusCode}
		if wait := failure.ResponseHeaders.Get("Retry-After"); wait != "" {
			budget.capacity.ResponseHeaders = http.Header{"Retry-After": {wait}}
		}
	case http.StatusBadRequest:
		if isOpenAICodexPlanGatedModelError(failure.StatusCode, failure.ResponseBody) &&
			isOpenAICompatibleModelNotFound400(failure.ResponseBody) {
			if previous != nil {
				budget.capacity = previous
				return previous
			}
			// No prior 429/5xx was observed (e.g., all entitled seats were already
			// paused/rate-limited before entering the loop). Report capacity
			// exhaustion instead of a bogus client 400 "model rejected".
			synth := &UpstreamFailoverError{
				StatusCode:    http.StatusServiceUnavailable,
				Reason:        DPPSPlanGatedExhaustedReason,
				ClientMessage: "All available accounts are currently rate-limited. Please retry later.",
				ResponseBody:  []byte(`{"error":{"message":"All available accounts are currently rate-limited. Please retry later.","type":"server_error"}}`),
			}
			budget.capacity = synth
			return synth
		}
	}
	return failure
}

func (budget *DPPSCodexRetryBudget) Limit(req *http.Request, account *Account, failure *UpstreamFailoverError) {
	if failure == nil || failure.StatusCode != http.StatusTooManyRequests ||
		!failure.RetryableOnSameAccount || failure.SameAccountRetryDeadline.IsZero() ||
		!failure.ShouldRetryNextAccount() || failure.RequestScopedTransient ||
		!isDPPSCodexOAuth(req, account) {
		return
	}

	// A large Retry-After can be clamped by the generic pool delay. Skip
	// that account for this request if its actual backoff exceeds our budget.
	now := time.Now()
	delay := failure.SameAccountRetryDelay
	if delay < openAIOAuth429RetryDelay {
		delay = openAIOAuth429RetryDelay
	}
	if reset := parseRetryAfterResetTime(failure.ResponseHeaders, now); reset != nil && reset.After(now.Add(delay)) {
		delay = reset.Sub(now)
	}
	if budget.used || delay > budget.briefRetryLimit() || !now.Add(delay).Before(failure.SameAccountRetryDeadline) {
		failure.RetryableOnSameAccount = false
		return
	}
	failure.SameAccountRetryMax = 1
	failure.SameAccountRetryDelay = delay
	budget.used = true
}

// LongRetryBackoff returns the capped cooldown duration (>2s, max 5m) when a
// transient OAuth 429 exceeded the brief retry budget and should be temporarily
// unscheduled so follow-up requests skip the throttled seat.
func LongRetryBackoff(failure *UpstreamFailoverError, now time.Time) (time.Duration, bool) {
	if failure == nil || failure.StatusCode != http.StatusTooManyRequests || failure.RetryableOnSameAccount {
		return 0, false
	}
	reset := parseRetryAfterResetTime(failure.ResponseHeaders, now)
	if reset == nil {
		return 0, false
	}
	wait := reset.Sub(now)
	if wait <= dppsCodexBriefRetry {
		return 0, false
	}
	const maxBlock = 5 * time.Minute
	if wait > maxBlock {
		wait = maxBlock
	}
	return wait, true
}
