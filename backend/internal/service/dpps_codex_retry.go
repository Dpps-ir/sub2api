package service

import (
	"net/http"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
)

// DPPSCodexRetryBudget belongs to a single Responses request. The scheduler
// owns route eligibility and accounts for each original upstream failure.
type DPPSCodexRetryBudget struct {
	used     bool
	capacity *UpstreamFailoverError
}

const dppsCodexBriefRetry = 2 * time.Second

func isDPPSCodexOAuth(req *http.Request, account *Account) bool {
	return account != nil && account.Platform == PlatformOpenAI && isOpenAIOAuthAccount(account) &&
		req != nil && openai.IsCodexOfficialClientByHeaders(req.UserAgent(), req.Header.Get("Originator"))
}

// ExhaustionCause selects the error for the client when switching stops. A
// later account's plan restriction cannot invalidate a request that another
// route could serve after backoff. Keep only the wait hint across switches.
func (budget *DPPSCodexRetryBudget) ExhaustionCause(req *http.Request, account *Account, failure *UpstreamFailoverError) *UpstreamFailoverError {
	previous := budget.capacity
	budget.capacity = nil
	if !failure.ShouldRetryNextAccount() || failure.IsCredentialFailure() || failure.RequestScopedTransient ||
		!isDPPSCodexOAuth(req, account) {
		return failure
	}
	switch failure.StatusCode {
	case http.StatusTooManyRequests:
		budget.capacity = &UpstreamFailoverError{StatusCode: http.StatusTooManyRequests}
		if wait := failure.ResponseHeaders.Get("Retry-After"); wait != "" {
			budget.capacity.ResponseHeaders = http.Header{"Retry-After": {wait}}
		}
	case http.StatusBadRequest:
		if previous != nil && isOpenAICodexPlanGatedModelError(failure.StatusCode, failure.ResponseBody) &&
			isOpenAICompatibleModelNotFound400(failure.ResponseBody) {
			budget.capacity = previous
			return previous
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
	if budget.used || delay > dppsCodexBriefRetry || !now.Add(delay).Before(failure.SameAccountRetryDeadline) {
		failure.RetryableOnSameAccount = false
		return
	}
	failure.SameAccountRetryMax = 1
	failure.SameAccountRetryDelay = delay
	budget.used = true
}
