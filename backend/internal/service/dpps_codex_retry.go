package service

import (
	"net/http"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
)

// DPPSCodexRetryBudget belongs to a single Responses request. It only narrows
// an existing pre-output retry decision. The scheduler owns route eligibility.
type DPPSCodexRetryBudget struct {
	used bool
}

const dppsCodexBriefRetry = 2 * time.Second

func (budget *DPPSCodexRetryBudget) Limit(req *http.Request, account *Account, failure *UpstreamFailoverError) {
	if failure == nil || failure.StatusCode != http.StatusTooManyRequests ||
		!failure.RetryableOnSameAccount || failure.SameAccountRetryDeadline.IsZero() ||
		!failure.ShouldRetryNextAccount() || failure.RequestScopedTransient ||
		account == nil || account.Platform != PlatformOpenAI || !isOpenAIOAuthAccount(account) ||
		req == nil || !openai.IsCodexOfficialClientByHeaders(req.UserAgent(), req.Header.Get("Originator")) {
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
