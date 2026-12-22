//go:build unit

package service

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDPPSCodexRetryBudgetExhaustion(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	req.Header.Set("Originator", "codex_cli_rs")
	oauth := &Account{Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	key := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	busy := &UpstreamFailoverError{StatusCode: 429, ResponseHeaders: http.Header{
		"Retry-After": {"17"}, "X-Private": {"discard"},
	}, ResponseBody: []byte("private")}
	gated := &UpstreamFailoverError{StatusCode: 400, ResponseBody: []byte(`{"detail":"The model is not supported when using Codex with a ChatGPT account."}`)}

	var budget DPPSCodexRetryBudget
	require.Same(t, gated, budget.ExhaustionCause(req, oauth, gated))
	require.Same(t, busy, budget.ExhaustionCause(req, oauth, busy))
	for range 2 {
		cause := budget.ExhaustionCause(req, oauth, gated)
		require.Equal(t, 429, cause.StatusCode)
		require.Equal(t, http.Header{"Retry-After": {"17"}}, cause.ResponseHeaders)
		require.Empty(t, cause.ResponseBody)
	}
	for _, tc := range []struct {
		name    string
		request *http.Request
		account *Account
		failure *UpstreamFailoverError
	}{
		{"other client", httptest.NewRequest(http.MethodPost, "/v1/responses", nil), oauth, busy},
		{"API key", req, key, busy},
		{"intervening failure", req, oauth, &UpstreamFailoverError{StatusCode: 503}},
		{"request scoped", req, oauth, &UpstreamFailoverError{StatusCode: 429, RequestScopedTransient: true}},
		{"credentials", req, oauth, &UpstreamFailoverError{StatusCode: 429, Stage: GatewayFailureStageAccountAuth}},
		{"explicit stop", req, oauth, &UpstreamFailoverError{StatusCode: 429, NextAccountAction: NextAccountStop}},
		{"explicit input error", req, oauth, &UpstreamFailoverError{StatusCode: 400, ResponseBody: []byte(`{"error":{"code":"invalid_prompt","message":"model is not supported when using Codex"}}`)}},
		{"gated API key", req, key, gated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b DPPSCodexRetryBudget
			b.ExhaustionCause(req, oauth, busy)
			require.Same(t, tc.failure, b.ExhaustionCause(tc.request, tc.account, tc.failure))
			require.Same(t, gated, b.ExhaustionCause(req, oauth, gated))
		})
	}
}

func TestDPPSCodexRetryBudget(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	req.Header.Set("Originator", "codex_cli_rs")
	account := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	newFailure := func(after string) *UpstreamFailoverError {
		return &UpstreamFailoverError{
			StatusCode:               http.StatusTooManyRequests,
			ResponseHeaders:          http.Header{"Retry-After": {after}},
			RetryableOnSameAccount:   true,
			SameAccountRetryMax:      16,
			SameAccountRetryDeadline: time.Now().Add(time.Minute),
		}
	}

	t.Run("one retry across accounts", func(t *testing.T) {
		var budget DPPSCodexRetryBudget
		first := newFailure("2")
		budget.Limit(req, account, first)
		require.True(t, first.RetryableOnSameAccount)
		require.Equal(t, 2*time.Second, first.SameAccountRetryDelay)
		require.Equal(t, 1, first.SameAccountRetryMax)
		second := newFailure("1")
		budget.Limit(req, &Account{ID: 2, Platform: PlatformOpenAI, Type: AccountTypeOAuth}, second)
		require.False(t, second.RetryableOnSameAccount)
	})

	t.Run("date and deadline", func(t *testing.T) {
		var budget DPPSCodexRetryBudget
		long := newFailure(time.Now().UTC().Add(30 * time.Second).Format(http.TimeFormat))
		budget.Limit(req, account, long)
		require.False(t, long.RetryableOnSameAccount)
		short := newFailure("1")
		short.SameAccountRetryDeadline = time.Now().Add(250 * time.Millisecond)
		budget.Limit(req, account, short)
		require.False(t, short.RetryableOnSameAccount)
		require.False(t, budget.used)
	})

	t.Run("other traffic keeps existing policy", func(t *testing.T) {
		var budget DPPSCodexRetryBudget
		failure := newFailure("60")
		original := *failure
		budget.Limit(httptest.NewRequest(http.MethodPost, "/v1/responses", nil), account, failure)
		require.Equal(t, original, *failure)
		budget.Limit(req, &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey}, failure)
		require.Equal(t, original, *failure)
		failure.RequestScopedTransient = true
		budget.Limit(req, account, failure)
		require.True(t, failure.RetryableOnSameAccount)
		require.False(t, budget.used)
	})
}
