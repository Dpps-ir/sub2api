//go:build unit

package handler

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// Exercise the HTTP handler and OAuth transforms with two synthetic accounts.
// The consumer may already have discarded all turns preceding the checkpoint.
type dppsContinuityUpstream struct {
	service.HTTPUpstream
	firstStatus   int
	quota         bool
	retryAfter    string
	secondFailure string
	once          bool
	accounts      []int64
	attempts      [][]byte
}

func (u *dppsContinuityUpstream) Do(req *http.Request, _ string, accountID int64, _ int) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	u.accounts = append(u.accounts, accountID)
	u.attempts = append(u.attempts, body)
	if accountID == 1 && (!u.once || len(u.attempts) == 1) {
		headers := http.Header{"Content-Type": {"application/json"}}
		if u.retryAfter != "" {
			headers.Set("Retry-After", u.retryAfter)
		}
		if u.quota {
			headers.Set("x-codex-primary-used-percent", "100")
			headers.Set("x-codex-primary-reset-after-seconds", "60")
			headers.Set("x-codex-primary-window-minutes", "300")
		}
		return &http.Response{
			StatusCode: u.firstStatus,
			Header:     headers,
			Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"temporarily unavailable"}}`)),
		}, nil
	}
	if accountID == 2 && u.secondFailure != "" {
		return &http.Response{
			StatusCode: http.StatusBadRequest,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(u.secondFailure)),
		}, nil
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader("data: " + `{"type":"response.completed","response":{"id":"resp_ok","model":"gpt-6.3-astra","status":"completed","output":[],"usage":{"input_tokens":9,"output_tokens":3}}}` + "\n\n")),
	}, nil
}

func TestOpenAIResponses_DPPSCodexExhaustion(t *testing.T) {
	const planGate = `{"detail":"The 'gpt-6.3-astra' model is not supported when using Codex with a ChatGPT account."}`
	for _, tc := range []struct {
		name          string
		maxSwitches   int
		quota         bool
		secondFailure string
		wantStatus    int
	}{
		{"no eligible route", 10, false, planGate, 429},
		{"switch limit", 1, true, planGate, 429},
		{"invalid request", 10, false, `{"error":{"code":"invalid_prompt","message":"Invalid prompt"}}`, 400},
		{"unknown model", 10, false, `{"error":{"code":"model_not_found","message":"Model not found"}}`, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := &dppsContinuityUpstream{firstStatus: 429, retryAfter: "60", quota: tc.quota, secondFailure: tc.secondFailure}
			h := newOpenAIResponsesFailoverTestHandler(t, upstream)
			h.maxAccountSwitches = tc.maxSwitches
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			c, rec := newOpenAIResponsesFailoverTestContext(t, ctx)
			body := []byte(`{"model":"gpt-6.3-astra","stream":true,"input":"hello","store":false}`)
			c.Request.Body = io.NopCloser(bytes.NewReader(body))
			c.Request.ContentLength = int64(len(body))
			c.Request.Header.Set("User-Agent", "codex_cli_rs/0.174.0")
			c.Request.Header.Set("Originator", "codex_cli_rs")
			h.Responses(c)
			require.Equal(t, []int64{1, 2}, upstream.accounts)
			require.Equal(t, tc.wantStatus, rec.Code)
			if tc.wantStatus == 429 {
				require.Equal(t, "rate_limit_error", gjson.Get(rec.Body.String(), "error.type").String())
				require.Equal(t, "60", rec.Header().Get("Retry-After"))
				require.NotContains(t, rec.Body.String(), "ChatGPT account")
			}
		})
	}
}

func TestOpenAIResponses_DPPSCodexReplayAcrossAccounts(t *testing.T) {
	for _, tc := range []struct {
		name        string
		status      int
		quota, once bool
		retryAfter  string
		want        []int64
		minWait     time.Duration
	}{
		{"outage", 503, false, false, "", []int64{1, 2}, 0},
		{"quota", 429, true, false, "60", []int64{1, 2}, 0},
		{"long-backoff", 429, false, false, "60", []int64{1, 2}, 0},
		{"brief-backoff", 429, false, false, "1", []int64{1, 1, 2}, time.Second},
		{"first-retry-recovers", 429, false, true, "", []int64{1, 1}, 500 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := &dppsContinuityUpstream{firstStatus: tc.status, quota: tc.quota, retryAfter: tc.retryAfter, once: tc.once}
			h := newOpenAIResponsesFailoverTestHandler(t, upstream)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			c, rec := newOpenAIResponsesFailoverTestContext(t, ctx)
			body := []byte(`{
              "model":"gpt-6.3-astra","stream":true,"store":false,
              "prompt_cache_key":"test-chat-014","instructions":"Keep the label and tools intact.",
              "reasoning":{"effort":"xhigh","context":"all_turns"},
              "input":[
                {"type":"compaction","encrypted_content":"synthetic-checkpoint"},
                {"type":"message","role":"user","content":"Find the label."},
                {"type":"message","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"Looking."}]},
                {"type":"function_call","namespace":"tools","name":"lookup","arguments":"{}","call_id":"call_01234"},
                {"type":"function_call_output","call_id":"call_01234","output":"VIOLET"},
                {"type":"message","role":"user","content":"What was the label?"}
              ]
            }`)
			c.Request.Body = io.NopCloser(bytes.NewReader(body))
			c.Request.ContentLength = int64(len(body))
			c.Request.Header.Set("User-Agent", "codex_cli_rs/0.174.0")
			c.Request.Header.Set("Originator", "codex_cli_rs")
			start := time.Now()
			h.Responses(c)
			require.Equal(t, tc.want, upstream.accounts)
			require.GreaterOrEqual(t, time.Since(start), tc.minWait)
			require.Less(t, time.Since(start), 3*time.Second)
			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, 1, strings.Count(rec.Body.String(), `"response.completed"`))
			require.NotContains(t, rec.Body.String(), "temporarily unavailable")
			// The OAuth transform normalizes both halves of a function call.
			wantInput := strings.ReplaceAll(gjson.GetBytes(body, "input").Raw, `"call_01234"`, `"fc_01234"`)
			for _, attempt := range upstream.attempts {
				require.JSONEq(t, wantInput, gjson.GetBytes(attempt, "input").Raw)
				for _, key := range []string{"model", "instructions", "reasoning.effort", "reasoning.context", "store", "prompt_cache_key"} {
					require.Equal(t, gjson.GetBytes(body, key).Raw, gjson.GetBytes(attempt, key).Raw, key)
				}
			}
		})
	}
}
