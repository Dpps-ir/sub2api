package service

import (
	"encoding/json"
	"strings"
)

// GPT-5.5 retired from Codex with ChatGPT sign-in on 2026-10-14 at
// 19:00 UTC. API-key upstreams remain supported. Do not infer upstream
// eligibility from the API key a client uses to authenticate to this gateway.
// https://learn.chatgpt.com/docs/models#gpt-55-retirement
func isRetiredOpenAISubscriptionModel(account *Account, upstreamModel string) bool {
	if account == nil || !account.IsOpenAI() || (!account.IsOpenAIOAuthLike() && !account.IsShadow()) {
		return false
	}
	model := canonicalizeOpenAIModelAliasSpelling(upstreamModel)
	return model == "gpt-5.5" || strings.HasPrefix(model, "gpt-5.5-")
}

// Only remove entries blocked by retirement. Unknown models and other platforms
// retain their existing listing policy. An explicitly mapped replacement is
// allowed, but a public alias targeting retired GPT-5.5 is not.
func openAIModelRetiredForAccounts(accounts []Account, modelID string) bool {
	retired := false
	for i := range accounts {
		account := &accounts[i]
		if !account.IsOpenAI() {
			continue
		}
		target := resolveOpenAIAccountUpstreamModelForRequest(account, modelID, false)
		if isRetiredOpenAISubscriptionModel(account, target) {
			retired = true
		} else if account.IsModelSupported(modelID) {
			return false
		}
	}
	return retired
}

func filterRetiredOpenAIModelIDs(accounts []Account, models []string) []string {
	filtered := make([]string, 0, len(models))
	for _, model := range models {
		if !openAIModelRetiredForAccounts(accounts, model) {
			filtered = append(filtered, model)
		}
	}
	return filtered
}

// Entries must already use client-visible names, not raw upstream IDs. Resolve
// each public name exactly as routing does, after projection and before the
// final client ETag is calculated. Preserve unknown fields.
func filterRetiredOpenAIPublicModelsBody(body []byte, accounts []Account, codex bool) ([]byte, bool, error) {
	field, idField := "data", "id"
	if codex {
		field, idField = "models", "slug"
	}
	envelope, entries, err := modelCatalogEntries(body, field)
	if err != nil {
		return nil, false, err
	}
	filtered := make([]json.RawMessage, 0, len(entries))
	for _, raw := range entries {
		var entry map[string]json.RawMessage
		var id string
		if json.Unmarshal(raw, &entry) == nil {
			_ = json.Unmarshal(entry[idField], &id)
		}
		if !openAIModelRetiredForAccounts(accounts, id) {
			filtered = append(filtered, raw)
		}
	}
	if len(filtered) == len(entries) {
		return body, false, nil
	}
	envelope[field], err = json.Marshal(filtered)
	if err != nil {
		return nil, false, err
	}
	encoded, err := json.Marshal(envelope)
	return encoded, true, err
}

func extraInt(extra map[string]any, key string) (int64, bool) {
	if extra == nil {
		return 0, false
	}
	raw, ok := extra[key]
	if !ok || raw == nil {
		return 0, false
	}
	switch v := raw.(type) {
	case int:
		return int64(v), true
	case int64:
		return v, true
	case float64:
		return int64(v), true
	case json.Number:
		n, err := v.Int64()
		return n, err == nil
	default:
		return 0, false
	}
}

// isOpenAICodexFreeTierAccount reports whether an OpenAI OAuth account is known
// to be on the Free tier, either from its plan_type credential, from the
// codex_free_tier_detected flag, or from an existing 30-day (43200m) primary
// window with no active 5h window in extra (silent Plus -> Free downgrade).
func isOpenAICodexFreeTierAccount(account *Account) bool {
	if account == nil || account.Platform != PlatformOpenAI || !account.IsOpenAIOAuth() {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(account.GetCredential("plan_type")), "free") {
		return true
	}
	if account.Extra != nil {
		if flagged, ok := account.Extra["codex_free_tier_detected"].(bool); ok && flagged {
			return true
		}
		if pwin, ok := extraInt(account.Extra, "codex_primary_window_minutes"); ok && pwin >= 43200 {
			w5h, has5h := extraInt(account.Extra, "codex_5h_window_minutes")
			if !has5h || w5h == 0 {
				return true
			}
		}
	}
	return false
}

// isOpenAICodexPlusGatedModel reports whether a Codex model slug requires a
// paid subscription tier and must not be routed to Free-tier OAuth seats.
// gpt-6-luna (and gpt-5.6-luna / image models) remain eligible on Free seats.
func isOpenAICodexPlusGatedModel(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	if m == "" {
		return false
	}
	switch m {
	case "gpt-6.3-astra", "gpt-6-astra", "gpt-6-sol",
		"gpt-5.6-sol", "gpt-5.6-terra",
		"gpt-reserve", "codex-auto-review",
		"gpt-5.5", "gpt-5.4", "gpt-5.4-mini", "gpt-5.2":
		return true
	}
	return strings.HasPrefix(m, "gpt-6.2-") || strings.HasPrefix(m, "gpt-6.1-")
}

// Compact-only administrator mappings are evaluated against their actual
// target, without treating an old client-visible name as a retired target.
func supportsOpenAIRequestModel(account *Account, requestedModel string, requireCompact bool) bool {
	resolved := resolveOpenAIAccountUpstreamModelForRequest(account, requestedModel, requireCompact)
	if isRetiredOpenAISubscriptionModel(account, resolved) {
		return false
	}
	if isOpenAICodexFreeTierAccount(account) &&
		(isOpenAICodexPlusGatedModel(requestedModel) || isOpenAICodexPlusGatedModel(resolved)) {
		return false
	}
	return account.isModelMappingSupported(requestedModel)
}
