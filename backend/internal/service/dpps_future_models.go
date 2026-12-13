package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
)

func dppsFutureOpenAIFallbackPricing(model string) *LiteLLMModelPricing {
	switch openai.DppsFutureGPT6PlusKnownFamily(model) {
	case "luna":
		return openAIGPT6LunaFallbackPricing
	case "terra":
		return openAIGPT61TerraFallbackPricing
	case "sol":
		return openAIGPT61SolFallbackPricing
	case "astra":
		return openAIGPT62AstraFallbackPricing
	default:
		return nil
	}
}

func dppsFutureBillingFallbackPricing(fallbackPrices map[string]*ModelPricing, model string) *ModelPricing {
	base := openai.DppsFutureGPT6PlusBaseID(model)
	if len(fallbackPrices) == 0 || base == "" {
		return nil
	}
	if p, ok := fallbackPrices[base]; ok && p != nil {
		return p
	}
	switch openai.DppsFutureGPT6PlusKnownFamily(base) {
	case "luna":
		return fallbackPrices["gpt-6-luna"]
	case "terra":
		return fallbackPrices["gpt-6.1-terra"]
	case "sol":
		return fallbackPrices["gpt-6.1-sol"]
	case "astra":
		return fallbackPrices["gpt-6.2-astra"]
	default:
		return nil
	}
}

func dppsLookupFutureGPT6PlusPricing(pricingData map[string]*LiteLLMModelPricing, model string) *LiteLLMModelPricing {
	base := openai.DppsFutureGPT6PlusBaseID(model)
	if base == "" {
		return nil
	}
	if p, ok := pricingData[base]; ok && p != nil {
		return p
	}
	return dppsFutureOpenAIFallbackPricing(base)
}

// dppsMultiplyPriceExact multiplies a decimal per-token price by ratio in big.Rat
// before converting back to float64 at the upstream ModelPricing boundary.
func dppsMultiplyPriceExact(rate float64, ratio float64) float64 {
	if rate <= 0 || ratio <= 0 {
		return 0
	}
	rateRat, ok := new(big.Rat).SetString(strconv.FormatFloat(rate, 'g', -1, 64))
	if !ok {
		rateRat = new(big.Rat).SetFloat64(rate)
	}
	ratioRat, ok := new(big.Rat).SetString(strconv.FormatFloat(ratio, 'g', -1, 64))
	if !ok {
		ratioRat = new(big.Rat).SetFloat64(ratio)
	}
	if rateRat == nil || ratioRat == nil {
		return 0
	}
	out, _ := new(big.Rat).Mul(rateRat, ratioRat).Float64()
	return out
}

func dppsApplyFutureCacheCreationPriorityPolicy(normalized string, orig, cloned *ModelPricing, fastRatio float64) {
	if orig == nil || cloned == nil || fastRatio <= 0 || openai.DppsFutureGPT6PlusKnownFamily(normalized) == "" || !cloned.CacheCreationPriceExplicit {
		return
	}
	if cloned.CacheCreationPricePerToken <= 0 {
		cloned.CacheCreationPricePerTokenPriority = 0
		return
	}
	if orig.CacheCreationPricePerTokenPriority > 0 {
		cloned.CacheCreationPricePerTokenPriority = orig.CacheCreationPricePerTokenPriority
		return
	}
	cloned.CacheCreationPricePerTokenPriority = dppsMultiplyPriceExact(cloned.CacheCreationPricePerToken, fastRatio)
}

func dppsApplyFutureGPT6PlusCompatNormalization(req *apicompat.AnthropicRequest) bool {
	if req == nil {
		return false
	}
	baseModel, effort, ok := openai.DppsFutureGPT6PlusSplitCompat(req.Model)
	if !ok {
		return false
	}
	req.Model = baseModel
	if effort != "" {
		if req.OutputConfig == nil {
			req.OutputConfig = &apicompat.AnthropicOutputConfig{}
		}
		if strings.TrimSpace(req.OutputConfig.Effort) == "" {
			req.OutputConfig.Effort = effort
		}
	}
	return true
}

var errDPPSAmbiguousRequestField = errors.New("ambiguous duplicate model or reasoning effort field")

func dppsDecodeStrictObjectFieldEntries(raw []byte, watched []string) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil, errors.New("expected JSON object")
	}
	out := make(map[string]json.RawMessage, len(watched))
	seen := make(map[string]bool, len(watched))
	for dec.More() {
		kTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		kStr, ok := kTok.(string)
		if !ok {
			return nil, errors.New("expected JSON object key")
		}
		matchedKey := ""
		for _, w := range watched {
			if strings.EqualFold(kStr, w) {
				matchedKey = w
				break
			}
		}
		if matchedKey != "" {
			if seen[matchedKey] {
				return nil, errDPPSAmbiguousRequestField
			}
			seen[matchedKey] = true
			var val json.RawMessage
			if err := dec.Decode(&val); err != nil {
				return nil, err
			}
			out[matchedKey] = val
		} else {
			var discard json.RawMessage
			if err := dec.Decode(&discard); err != nil {
				return nil, err
			}
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if d, ok := endTok.(json.Delim); !ok || d != '}' {
		return nil, errors.New("expected closing brace")
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("unexpected trailing JSON content")
	}
	return out, nil
}

func dppsDecodeOptionalJSONString(raw []byte) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return "", false
	}
	return s, true
}

func dppsExtractNestedEffort(raw []byte) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", nil
	}
	fields, err := dppsDecodeStrictObjectFieldEntries(trimmed, []string{"effort"})
	if err != nil {
		return "", err
	}
	if effRaw, ok := fields["effort"]; ok {
		if s, ok := dppsDecodeOptionalJSONString(effRaw); ok {
			return s, nil
		}
	}
	return "", nil
}

func dppsValidateFutureGPT6PlusRawRequest(body []byte, model string) error {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return openai.DppsValidateFutureGPT6PlusRawEffort("", model)
	}
	fields, err := dppsDecodeStrictObjectFieldEntries(trimmed, []string{
		"model",
		"reasoning",
		"reasoning_effort",
		"output_config",
	})
	if err != nil {
		if errors.Is(err, errDPPSAmbiguousRequestField) {
			return errDPPSAmbiguousRequestField
		}
		return errors.New("invalid JSON request body")
	}
	var requestedModel, reasoningEffortTop, reasoningEffortObj, outputConfigEffort string
	if rawModel, ok := fields["model"]; ok {
		if s, ok := dppsDecodeOptionalJSONString(rawModel); ok {
			requestedModel = s
		}
	}
	if rawTop, ok := fields["reasoning_effort"]; ok {
		if s, ok := dppsDecodeOptionalJSONString(rawTop); ok {
			reasoningEffortTop = s
		}
	}
	if rawReasoning, ok := fields["reasoning"]; ok {
		eff, err := dppsExtractNestedEffort(rawReasoning)
		if err != nil {
			if errors.Is(err, errDPPSAmbiguousRequestField) {
				return errDPPSAmbiguousRequestField
			}
			return errors.New("invalid JSON request body")
		}
		reasoningEffortObj = eff
	}
	if rawOutputCfg, ok := fields["output_config"]; ok {
		eff, err := dppsExtractNestedEffort(rawOutputCfg)
		if err != nil {
			if errors.Is(err, errDPPSAmbiguousRequestField) {
				return errDPPSAmbiguousRequestField
			}
			return errors.New("invalid JSON request body")
		}
		outputConfigEffort = eff
	}
	return openai.DppsValidateFutureGPT6PlusRawEffort(
		requestedModel,
		model,
		reasoningEffortObj,
		reasoningEffortTop,
		outputConfigEffort,
	)
}

func (s *OpenAIGatewayService) dppsRefreshOpenAIModelsLive(ctx context.Context, cacheKey string, fetch func(ctx context.Context, ifNoneMatch string) (*OpenAIModelsResponse, error)) (*OpenAIModelsResponse, bool, error) {
	cached, _ := s.openAIModelsCache.get(cacheKey, time.Now())
	ifNoneMatch := ""
	if cached != nil && !cached.NotModified {
		ifNoneMatch = cached.upstreamETag
	}
	fetchCtx, cancel := context.WithTimeout(ctx, codexModelsManifestRequestTimeout)
	defer cancel()
	manifest, err := fetch(fetchCtx, ifNoneMatch)
	if err != nil {
		return nil, false, err
	}
	if manifest == nil {
		return nil, false, infraerrors.New(http.StatusBadGateway, "OPENAI_CODEX_MODELS_REQUEST_FAILED", "empty upstream OpenAI models response")
	}
	if manifest.NotModified {
		if ifNoneMatch == "" || cached == nil || cached.NotModified {
			return nil, false, invalidOpenAIModelsList(fmt.Errorf("upstream returned 304 without a validated cached catalog"))
		}
		s.openAIModelsCache.set(cacheKey, cached, time.Now())
		return cached, true, nil
	}
	s.openAIModelsCache.set(cacheKey, manifest, time.Now())
	return manifest, true, nil
}

// DppsFetchCodexModelsManifestWithSource behaves like FetchCodexModelsManifest
// and reports whether the returned manifest came synchronously from a live
// upstream fetch (true) or from the per-instance TTL/stale cache (false).
func (s *OpenAIGatewayService) DppsFetchCodexModelsManifestWithSource(ctx context.Context, account *Account, clientVersion, ifNoneMatch string) (*OpenAIModelsResponse, bool, error) {
	return s.DppsFetchCodexModelsManifestWithMode(ctx, account, clientVersion, ifNoneMatch, false)
}

// DppsFetchCodexModelsManifestWithMode mirrors DppsFetchCodexModelsManifestWithSource
// and, when forceLive is true, bypasses cached TTL/stale entries to revalidate
// synchronously with the upstream manifest endpoint.
func (s *OpenAIGatewayService) DppsFetchCodexModelsManifestWithMode(ctx context.Context, account *Account, clientVersion, ifNoneMatch string, forceLive bool) (*OpenAIModelsResponse, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if account == nil {
		return nil, false, infraerrors.New(http.StatusInternalServerError, "OPENAI_CODEX_MODELS_ACCOUNT_REQUIRED", "account is required")
	}
	credAccount, err := resolveCredentialAccount(ctx, s.accountRepo, account)
	if err != nil {
		return nil, false, infraerrors.Newf(http.StatusInternalServerError, "OPENAI_CODEX_MODELS_CREDENTIALS_FAILED", "resolve credential account: %v", err)
	}

	clientVersion = strings.TrimSpace(clientVersion)
	if clientVersion == "" {
		clientVersion = CodexCanonicalClientVersion()
	}

	requestEndpoint := dppsResolveChatGPTURL(chatgptCodexModelsURL)
	authToken := ""
	useAPIKeyUpstream := false
	appendModelsPath := false
	switch {
	case credAccount.IsOpenAIOAuth():
		authToken = strings.TrimSpace(credAccount.GetOpenAIAccessToken())
		if authToken == "" && !credAccount.IsOpenAIAgentIdentity() {
			return nil, false, infraerrors.New(http.StatusBadGateway, "OPENAI_CODEX_MODELS_TOKEN_MISSING", "account has no Codex backend access token")
		}
	case credAccount.IsOpenAIApiKey():
		baseURL := strings.TrimSpace(credAccount.GetOpenAIBaseURL())
		authToken = strings.TrimSpace(credAccount.GetOpenAIApiKey())
		if authToken == "" {
			return nil, false, infraerrors.New(http.StatusBadGateway, "OPENAI_CODEX_MODELS_API_KEY_MISSING", "account has no API key for the Codex models upstream")
		}
		normalizedBaseURL, validateErr := s.validateUpstreamBaseURL(baseURL)
		if validateErr != nil {
			return nil, false, infraerrors.Newf(http.StatusBadGateway, "OPENAI_CODEX_MODELS_API_KEY_UPSTREAM_INVALID", "invalid Codex models upstream base URL: %v", validateErr)
		}
		requestEndpoint = normalizedBaseURL
		useAPIKeyUpstream = true
		appendModelsPath = true
	default:
		return nil, false, infraerrors.Newf(http.StatusBadGateway, "OPENAI_CODEX_MODELS_ACCOUNT_TYPE_UNSUPPORTED", "account type %q cannot fetch the Codex models manifest", credAccount.Type)
	}

	requestURL, err := buildCodexModelsManifestURL(requestEndpoint, appendModelsPath, clientVersion)
	if err != nil {
		if useAPIKeyUpstream {
			return nil, false, infraerrors.Newf(http.StatusBadGateway, "OPENAI_CODEX_MODELS_API_KEY_UPSTREAM_INVALID", "invalid Codex models upstream base URL: %v", err)
		}
		return nil, false, infraerrors.Newf(http.StatusInternalServerError, "OPENAI_CODEX_MODELS_REQUEST_FAILED", "parse codex models request URL: %v", err)
	}

	headers := make(http.Header)
	if useAPIKeyUpstream {
		headers.Set("Authorization", "Bearer "+authToken)
		credAccount.ApplyHeaderOverrides(headers)
	} else {
		authHeaders, authErr := s.buildOpenAIAuthenticationHeaders(ctx, credAccount, authToken)
		if authErr != nil {
			return nil, false, infraerrors.Newf(http.StatusBadGateway, "OPENAI_CODEX_MODELS_AUTH_FAILED", "build Codex models authentication: %v", authErr)
		}
		for key, values := range authHeaders {
			for _, value := range values {
				headers.Add(key, value)
			}
		}
		setOpenAIChatGPTAccountHeaders(headers, credAccount)
	}
	headers.Set("Accept", "application/json")
	overrideUA := ""
	if !useAPIKeyUpstream {
		overrideUA = credAccount.GetOpenAIUserAgent()
	}
	identity := resolveCodexOutboundIdentity(overrideUA)
	headers.Set("Originator", identity.originator)
	headers.Set("User-Agent", identity.userAgent)
	headerVersion := NormalizeCodexClientVersion(clientVersion)
	if headerVersion == "" || CompareVersions(headerVersion, codexUpstreamMinVersion) < 0 {
		headerVersion = identity.version
	}
	headers.Set("Version", headerVersion)

	proxyURL := ""
	if account.ProxyID != nil && account.Proxy != nil {
		proxyURL = account.Proxy.URL()
	}

	request := openAIModelsRequest{
		url:                 requestURL.String(),
		headers:             headers,
		proxyURL:            proxyURL,
		accountID:           account.ID,
		credentialAccountID: credAccount.ID,
		credentialAccount:   credAccount,
		accountConcurrency:  account.Concurrency,
		useAPIKeyUpstream:   useAPIKeyUpstream,
	}

	var fetch func(ctx context.Context, ifNoneMatch string) (*OpenAIModelsResponse, error)
	if useAPIKeyUpstream {
		fetch = s.fetchCodexModelsManifestUpstreamForRequest(request)
	} else {
		fetch = func(fetchCtx context.Context, innerIfNoneMatch string) (*OpenAIModelsResponse, error) {
			manifest, fetchErr := s.fetchCodexModelsManifestUpstream(fetchCtx, request, innerIfNoneMatch)
			if !credAccount.IsOpenAIAgentIdentity() || !isAgentIdentityTaskInvalidCodexModelsError(fetchErr) {
				s.handleCodexModelsManifestAccountAuthError(fetchCtx, account, credAccount, fetchErr)
				return manifest, fetchErr
			}
			expectedTaskID := strings.TrimSpace(credAccount.GetCredential("task_id"))
			if recoverErr := s.recoverAgentIdentityTask(fetchCtx, credAccount, expectedTaskID); recoverErr != nil {
				return nil, infraerrors.Newf(http.StatusBadGateway, "OPENAI_CODEX_MODELS_AUTH_FAILED", "agent identity task recovery failed: %v", recoverErr)
			}
			authHeaders, authErr := s.buildOpenAIAuthenticationHeaders(fetchCtx, credAccount, "")
			if authErr != nil {
				return nil, infraerrors.Newf(http.StatusBadGateway, "OPENAI_CODEX_MODELS_AUTH_FAILED", "build Codex models authentication after task recovery: %v", authErr)
			}
			request.headers.Del("Authorization")
			request.headers.Del("ChatGPT-Account-ID")
			for key, values := range authHeaders {
				for _, value := range values {
					request.headers.Add(key, value)
				}
			}
			setOpenAIChatGPTAccountHeaders(request.headers, credAccount)
			return s.fetchCodexModelsManifestUpstream(fetchCtx, request, innerIfNoneMatch)
		}
	}

	cacheKey := buildOpenAIModelsCacheKey(request)
	if forceLive {
		liveManifest, live, ferr := s.dppsRefreshOpenAIModelsLive(ctx, cacheKey, fetch)
		if ferr != nil {
			return nil, false, ferr
		}
		return openAIModelsResponseForClient(liveManifest, ifNoneMatch), live, nil
	}
	manifest, state := s.openAIModelsCache.get(cacheKey, time.Now())
	if state == openAIModelsCacheFresh {
		return openAIModelsResponseForClient(manifest, ifNoneMatch), false, nil
	}
	resultCh := s.refreshCachedOpenAIModels(cacheKey, request, fetch)
	if state == openAIModelsCacheStale {
		return openAIModelsResponseForClient(manifest, ifNoneMatch), false, nil
	}
	select {
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case result := <-resultCh:
		if result.Err != nil {
			return nil, false, result.Err
		}
		liveManifest, ok := result.Val.(*OpenAIModelsResponse)
		if !ok || liveManifest == nil {
			return nil, false, infraerrors.New(http.StatusInternalServerError, "OPENAI_CODEX_MODELS_REQUEST_FAILED", "invalid shared Codex models manifest result")
		}
		return openAIModelsResponseForClient(liveManifest, ifNoneMatch), true, nil
	}
}

type dppsCachedListMeta struct {
	etag     string
	complete bool
}

var dppsOpenAIListCompleteness = struct {
	sync.Mutex
	byCacheKey map[string]dppsCachedListMeta
}{
	byCacheKey: make(map[string]dppsCachedListMeta),
}

func dppsRecordOpenAIListCompleteness(cacheKey, etag string, complete bool) {
	if cacheKey == "" || etag == "" {
		return
	}
	dppsOpenAIListCompleteness.Lock()
	if len(dppsOpenAIListCompleteness.byCacheKey) >= 4096 {
		for k, v := range dppsOpenAIListCompleteness.byCacheKey {
			if v.complete {
				delete(dppsOpenAIListCompleteness.byCacheKey, k)
			}
		}
		if len(dppsOpenAIListCompleteness.byCacheKey) >= 4096 {
			for k := range dppsOpenAIListCompleteness.byCacheKey {
				delete(dppsOpenAIListCompleteness.byCacheKey, k)
				break
			}
		}
	}
	dppsOpenAIListCompleteness.byCacheKey[cacheKey] = dppsCachedListMeta{etag: etag, complete: complete}
	dppsOpenAIListCompleteness.Unlock()
}

func dppsIsOpenAIListComplete(cacheKey, etag string) bool {
	if cacheKey == "" || etag == "" {
		return false
	}
	dppsOpenAIListCompleteness.Lock()
	m, ok := dppsOpenAIListCompleteness.byCacheKey[cacheKey]
	dppsOpenAIListCompleteness.Unlock()
	return ok && m.etag == etag && m.complete
}

func DppsAccountCredentialSecrets(account *Account) []string {
	if account == nil || len(account.Credentials) == 0 {
		return nil
	}
	var out []string
	seen := make(map[string]struct{})
	for k, v := range account.Credentials {
		lk := strings.ToLower(strings.TrimSpace(k))
		if !strings.Contains(lk, "token") &&
			!strings.Contains(lk, "key") &&
			!strings.Contains(lk, "secret") &&
			!strings.Contains(lk, "pass") &&
			!strings.Contains(lk, "auth") &&
			!strings.Contains(lk, "cookie") {
			continue
		}
		if strings.HasSuffix(lk, "_mode") || strings.HasSuffix(lk, "_type") || strings.HasSuffix(lk, "_url") || strings.HasSuffix(lk, "_id") {
			continue
		}
		s, ok := v.(string)
		if !ok {
			continue
		}
		s = strings.TrimSpace(s)
		if len(s) < 4 {
			continue
		}
		if _, dup := seen[s]; !dup {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	return out
}

func DppsIDContainsAnySecret(id string, secrets []string) bool {
	if len(secrets) == 0 {
		return false
	}
	low := strings.ToLower(id)
	compact := strings.ToLower(strings.Join(strings.Fields(id), ""))
	for _, sec := range secrets {
		if len(sec) < 4 {
			continue
		}
		if strings.Contains(id, sec) || strings.Contains(low, strings.ToLower(sec)) {
			return true
		}
		if cs := strings.ToLower(strings.Join(strings.Fields(sec), "")); len(cs) >= 4 && strings.Contains(compact, cs) {
			return true
		}
	}
	return false
}

func dppsFilterSecretModelIDs(body []byte, secrets []string) ([]byte, bool) {
	if len(secrets) == 0 {
		return body, false
	}
	envelope, entries, err := modelCatalogEntries(body, "data")
	if err != nil {
		return body, false
	}
	kept := make([]json.RawMessage, 0, len(entries))
	stripped := false
	for _, raw := range entries {
		var entry map[string]json.RawMessage
		if json.Unmarshal(raw, &entry) != nil {
			kept = append(kept, raw)
			continue
		}
		var id string
		if json.Unmarshal(entry["id"], &id) == nil && DppsIDContainsAnySecret(strings.TrimSpace(id), secrets) {
			stripped = true
			continue
		}
		kept = append(kept, raw)
	}
	if !stripped {
		return body, false
	}
	rawData, err := json.Marshal(kept)
	if err != nil {
		return body, true
	}
	envelope["data"] = rawData
	rebuilt, err := json.Marshal(envelope)
	if err != nil {
		return body, true
	}
	return rebuilt, true
}

func dppsStrictModelEntryID(raw []byte) (string, bool, bool) {
	return dppsStrictModelEntryField(raw, "id")
}

func dppsStrictModelEntryField(raw []byte, idField string) (string, bool, bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return "", false, false
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return "", false, false
	}
	seenExact := make(map[string]bool)
	idKeyCount := 0
	hasExactID := false
	var rawID string
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return "", false, false
		}
		k, ok := kt.(string)
		if !ok || seenExact[k] {
			return "", false, false
		}
		seenExact[k] = true
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return "", false, false
		}
		if strings.EqualFold(k, idField) {
			idKeyCount++
			if k == idField {
				if !bytes.Equal(bytes.TrimSpace(val), []byte("null")) && json.Unmarshal(val, &rawID) == nil {
					hasExactID = true
				}
			}
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return "", false, false
	}
	if ed, ok := endTok.(json.Delim); !ok || ed != '}' {
		return "", false, false
	}
	if _, err := dec.Token(); err != io.EOF {
		return "", false, false
	}
	if !hasExactID {
		return "", idKeyCount > 1, false
	}
	id := strings.TrimSpace(rawID)
	if id == "" {
		return "", idKeyCount > 1, false
	}
	return id, idKeyCount > 1, true
}

func dppsIsStrictCompleteOpenAIListBody(body []byte, fromManifest bool) bool {
	field, idField := "data", "id"
	if fromManifest {
		field, idField = "models", "slug"
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return false
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return false
	}
	seenExact := make(map[string]bool)
	fieldCount := 0
	hasExactField := false
	var rawList json.RawMessage
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return false
		}
		k, ok := kt.(string)
		if !ok || seenExact[k] {
			return false
		}
		seenExact[k] = true
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return false
		}
		if strings.EqualFold(k, field) {
			fieldCount++
			if k == field {
				hasExactField = true
				rawList = val
			}
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return false
	}
	if ed, ok := endTok.(json.Delim); !ok || ed != '}' {
		return false
	}
	if _, err := dec.Token(); err != io.EOF {
		return false
	}
	trimmed := bytes.TrimSpace(rawList)
	if !hasExactField || fieldCount != 1 || len(trimmed) == 0 || trimmed[0] != '[' {
		return false
	}
	var items []json.RawMessage
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return false
	}
	for _, item := range items {
		id, ambiguous, ok := dppsStrictModelEntryField(item, idField)
		if !ok || ambiguous || strings.Contains(id, "*") {
			return false
		}
	}
	return true
}

func (s *OpenAIGatewayService) dppsFetchOpenAIModelsListWithSource(ctx context.Context, account *Account, forceLive bool) (*OpenAIModelsResponse, bool, error) {
	if s == nil || account == nil {
		return nil, false, infraerrors.New(http.StatusInternalServerError, "OPENAI_MODELS_ACCOUNT_REQUIRED", "OpenAI account is required")
	}
	credentialAccount, err := resolveCredentialAccount(ctx, s.accountRepo, account)
	if err != nil {
		return nil, false, fmt.Errorf("resolve model list credentials: %w", err)
	}
	credSecrets := DppsAccountCredentialSecrets(account)
	credSecrets = append(credSecrets, DppsAccountCredentialSecrets(credentialAccount)...)
	if credentialAccount.IsOpenAIOAuth() {
		clientVersion := CodexCanonicalClientVersion()
		if s.settingService != nil {
			clientVersion = s.settingService.GetOpenAICodexClientVersion(ctx)
		}
		response, live, err := s.DppsFetchCodexModelsManifestWithMode(ctx, account, clientVersion, "", forceLive)
		if err != nil {
			return nil, false, err
		}
		rawComplete := dppsIsStrictCompleteOpenAIListBody(response.Body, true)
		body, err := standardOpenAIModelsBody(response.Body, true)
		if err != nil {
			return nil, false, invalidOpenAIModelsList(err)
		}
		filtered, stripped := dppsFilterSecretModelIDs(body, credSecrets)
		if stripped {
			rawComplete = false
			body = filtered
		}
		return &OpenAIModelsResponse{Body: body, ETag: codexModelsManifestBodyETag(body)}, live && rawComplete, nil
	}
	req, err := buildOpenAIAPIKeyModelsRequest(ctx, credentialAccount, s.validateUpstreamBaseURL)
	if err != nil {
		return nil, false, infraerrors.Newf(http.StatusBadGateway, "OPENAI_MODELS_REQUEST_INVALID", "cannot build upstream model list request: %v", err)
	}
	request := openAIModelsRequest{
		url:                 req.URL.String(),
		headers:             req.Header,
		proxyURL:            upstreamModelsProxyURL(account),
		accountID:           account.ID,
		credentialAccountID: credentialAccount.ID,
		credentialAccount:   credentialAccount,
		accountConcurrency:  account.Concurrency,
		useAPIKeyUpstream:   true,
		standardModelsList:  true,
	}
	cacheKey := buildOpenAIModelsCacheKey(request)
	fetch := func(fetchCtx context.Context, etag string) (*OpenAIModelsResponse, error) {
		response, err := s.fetchOpenAIModelsUpstream(fetchCtx, request, etag)
		if err != nil || response.NotModified {
			return response, err
		}
		rawComplete := dppsIsStrictCompleteOpenAIListBody(response.Body, false)
		body, err := standardOpenAIModelsBody(response.Body, false)
		if err != nil {
			return nil, invalidOpenAIModelsList(err)
		}
		filtered, stripped := dppsFilterSecretModelIDs(body, credSecrets)
		if stripped {
			rawComplete = false
			body = filtered
		}
		response.Body = body
		response.ETag = codexModelsManifestBodyETag(body)
		dppsRecordOpenAIListCompleteness(cacheKey, response.ETag, rawComplete)
		return response, nil
	}
	if forceLive {
		liveResp, live, ferr := s.dppsRefreshOpenAIModelsLive(ctx, cacheKey, fetch)
		if ferr != nil {
			return nil, false, ferr
		}
		return openAIModelsResponseForClient(liveResp, ""), live && dppsIsOpenAIListComplete(cacheKey, liveResp.ETag), nil
	}
	cached, state := s.openAIModelsCache.get(cacheKey, time.Now())
	if state == openAIModelsCacheFresh && cached != nil {
		if cached.NotModified {
			return nil, false, invalidOpenAIModelsList(fmt.Errorf("upstream returned 304 without a cached catalog"))
		}
		return openAIModelsResponseForClient(cached, ""), false, nil
	}
	resultCh := s.refreshCachedOpenAIModels(cacheKey, request, fetch)
	if state == openAIModelsCacheStale && cached != nil {
		if cached.NotModified {
			return nil, false, invalidOpenAIModelsList(fmt.Errorf("upstream returned 304 without a cached catalog"))
		}
		return openAIModelsResponseForClient(cached, ""), false, nil
	}
	select {
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case result := <-resultCh:
		if result.Err != nil {
			return nil, false, result.Err
		}
		response, ok := result.Val.(*OpenAIModelsResponse)
		if !ok || response == nil {
			return nil, false, infraerrors.New(http.StatusInternalServerError, "OPENAI_CODEX_MODELS_REQUEST_FAILED", "invalid shared OpenAI models result")
		}
		if response.NotModified {
			return nil, false, invalidOpenAIModelsList(fmt.Errorf("upstream returned 304 without a cached catalog"))
		}
		return openAIModelsResponseForClient(response, ""), dppsIsOpenAIListComplete(cacheKey, response.ETag), nil
	}
}

// DppsFetchPinnedOpenAIModelsListWithSource mirrors FetchPinnedOpenAIModelsList
// and reports true iff every contributing account catalog came from a synchronous
// live upstream fetch rather than the in-process fresh/stale cache or partial failure.
func (s *OpenAIGatewayService) DppsFetchPinnedOpenAIModelsListWithSource(ctx context.Context, group *Group, maxAccountSwitches int, ifNoneMatch string) (*OpenAIModelsResponse, *Account, bool, error) {
	return s.dppsFetchPinnedOpenAIModelsListWithMode(ctx, group, maxAccountSwitches, ifNoneMatch, false)
}

// DppsFetchPinnedOpenAIModelsListLive synchronously revalidates pinned accounts
// and reports authoritative true only when all usable pinned accounts succeed live.
func (s *OpenAIGatewayService) DppsFetchPinnedOpenAIModelsListLive(ctx context.Context, group *Group, maxAccountSwitches int) (*OpenAIModelsResponse, *Account, bool, error) {
	return s.dppsFetchPinnedOpenAIModelsListWithMode(ctx, group, maxAccountSwitches, "", true)
}

func (s *OpenAIGatewayService) dppsFetchPinnedOpenAIModelsListWithMode(ctx context.Context, group *Group, maxAccountSwitches int, ifNoneMatch string, forceLive bool) (*OpenAIModelsResponse, *Account, bool, error) {
	if s == nil {
		return nil, nil, false, ErrNoPinnedCodexModelsAccounts
	}
	var nonAuthoritative atomic.Bool
	fetch := func(fetchCtx context.Context, account *Account) (*OpenAIModelsResponse, error) {
		response, live, err := s.dppsFetchOpenAIModelsListWithSource(fetchCtx, account, forceLive)
		if err != nil {
			nonAuthoritative.Store(true)
			return nil, err
		}
		projected, perr := projectAccountModelsBody(response.Body, account, group, false)
		if perr != nil {
			nonAuthoritative.Store(true)
			return nil, perr
		}
		credSecrets := DppsAccountCredentialSecrets(account)
		if credAcc, cerr := resolveCredentialAccount(fetchCtx, s.accountRepo, account); cerr == nil {
			credSecrets = append(credSecrets, DppsAccountCredentialSecrets(credAcc)...)
		}
		if filtered, stripped := dppsFilterSecretModelIDs(projected, credSecrets); stripped {
			nonAuthoritative.Store(true)
			projected = filtered
		}
		if !dppsIsStrictCompleteOpenAIListBody(projected, false) {
			nonAuthoritative.Store(true)
		}
		response.Body = projected
		if !live {
			nonAuthoritative.Store(true)
		}
		return response, nil
	}
	results, err := s.fetchPinnedOpenAIModels(ctx, group, fetch)
	if err != nil && ctx.Err() == nil && group != nil && group.CodexModelsManifestConfig.FallbackToScheduler {
		nonAuthoritative.Store(true)
		results, err = s.fetchScheduledOpenAIModels(ctx, group, maxAccountSwitches, fetch)
	}
	if err != nil {
		return nil, nil, false, err
	}
	if len(results) == 0 {
		return nil, nil, false, ErrNoPinnedCodexModelsAccounts
	}
	models := make([]json.RawMessage, 0)
	modelIDs := make([]string, 0)
	byID := make(map[string]json.RawMessage)
	for _, result := range results {
		_, entries, err := modelCatalogEntries(result.response.Body, "data")
		if err != nil {
			return nil, nil, false, err
		}
		for _, raw := range entries {
			id, ambiguous, ok := dppsStrictModelEntryID(raw)
			if !ok {
				nonAuthoritative.Store(true)
				continue
			}
			if ambiguous {
				nonAuthoritative.Store(true)
			}
			if _, exists := byID[id]; !exists {
				byID[id] = raw
				modelIDs = append(modelIDs, id)
				models = append(models, raw)
			}
		}
	}
	if group != nil && group.ModelAllowlistEnabled() {
		models = selectModelCatalogEntries(byID, group.ModelAllowlist.FilterForListing(modelIDs))
	}
	body, err := json.Marshal(struct {
		Object string            `json:"object"`
		Data   []json.RawMessage `json:"data"`
	}{Object: "list", Data: models})
	if err != nil {
		return nil, nil, false, err
	}
	response := &OpenAIModelsResponse{Body: body, ETag: codexModelsManifestBodyETag(body)}
	return openAIModelsResponseForClient(response, ifNoneMatch), results[0].account, !nonAuthoritative.Load(), nil
}

// DppsListSchedulableOpenAIOAuthAccounts returns hydrated schedulable OpenAI OAuth
// accounts for the group sorted by account ID, bypassing non-OAuth selection
// loops so mixed groups cannot starve OAuth manifest discovery.
func (s *OpenAIGatewayService) DppsListSchedulableOpenAIOAuthAccounts(ctx context.Context, groupID int64, limit int) ([]*Account, bool, bool, error) {
	if s == nil {
		return nil, false, false, ErrNoAvailableAccounts
	}
	gid := groupID
	accounts, err := s.listSchedulableAccounts(s.withOpenAIQuotaAutoPauseContext(ctx), &gid, PlatformOpenAI)
	if err != nil {
		return nil, false, false, fmt.Errorf("query accounts failed: %w", err)
	}
	hasAnySchedulable := false
	seen := make(map[int64]struct{}, len(accounts))
	candidates := make([]*Account, 0, len(accounts))
	for i := range accounts {
		acc := &accounts[i]
		if !acc.IsSchedulable() || acc.Platform != PlatformOpenAI {
			continue
		}
		hasAnySchedulable = true
		if !acc.IsOpenAIOAuth() {
			continue
		}
		if _, dup := seen[acc.ID]; dup {
			continue
		}
		seen[acc.ID] = struct{}{}
		candidates = append(candidates, acc)
	}
	if !hasAnySchedulable {
		return nil, false, false, ErrNoAvailableAccounts
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].ID < candidates[j].ID })
	truncated := false
	if limit > 0 && len(candidates) > limit {
		truncated = true
		candidates = candidates[:limit]
	}
	out := make([]*Account, 0, len(candidates))
	for _, acc := range candidates {
		hydrated, herr := s.hydrateSelectedAccount(ctx, acc)
		if herr != nil {
			return nil, hasAnySchedulable, truncated, herr
		}
		if hydrated == nil || !hydrated.IsSchedulable() || !hydrated.IsOpenAIOAuth() {
			continue
		}
		out = append(out, hydrated)
	}
	return out, hasAnySchedulable, truncated, nil
}
