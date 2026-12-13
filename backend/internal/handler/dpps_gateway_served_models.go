package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/geminicli"
	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/Wei-Shaw/sub2api/internal/pkg/typesafe"
	"github.com/Wei-Shaw/sub2api/internal/pkg/xai"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

func dppsDecodeStrictJSONFields(body []byte, watched []string) (map[string]json.RawMessage, bool, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return nil, false, err
	}
	d, ok := tok.(json.Delim)
	if !ok || d != '{' {
		return nil, false, errors.New("expected JSON object")
	}
	seenExact := make(map[string]bool)
	seenFold := make(map[string]bool, len(watched))
	out := make(map[string]json.RawMessage, len(watched))
	dup := false
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return nil, false, err
		}
		k, ok := kt.(string)
		if !ok {
			return nil, false, errors.New("expected string key")
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, false, err
		}
		if seenExact[k] {
			dup = true
		} else {
			seenExact[k] = true
		}
		for _, wk := range watched {
			if strings.EqualFold(k, wk) {
				if seenFold[wk] {
					dup = true
				} else {
					seenFold[wk] = true
					out[wk] = raw
				}
				break
			}
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, false, err
	}
	if ed, ok := endTok.(json.Delim); !ok || ed != '}' {
		return nil, false, errors.New("expected closing brace")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, false, errors.New("unexpected trailing token")
	}
	return out, dup, nil
}

func dppsLooksLikeCredentialSlug(s string) bool {
	return !service.DppsIsSafeModelID(s)
}

func dppsIsValidServedSlug(s string) bool {
	return service.DppsIsSafeModelID(s)
}

func dppsFilterNonCredentialIDs(ids []string) []string {
	if ids == nil {
		return nil
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if !service.DppsIsSafeModelID(id) {
			continue
		}
		out = append(out, id)
	}
	return out
}

// DppsServedModelIDs is the list GET /v1/models serves to a key of this group: the
// same decisions as GatewayHandler.Models (pinned OpenAI discovery, platform
// fallback lists, allowlist, composite routing) plus live Codex manifest slugs for
// OpenAI groups when an OAuth seat is available, returned as ids instead of written
// as a response. Transient discovery errors return an error so the events worker keeps
// the previous list intact instead of emitting a bogus removal.
func (h *GatewayHandler) DppsServedModelIDs(ctx context.Context, group *service.Group) ([]string, error) {
	if h == nil || group == nil {
		return nil, nil
	}
	groupID := &group.ID
	platform := group.Platform

	if platform == service.PlatformOpenAI && h.openAIGatewayService == nil {
		return nil, errors.New("OpenAI model discovery service unavailable")
	}

	if platform == service.PlatformOpenAI && group.CodexModelsManifestConfig.Enabled && h.openAIGatewayService != nil {
		resp, _, live, err := h.openAIGatewayService.DppsFetchPinnedOpenAIModelsListLive(ctx, group, h.maxAccountSwitches)
		if err != nil {
			return nil, err
		}
		if !live {
			return nil, errors.New("pinned OpenAI models list incomplete or not live; not authoritative for events")
		}
		if resp == nil || len(resp.Body) == 0 {
			return nil, errors.New("empty pinned OpenAI models response")
		}
		rootFields, rootDup, derr := dppsDecodeStrictJSONFields(resp.Body, []string{"data"})
		rawData, hasData := rootFields["data"]
		if derr != nil || rootDup || !hasData || len(bytes.TrimSpace(rawData)) == 0 || bytes.Equal(bytes.TrimSpace(rawData), []byte("null")) {
			return nil, errors.New("malformed pinned OpenAI models response")
		}
		var rawItems []json.RawMessage
		if err := json.Unmarshal(rawData, &rawItems); err != nil {
			return nil, errors.New("malformed pinned OpenAI models response")
		}
		ids := make([]string, 0, len(rawItems))
		for _, rawItem := range rawItems {
			itFields, itDup, ierr := dppsDecodeStrictJSONFields(rawItem, []string{"id"})
			var rawID *string
			if ierr == nil && !itDup {
				if idJSON, ok := itFields["id"]; ok {
					ierr = json.Unmarshal(idJSON, &rawID)
				}
			}
			if ierr != nil || itDup || rawID == nil {
				return nil, errors.New("malformed pinned OpenAI models response")
			}
			id := strings.TrimSpace(*rawID)
			if !dppsIsValidServedSlug(id) {
				return nil, errors.New("malformed pinned OpenAI models response: invalid model id")
			}
			ids = append(ids, id)
		}
		ids = dppsUniqueSortedIDs(ids)
		if group.ModelAllowlistEnabled() {
			return group.ModelAllowlist.FilterForListing(ids), nil
		}
		return ids, nil
	}

	if platform == service.PlatformComposite && h.gatewayService != nil {
		available := dppsFilterNonCredentialIDs(h.compositeAvailableModels(ctx, groupID, "", true))
		if group.ModelAllowlistEnabled() {
			source := available
			if len(source) == 0 {
				source = defaultModelIDsForPlatform(service.PlatformComposite)
			}
			return dppsFilterNonCredentialIDs(group.ModelAllowlist.FilterForListing(source)), nil
		}
		if len(available) > 0 {
			return available, nil
		}
		return dppsFilterNonCredentialIDs(defaultModelIDsForPlatform(service.PlatformComposite)), nil
	}

	if platform == service.PlatformOpenAI && h.openAIGatewayService != nil {
		var base []string
		if h.gatewayService != nil {
			base = dppsServedModelIDsFromAvailable(group, h.gatewayService.GetAvailableModels(ctx, groupID, platform))
		}
		liveIDs, attempted, liveOutcome, err := h.dppsObserveLiveOpenAIModelsWithMode(ctx, group, true)
		if err != nil {
			return nil, err
		}
		if liveOutcome == dppsLiveManifestCached || liveOutcome == dppsLiveManifestPartial {
			return nil, errors.New("live OpenAI models manifest incomplete or served from cache; not authoritative for events")
		}
		if !attempted && len(liveIDs) == 0 && h.gatewayService == nil {
			return nil, nil
		}
		if len(liveIDs) == 0 {
			return base, nil
		}
		merged := dppsUniqueSortedIDs(append(append([]string(nil), base...), liveIDs...))
		if group.ModelAllowlistEnabled() {
			return group.ModelAllowlist.FilterForListing(merged), nil
		}
		return merged, nil
	}

	if h.gatewayService == nil {
		return nil, nil
	}

	return dppsServedModelIDsFromAvailable(group, h.gatewayService.GetAvailableModels(ctx, groupID, platform)), nil
}

type dppsLiveManifestOutcome uint8

const (
	dppsLiveManifestAuthoritative dppsLiveManifestOutcome = iota
	dppsLiveManifestCached
	dppsLiveManifestPartial
	dppsLiveManifestRetryable
	dppsLiveManifestIndeterminate
	dppsLiveManifestDefinitive
)

func (h *GatewayHandler) dppsLiveCodexManifestSlugs(ctx context.Context, group *service.Group) ([]string, bool, dppsLiveManifestOutcome, error) {
	return h.dppsLiveCodexManifestSlugsWithMode(ctx, group, false)
}

func (h *GatewayHandler) dppsLiveCodexManifestSlugsWithMode(ctx context.Context, group *service.Group, forceLive bool) ([]string, bool, dppsLiveManifestOutcome, error) {
	ids, attempted, outcome, _, err := h.dppsLiveCodexManifestSlugsWithSeqs(ctx, group, forceLive)
	return ids, attempted, outcome, err
}

func (h *GatewayHandler) dppsLiveCodexManifestSlugsWithSeqs(ctx context.Context, group *service.Group, forceLive bool) ([]string, bool, dppsLiveManifestOutcome, map[int64]uint64, error) {
	if h == nil || h.openAIGatewayService == nil || group == nil {
		return nil, false, dppsLiveManifestAuthoritative, nil, nil
	}
	maxSwitches := h.maxAccountSwitches
	if maxSwitches <= 0 {
		maxSwitches = 3
	}
	const maxManifestSteps = 256
	oauthAccounts, hasAnySchedulable, truncated, selectErr := h.openAIGatewayService.DppsListSchedulableOpenAIOAuthAccounts(ctx, group.ID, maxManifestSteps)
	if selectErr != nil {
		if errors.Is(selectErr, service.ErrNoAvailableAccounts) {
			return nil, true, dppsLiveManifestDefinitive, nil, selectErr
		}
		return nil, true, dppsLiveManifestIndeterminate, nil, selectErr
	}
	if len(oauthAccounts) == 0 {
		if truncated {
			return nil, true, dppsLiveManifestIndeterminate, nil, errors.New("codex models manifest scan truncated before discovering schedulable oauth account")
		}
		if hasAnySchedulable {
			return nil, false, dppsLiveManifestAuthoritative, nil, nil
		}
		return nil, true, dppsLiveManifestDefinitive, nil, service.ErrNoAvailableAccounts
	}
	var lastErr, lastDefinitiveErr error
	oauthTried := 0
	oauthSucceeded := 0
	oauthFailed := 0
	retryableFailures := 0
	indeterminateFailures := 0
	anyCached := false
	anyPartial := false
	var unionSlugs []string
	var accountFetchSeqs map[int64]uint64
	for _, account := range oauthAccounts {
		if oauthFailed >= maxSwitches {
			break
		}
		oauthTried++
		manifest, liveManifest, manifestComplete, fetchSeq, ferr := h.openAIGatewayService.DppsFetchCodexModelsManifestWithSeq(ctx, account, "", "", forceLive)
		if ferr != nil {
			if errors.Is(ferr, context.Canceled) || errors.Is(ferr, context.DeadlineExceeded) {
				return nil, true, dppsLiveManifestIndeterminate, nil, ferr
			}
			oauthFailed++
			lastErr = ferr
			if service.IsRetryableCodexModelsManifestError(ferr) {
				retryableFailures++
			} else {
				lastDefinitiveErr = ferr
			}
			continue
		}
		if manifest == nil || len(manifest.Body) == 0 {
			oauthFailed++
			indeterminateFailures++
			lastErr = errors.New("empty codex models manifest response")
			continue
		}
		rootFields, rootDup, uerr := dppsDecodeStrictJSONFields(manifest.Body, []string{"models"})
		rawModels, hasModels := rootFields["models"]
		if uerr != nil || rootDup || !hasModels || len(bytes.TrimSpace(rawModels)) == 0 || bytes.Equal(bytes.TrimSpace(rawModels), []byte("null")) {
			oauthFailed++
			indeterminateFailures++
			lastErr = errors.New("malformed codex models manifest response")
			continue
		}
		var rawItems []json.RawMessage
		if uerr := json.Unmarshal(rawModels, &rawItems); uerr != nil {
			oauthFailed++
			indeterminateFailures++
			lastErr = uerr
			continue
		}
		slugs := make([]string, 0, len(rawItems))
		malformedSlug := false
		accSecrets := service.DppsEffectiveAuthSecrets(account, nil, "", nil)
		for _, rawItem := range rawItems {
			itFields, itDup, ierr := dppsDecodeStrictJSONFields(rawItem, []string{"slug"})
			var rawSlug *string
			if ierr == nil && !itDup {
				if slugJSON, ok := itFields["slug"]; ok {
					ierr = json.Unmarshal(slugJSON, &rawSlug)
				}
			}
			if ierr != nil || itDup || rawSlug == nil {
				malformedSlug = true
				break
			}
			s := strings.TrimSpace(*rawSlug)
			if s != *rawSlug || !dppsIsValidServedSlug(s) || service.DppsIDContainsAnySecret(s, accSecrets) {
				malformedSlug = true
				break
			}
			slugs = append(slugs, s)
		}
		if malformedSlug || (!manifestComplete && len(slugs) == 0) {
			oauthFailed++
			indeterminateFailures++
			lastErr = errors.New("malformed codex models manifest response: invalid slug")
			continue
		}
		if !manifestComplete {
			anyPartial = true
		}
		oauthSucceeded++
		if !liveManifest {
			anyCached = true
		}
		if account.ID > 0 {
			if accountFetchSeqs == nil {
				accountFetchSeqs = make(map[int64]uint64)
			}
			accountFetchSeqs[account.ID] = fetchSeq
		}
		unionSlugs = append(unionSlugs, slugs...)
	}
	exhausted := !truncated && oauthTried == len(oauthAccounts)
	if oauthSucceeded > 0 {
		merged := dppsUniqueSortedIDs(unionSlugs)
		if !exhausted || oauthFailed > 0 || anyPartial {
			return merged, true, dppsLiveManifestPartial, accountFetchSeqs, nil
		}
		if anyCached {
			return merged, true, dppsLiveManifestCached, accountFetchSeqs, nil
		}
		return merged, true, dppsLiveManifestAuthoritative, accountFetchSeqs, nil
	}
	if lastErr == nil {
		lastErr = errors.New("codex models manifest unavailable")
	}
	if lastDefinitiveErr != nil && retryableFailures == 0 && indeterminateFailures == 0 && exhausted {
		return nil, true, dppsLiveManifestDefinitive, nil, lastDefinitiveErr
	}
	if retryableFailures > 0 || service.IsRetryableCodexModelsManifestError(lastErr) {
		return nil, true, dppsLiveManifestRetryable, nil, lastErr
	}
	return nil, true, dppsLiveManifestIndeterminate, nil, lastErr
}

const (
	dppsLiveModelsCacheMaxEntries = 256
	dppsLiveModelsCacheIdleTTL    = 30 * time.Minute
)

var dppsLiveModelsNow = time.Now

type dppsLiveModelsCacheKey struct {
	groupID              int64
	platform             string
	allowlistEnabled     bool
	codexManifestEnabled bool
}

type dppsLiveModelsCacheEntry struct {
	models             []string
	accountFetchSeqs   map[int64]uint64
	svc                weak.Pointer[service.OpenAIGatewayService]
	cacheID            uint64
	lastAppliedGen     uint64
	lastAppliedOutcome dppsLiveManifestOutcome
	inFlight           int
	lastTouched        time.Time
}

func dppsLiveCacheEntryRejected(ent *dppsLiveModelsCacheEntry, svc *service.OpenAIGatewayService) bool {
	if ent == nil || len(ent.models) == 0 {
		return false
	}
	if svc == nil || len(ent.accountFetchSeqs) == 0 {
		return true
	}
	entSvc := ent.svc.Value()
	if entSvc == nil || entSvc != svc {
		return true
	}
	if ent.cacheID == 0 || svc.DppsCatalogCacheID() != ent.cacheID {
		return true
	}
	return entSvc.DppsAnyAccountRejectedAfter(ent.accountFetchSeqs)
}

var dppsLiveOpenAIModelsCache = struct {
	sync.Mutex
	globalGen uint64
	entries   map[dppsLiveModelsCacheKey]*dppsLiveModelsCacheEntry
}{
	entries: make(map[dppsLiveModelsCacheKey]*dppsLiveModelsCacheEntry),
}

func dppsLiveModelsKeyForGroup(group *service.Group) dppsLiveModelsCacheKey {
	if group == nil {
		return dppsLiveModelsCacheKey{}
	}
	return dppsLiveModelsCacheKey{
		groupID:              group.ID,
		platform:             group.Platform,
		allowlistEnabled:     group.ModelAllowlistEnabled(),
		codexManifestEnabled: group.CodexModelsManifestConfig.Enabled,
	}
}

func dppsPruneLiveModelsCacheLocked(now time.Time, maxEntries int) {
	if maxEntries < 0 {
		maxEntries = 0
	}
	for k, ent := range dppsLiveOpenAIModelsCache.entries {
		if ent == nil {
			delete(dppsLiveOpenAIModelsCache.entries, k)
			continue
		}
		if ent.inFlight == 0 && (len(ent.models) == 0 || now.Sub(ent.lastTouched) > dppsLiveModelsCacheIdleTTL) {
			delete(dppsLiveOpenAIModelsCache.entries, k)
		}
	}
	if len(dppsLiveOpenAIModelsCache.entries) <= maxEntries {
		return
	}
	type evictCand struct {
		key         dppsLiveModelsCacheKey
		lastTouched time.Time
	}
	cands := make([]evictCand, 0, len(dppsLiveOpenAIModelsCache.entries))
	for k, ent := range dppsLiveOpenAIModelsCache.entries {
		if ent.inFlight == 0 {
			cands = append(cands, evictCand{key: k, lastTouched: ent.lastTouched})
		}
	}
	sort.Slice(cands, func(i, j int) bool {
		if !cands[i].lastTouched.Equal(cands[j].lastTouched) {
			return cands[i].lastTouched.Before(cands[j].lastTouched)
		}
		if cands[i].key.groupID != cands[j].key.groupID {
			return cands[i].key.groupID < cands[j].key.groupID
		}
		if cands[i].key.platform != cands[j].key.platform {
			return cands[i].key.platform < cands[j].key.platform
		}
		return !cands[i].key.allowlistEnabled && cands[j].key.allowlistEnabled
	})
	over := len(dppsLiveOpenAIModelsCache.entries) - maxEntries
	for i := 0; i < len(cands) && over > 0; i++ {
		delete(dppsLiveOpenAIModelsCache.entries, cands[i].key)
		over--
	}
}

func dppsBeginLiveModelsObservation(key dppsLiveModelsCacheKey) (uint64, bool) {
	now := dppsLiveModelsNow()
	dppsLiveOpenAIModelsCache.Lock()
	defer dppsLiveOpenAIModelsCache.Unlock()
	dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
	dppsLiveOpenAIModelsCache.globalGen++
	gen := dppsLiveOpenAIModelsCache.globalGen
	if ent := dppsLiveOpenAIModelsCache.entries[key]; ent != nil {
		ent.inFlight++
		ent.lastTouched = now
		return gen, true
	}
	dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries-1)
	if len(dppsLiveOpenAIModelsCache.entries) >= dppsLiveModelsCacheMaxEntries {
		return gen, false
	}
	dppsLiveOpenAIModelsCache.entries[key] = &dppsLiveModelsCacheEntry{
		inFlight:    1,
		lastTouched: now,
	}
	return gen, true
}

func dppsFinishLiveModelsObservation(key dppsLiveModelsCacheKey) {
	now := dppsLiveModelsNow()
	dppsLiveOpenAIModelsCache.Lock()
	defer dppsLiveOpenAIModelsCache.Unlock()
	if ent := dppsLiveOpenAIModelsCache.entries[key]; ent != nil {
		if ent.inFlight > 0 {
			ent.inFlight--
		}
		ent.lastTouched = now
	}
	dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
}

func dppsMergeBaseAndLive(available, liveIDs []string) []string {
	if len(liveIDs) == 0 {
		return available
	}
	base := available
	if base == nil {
		base = defaultModelIDsForPlatform(service.PlatformOpenAI)
	}
	return dppsUniqueSortedIDs(append(append([]string(nil), base...), liveIDs...))
}

func (h *GatewayHandler) dppsObserveLiveOpenAIModels(ctx context.Context, group *service.Group) ([]string, bool, dppsLiveManifestOutcome, error) {
	return h.dppsObserveLiveOpenAIModelsWithMode(ctx, group, false)
}

func (h *GatewayHandler) dppsObserveLiveOpenAIModelsWithMode(ctx context.Context, group *service.Group, forceLive bool) ([]string, bool, dppsLiveManifestOutcome, error) {
	if h == nil || group == nil || h.openAIGatewayService == nil {
		return nil, false, dppsLiveManifestAuthoritative, nil
	}
	key := dppsLiveModelsKeyForGroup(group)
	obsGen, admitted := dppsBeginLiveModelsObservation(key)
	if !admitted {
		return nil, false, dppsLiveManifestIndeterminate, errors.New("live codex models fence unavailable: cache at capacity")
	}
	released := false
	defer func() {
		if !released {
			dppsFinishLiveModelsObservation(key)
		}
	}()
	liveIDs, attempted, outcome, accountFetchSeqs, err := h.dppsLiveCodexManifestSlugsWithSeqs(ctx, group, forceLive)
	switch outcome {
	case dppsLiveManifestAuthoritative:
		if err != nil {
			dppsFinishLiveModelsObservation(key)
			released = true
			return liveIDs, attempted, outcome, err
		}
		obsRejected := len(accountFetchSeqs) > 0 && h.openAIGatewayService.DppsAnyAccountRejectedAfter(accountFetchSeqs)
		now := dppsLiveModelsNow()
		dppsLiveOpenAIModelsCache.Lock()
		ent := dppsLiveOpenAIModelsCache.entries[key]
		if ent == nil {
			ent = &dppsLiveModelsCacheEntry{}
			dppsLiveOpenAIModelsCache.entries[key] = ent
		}
		if ent.inFlight > 0 {
			ent.inFlight--
		}
		ent.lastTouched = now
		if obsRejected {
			if obsGen >= ent.lastAppliedGen || dppsLiveCacheEntryRejected(ent, h.openAIGatewayService) {
				if obsGen >= ent.lastAppliedGen {
					ent.lastAppliedGen = obsGen
					ent.lastAppliedOutcome = dppsLiveManifestDefinitive
				}
				ent.models = nil
				ent.accountFetchSeqs = nil
				ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
				ent.cacheID = 0
			}
			dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
			dppsLiveOpenAIModelsCache.Unlock()
			released = true
			return nil, attempted, dppsLiveManifestDefinitive, errors.New("live codex models list unavailable: superseded by definitive rejection")
		}
		if obsGen < ent.lastAppliedGen {
			if ent.lastAppliedOutcome == dppsLiveManifestDefinitive || dppsLiveCacheEntryRejected(ent, h.openAIGatewayService) {
				ent.models = nil
				ent.accountFetchSeqs = nil
				ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
				ent.cacheID = 0
				dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
				dppsLiveOpenAIModelsCache.Unlock()
				released = true
				return nil, attempted, dppsLiveManifestDefinitive, errors.New("live codex models list unavailable: superseded by definitive rejection")
			}
			cached := append([]string(nil), ent.models...)
			dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
			dppsLiveOpenAIModelsCache.Unlock()
			released = true
			return cached, attempted, outcome, nil
		}
		ent.lastAppliedGen = obsGen
		ent.lastAppliedOutcome = dppsLiveManifestAuthoritative
		if !attempted || len(liveIDs) == 0 {
			ent.models = nil
			ent.accountFetchSeqs = nil
			ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
			ent.cacheID = 0
			dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
			dppsLiveOpenAIModelsCache.Unlock()
			released = true
			return nil, attempted, outcome, nil
		}
		ent.models = append([]string(nil), liveIDs...)
		ent.accountFetchSeqs = maps.Clone(accountFetchSeqs)
		ent.svc = weak.Make(h.openAIGatewayService)
		ent.cacheID = h.openAIGatewayService.DppsCatalogCacheID()
		dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
		dppsLiveOpenAIModelsCache.Unlock()
		released = true
		return append([]string(nil), liveIDs...), attempted, outcome, nil
	case dppsLiveManifestCached, dppsLiveManifestPartial:
		obsRejected := len(accountFetchSeqs) > 0 && h.openAIGatewayService.DppsAnyAccountRejectedAfter(accountFetchSeqs)
		now := dppsLiveModelsNow()
		dppsLiveOpenAIModelsCache.Lock()
		if ent := dppsLiveOpenAIModelsCache.entries[key]; ent != nil {
			if ent.inFlight > 0 {
				ent.inFlight--
			}
			ent.lastTouched = now
			if obsRejected {
				if dppsLiveCacheEntryRejected(ent, h.openAIGatewayService) {
					ent.models = nil
					ent.accountFetchSeqs = nil
					ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
					ent.cacheID = 0
					ent.lastAppliedOutcome = dppsLiveManifestDefinitive
				}
				dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
				dppsLiveOpenAIModelsCache.Unlock()
				released = true
				return nil, attempted, dppsLiveManifestDefinitive, errors.New("live codex models list unavailable: superseded by definitive rejection")
			}
			if obsGen < ent.lastAppliedGen {
				if ent.lastAppliedOutcome == dppsLiveManifestDefinitive || dppsLiveCacheEntryRejected(ent, h.openAIGatewayService) {
					ent.models = nil
					ent.accountFetchSeqs = nil
					ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
					ent.cacheID = 0
					dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
					dppsLiveOpenAIModelsCache.Unlock()
					released = true
					return nil, attempted, dppsLiveManifestDefinitive, errors.New("live codex models list unavailable: superseded by definitive rejection")
				}
				if ent.lastAppliedOutcome == dppsLiveManifestAuthoritative {
					cached := append([]string(nil), ent.models...)
					dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
					dppsLiveOpenAIModelsCache.Unlock()
					released = true
					return cached, attempted, dppsLiveManifestAuthoritative, nil
				}
			}
		} else if obsRejected {
			dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
			dppsLiveOpenAIModelsCache.Unlock()
			released = true
			return nil, attempted, dppsLiveManifestDefinitive, errors.New("live codex models list unavailable: superseded by definitive rejection")
		}
		dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
		dppsLiveOpenAIModelsCache.Unlock()
		released = true
		return append([]string(nil), liveIDs...), attempted, outcome, nil
	case dppsLiveManifestDefinitive:
		now := dppsLiveModelsNow()
		dppsLiveOpenAIModelsCache.Lock()
		ent := dppsLiveOpenAIModelsCache.entries[key]
		if ent == nil {
			ent = &dppsLiveModelsCacheEntry{}
			dppsLiveOpenAIModelsCache.entries[key] = ent
		}
		if ent.inFlight > 0 {
			ent.inFlight--
		}
		ent.lastTouched = now
		if obsGen >= ent.lastAppliedGen {
			ent.lastAppliedGen = obsGen
			ent.lastAppliedOutcome = dppsLiveManifestDefinitive
			ent.models = nil
			ent.accountFetchSeqs = nil
			ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
			ent.cacheID = 0
		}
		dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
		dppsLiveOpenAIModelsCache.Unlock()
		released = true
		return nil, attempted, outcome, err
	case dppsLiveManifestRetryable:
		now := dppsLiveModelsNow()
		dppsLiveOpenAIModelsCache.Lock()
		var cached []string
		if ent := dppsLiveOpenAIModelsCache.entries[key]; ent != nil {
			if dppsLiveCacheEntryRejected(ent, h.openAIGatewayService) {
				ent.models = nil
				ent.accountFetchSeqs = nil
				ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
				ent.cacheID = 0
				ent.lastAppliedOutcome = dppsLiveManifestDefinitive
			} else {
				cached = append([]string(nil), ent.models...)
			}
			if ent.inFlight > 0 {
				ent.inFlight--
			}
			ent.lastTouched = now
		}
		dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
		dppsLiveOpenAIModelsCache.Unlock()
		released = true
		return cached, attempted, outcome, err
	default:
		// Indeterminate outcomes (such as search-budget exhaustion or canceled contexts) neither
		// resurrect cached slugs onto this response nor authoritatively wipe the cache.
		dppsFinishLiveModelsObservation(key)
		released = true
		return nil, attempted, outcome, err
	}
}

func (h *GatewayHandler) dppsMergeLiveOpenAIModelsWithStatus(ctx context.Context, apiKey *service.APIKey, platform string, available []string) ([]string, bool) {
	if platform != service.PlatformOpenAI || apiKey == nil || apiKey.Group == nil ||
		apiKey.Group.Platform != service.PlatformOpenAI || apiKey.Group.CodexModelsManifestConfig.Enabled {
		return dppsFilterNonCredentialIDs(available), true
	}
	if h == nil || h.openAIGatewayService == nil {
		return dppsFilterNonCredentialIDs(available), false
	}
	observed, _, outcome, err := h.dppsObserveLiveOpenAIModelsWithMode(ctx, apiKey.Group, false)
	switch outcome {
	case dppsLiveManifestAuthoritative:
		if err != nil {
			return dppsFilterNonCredentialIDs(available), false
		}
		return dppsFilterNonCredentialIDs(dppsMergeBaseAndLive(available, observed)), true
	case dppsLiveManifestCached, dppsLiveManifestPartial:
		if err != nil {
			return dppsFilterNonCredentialIDs(available), false
		}
		return dppsFilterNonCredentialIDs(dppsMergeBaseAndLive(available, observed)), false
	case dppsLiveManifestRetryable:
		if len(observed) == 0 {
			return dppsFilterNonCredentialIDs(available), false
		}
		return dppsFilterNonCredentialIDs(dppsMergeBaseAndLive(available, observed)), false
	default:
		return dppsFilterNonCredentialIDs(available), false
	}
}

func (h *GatewayHandler) dppsMergeLiveOpenAIModels(ctx context.Context, apiKey *service.APIKey, platform string, available []string) []string {
	merged, _ := h.dppsMergeLiveOpenAIModelsWithStatus(ctx, apiKey, platform, available)
	return merged
}

func (h *GatewayHandler) dppsMergeLiveOpenAIModelsHTTP(c *gin.Context, apiKey *service.APIKey, platform string, available []string) []string {
	if c == nil || c.Request == nil {
		return h.dppsMergeLiveOpenAIModels(context.Background(), apiKey, platform, available)
	}
	merged, authoritative := h.dppsMergeLiveOpenAIModelsWithStatus(c.Request.Context(), apiKey, platform, available)
	if authoritative {
		c.Header("X-Models-Authoritative", "true")
	} else {
		c.Header("X-Models-Authoritative", "false")
	}
	return merged
}

func (h *GatewayHandler) dppsPinnedOpenAIModelsHTTP(c *gin.Context, group *service.Group) {
	if c == nil {
		return
	}
	if c.Request != nil && c.Request.Context().Err() != nil {
		return
	}
	if h == nil || h.openAIGatewayService == nil || group == nil {
		c.Header("X-Models-Authoritative", "false")
		writeOpenAIModelsError(c, http.StatusInternalServerError, "api_error", "OpenAI model discovery is not configured")
		return
	}
	ctx := context.Background()
	if c.Request != nil {
		ctx = c.Request.Context()
	}
	manifest, selectedAccount, live, err := h.openAIGatewayService.DppsFetchPinnedOpenAIModelsListWithSource(ctx, group, h.maxAccountSwitches, "")
	if c.Request != nil && c.Request.Context().Err() != nil {
		return
	}
	if selectedAccount != nil {
		setOpsSelectedAccount(c, selectedAccount.ID, selectedAccount.Platform)
	}
	if err != nil {
		c.Header("X-Models-Authoritative", "false")
		if errors.Is(err, service.ErrNoPinnedCodexModelsAccounts) {
			writeOpenAIModelsError(c, http.StatusServiceUnavailable, "upstream_error", "No available OpenAI model discovery accounts")
			return
		}
		status := infraerrors.Code(err)
		if status <= 0 {
			status = http.StatusBadGateway
		}
		writeOpenAIModelsError(c, status, "upstream_error", "Failed to fetch upstream OpenAI models")
		return
	}
	if manifest == nil {
		c.Header("X-Models-Authoritative", "false")
		writeOpenAIModelsError(c, http.StatusBadGateway, "upstream_error", "empty OpenAI models response")
		return
	}
	out, complete, ok := dppsFilterPinnedOpenAIModelsResponse(manifest)
	if !ok {
		c.Header("X-Models-Authoritative", "false")
		writeOpenAIModelsError(c, http.StatusBadGateway, "upstream_error", "invalid OpenAI models response payload")
		return
	}
	if live && complete {
		c.Header("X-Models-Authoritative", "true")
	} else {
		c.Header("X-Models-Authoritative", "false")
	}
	if c.Param("model") == "" {
		if ifNoneMatch := strings.TrimSpace(c.GetHeader("If-None-Match")); ifNoneMatch != "" && service.CodexModelsManifestETagMatches(ifNoneMatch, out.ETag) {
			writeOpenAIModelsResponse(c, &service.OpenAIModelsResponse{
				ETag:        out.ETag,
				NotModified: true,
			})
			return
		}
	}
	writeOpenAIModelsResponse(c, out)
}

type dppsProjectedModelItem struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created,omitempty"`
	OwnedBy string `json:"owned_by"`
}

func dppsDecodePinnedProjectedItem(raw []byte) (dppsProjectedModelItem, bool, bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return dppsProjectedModelItem{}, false, false
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return dppsProjectedModelItem{}, false, false
	}
	seenExact := make(map[string]bool)
	var hasID bool
	var idKeyCount int
	var rawID string
	var created int64
	var hasCreated bool
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return dppsProjectedModelItem{}, false, false
		}
		k, ok := kt.(string)
		if !ok {
			return dppsProjectedModelItem{}, false, false
		}
		if seenExact[k] {
			return dppsProjectedModelItem{}, false, false
		}
		seenExact[k] = true
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return dppsProjectedModelItem{}, false, false
		}
		switch {
		case k == "id":
			idKeyCount++
			if json.Unmarshal(val, &rawID) != nil {
				return dppsProjectedModelItem{}, idKeyCount > 1, false
			}
			hasID = true
		case k == "created":
			if !bytes.Equal(bytes.TrimSpace(val), []byte("null")) {
				if json.Unmarshal(val, &created) != nil || created < 0 {
					created = 0
				}
			}
			hasCreated = true
		case strings.EqualFold(k, "id"):
			idKeyCount++
		case !hasCreated && strings.EqualFold(k, "created"):
			if !bytes.Equal(bytes.TrimSpace(val), []byte("null")) {
				if json.Unmarshal(val, &created) != nil || created < 0 {
					created = 0
				}
			}
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return dppsProjectedModelItem{}, false, false
	}
	if ed, ok := endTok.(json.Delim); !ok || ed != '}' {
		return dppsProjectedModelItem{}, false, false
	}
	if _, err := dec.Token(); err != io.EOF {
		return dppsProjectedModelItem{}, false, false
	}
	if !hasID {
		return dppsProjectedModelItem{}, idKeyCount > 1, false
	}
	id := strings.TrimSpace(rawID)
	if id != rawID || !dppsIsValidServedSlug(id) {
		return dppsProjectedModelItem{}, idKeyCount > 1, false
	}
	return dppsProjectedModelItem{
		ID:      id,
		Object:  "model",
		Created: created,
		OwnedBy: "openai",
	}, idKeyCount > 1, true
}

func dppsFilterPinnedOpenAIModelsResponse(manifest *service.OpenAIModelsResponse) (*service.OpenAIModelsResponse, bool, bool) {
	if manifest == nil || len(bytes.TrimSpace(manifest.Body)) == 0 {
		return nil, false, false
	}
	rootFields, rootDup, err := dppsDecodeStrictJSONFields(manifest.Body, []string{"data"})
	rawData, hasData := rootFields["data"]
	trimmedData := bytes.TrimSpace(rawData)
	if err != nil || rootDup || !hasData || len(trimmedData) == 0 || bytes.Equal(trimmedData, []byte("null")) {
		return nil, false, false
	}
	var items []json.RawMessage
	if err := json.Unmarshal(rawData, &items); err != nil {
		return nil, false, false
	}
	kept := make([]dppsProjectedModelItem, 0, len(items))
	incomplete := false
	for _, item := range items {
		if proj, ambiguous, ok := dppsDecodePinnedProjectedItem(item); ok {
			kept = append(kept, proj)
			if ambiguous {
				incomplete = true
			}
		} else {
			incomplete = true
		}
	}
	rebuilt, err := json.Marshal(struct {
		Object string                   `json:"object"`
		Data   []dppsProjectedModelItem `json:"data"`
	}{
		Object: "list",
		Data:   kept,
	})
	if err != nil {
		return nil, false, false
	}
	return &service.OpenAIModelsResponse{
		Body: rebuilt,
		ETag: service.CodexModelsManifestETag(rebuilt),
	}, !incomplete, true
}

func dppsUniqueSortedIDs(ids []string) []string {
	if len(ids) == 0 {
		return []string{}
	}
	seen := make(map[string]struct{}, len(ids))
	out := make([]string, 0, len(ids))
	for _, raw := range ids {
		id := strings.TrimSpace(raw)
		if id == "" || id != raw || !dppsIsValidServedSlug(id) {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// dppsServedModelIDsFromAvailable applies the allowlist and the platform fallback
// lists to the account-derived list, exactly as GatewayHandler.Models does.
func dppsServedModelIDsFromAvailable(group *service.Group, available []string) []string {
	available = dppsFilterNonCredentialIDs(available)
	platform := group.Platform
	if group.ModelAllowlistEnabled() {
		return dppsFilterNonCredentialIDs(group.ModelAllowlist.FilterForListing(modelListingSource(platform, available, defaultModelIDsForPlatform(platform))))
	}
	if len(available) > 0 || (platform == service.PlatformOpenAI && available != nil) {
		return available
	}
	switch platform {
	case service.PlatformOpenAI:
		ids := make([]string, 0, len(openai.DefaultModels))
		for _, m := range openai.DefaultModels {
			ids = append(ids, m.ID)
		}
		return ids
	case service.PlatformGemini:
		ids := make([]string, 0, len(geminicli.DefaultModels))
		for _, m := range geminicli.DefaultModels {
			ids = append(ids, m.ID)
		}
		return ids
	case service.PlatformGrok:
		return xai.DefaultModelIDs()
	case service.PlatformTypeSafe:
		return []string{typesafe.JevLatestModel}
	}
	ids := make([]string, 0, len(claude.DefaultModels))
	for _, m := range claude.DefaultModels {
		ids = append(ids, m.ID)
	}
	return ids
}
