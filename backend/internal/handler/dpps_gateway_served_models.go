package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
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

func dppsFilterModelIDsWithSecrets(ids, secrets []string) ([]string, bool) {
	if ids == nil {
		return nil, false
	}
	out := make([]string, 0, len(ids))
	stripped := false
	for _, id := range ids {
		if !service.DppsIsSafeModelID(id) || service.DppsIDContainsAnySecret(id, secrets) {
			stripped = true
			continue
		}
		out = append(out, id)
	}
	return out, stripped
}

func (h *GatewayHandler) dppsCollectGroupSecrets(ctx context.Context, groupID *int64, _ string) ([]string, bool) {
	if h != nil && h.gatewayService != nil && h.gatewayService.DppsHasAccountRepo() {
		return h.gatewayService.DppsAllGroupEffectiveAuthSecrets(ctx, groupID)
	}
	if h != nil && h.openAIGatewayService != nil && h.openAIGatewayService.DppsHasAccountRepo() {
		return h.openAIGatewayService.DppsAllGroupEffectiveAuthSecrets(ctx, groupID)
	}
	return nil, true
}

func (h *GatewayHandler) dppsFilterAccountModelIDs(ctx context.Context, groupID *int64, platform string, ids []string) ([]string, bool, bool) {
	if ids == nil {
		return nil, false, true
	}
	if len(ids) == 0 {
		return []string{}, false, true
	}
	secrets, complete := h.dppsCollectGroupSecrets(ctx, groupID, platform)
	var defaultSet map[string]bool
	if !complete {
		defaults := defaultModelIDsForPlatform(platform)
		defaultSet = make(map[string]bool, len(defaults))
		for _, id := range defaults {
			defaultSet[id] = true
		}
	}
	out := make([]string, 0, len(ids))
	stripped := false
	for _, id := range ids {
		if !service.DppsIsSafeModelID(id) || service.DppsIDContainsAnySecret(id, secrets) || (!complete && !defaultSet[id]) {
			stripped = true
			continue
		}
		out = append(out, id)
	}
	return out, stripped, complete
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
		rawAvailable := h.compositeAvailableModels(ctx, groupID, "", true)
		available, availStripped, secComplete := h.dppsFilterAccountModelIDs(ctx, groupID, platform, rawAvailable)
		if !secComplete || availStripped {
			return nil, errors.New("composite models list contained filtered identifiers; not authoritative for events")
		}
		if group.ModelAllowlistEnabled() {
			source := available
			if len(source) == 0 {
				source = defaultModelIDsForPlatform(service.PlatformComposite)
			}
			filtered, allowStripped, secComplete2 := h.dppsFilterAccountModelIDs(ctx, groupID, platform, group.ModelAllowlist.FilterForListing(source))
			if !secComplete2 || allowStripped {
				return nil, errors.New("composite models list contained filtered identifiers; not authoritative for events")
			}
			return filtered, nil
		}
		if len(available) > 0 {
			return available, nil
		}
		return dppsFilterNonCredentialIDs(defaultModelIDsForPlatform(service.PlatformComposite)), nil
	}

	if platform == service.PlatformOpenAI && h.openAIGatewayService != nil {
		var base []string
		baseStripped := false
		if h.gatewayService != nil {
			rawAvailable := h.gatewayService.GetAvailableModels(ctx, groupID, platform)
			var safeAvail []string
			var secComplete bool
			safeAvail, baseStripped, secComplete = h.dppsFilterAccountModelIDs(ctx, groupID, platform, rawAvailable)
			if !secComplete {
				return nil, errors.New("account credential verification failed for OpenAI model listing")
			}
			base = dppsServedModelIDsFromAvailable(group, safeAvail)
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
			if baseStripped {
				return nil, errors.New("OpenAI models list contained filtered identifiers; not authoritative for events")
			}
			return base, nil
		}
		merged := dppsUniqueSortedIDs(append(append([]string(nil), base...), liveIDs...))
		secrets, secComplete := h.dppsCollectGroupSecrets(ctx, groupID, platform)
		if !secComplete {
			return nil, errors.New("account credential verification failed for OpenAI model listing")
		}
		filtered, stripped := dppsFilterModelIDsWithSecrets(merged, secrets)
		if baseStripped || stripped {
			return nil, errors.New("OpenAI models list contained filtered identifiers; not authoritative for events")
		}
		if group.ModelAllowlistEnabled() {
			return group.ModelAllowlist.FilterForListing(filtered), nil
		}
		return filtered, nil
	}

	if h.gatewayService == nil {
		return nil, nil
	}

	rawAvailable := h.gatewayService.GetAvailableModels(ctx, groupID, platform)
	safeAvail, availStripped, secComplete := h.dppsFilterAccountModelIDs(ctx, groupID, platform, rawAvailable)
	if !secComplete || availStripped {
		return nil, errors.New("models list contained filtered identifiers; not authoritative for events")
	}
	return dppsServedModelIDsFromAvailable(group, safeAvail), nil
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
	ids, attempted, outcome, _, err := h.dppsLiveCodexManifestSlugsWithProvenance(ctx, group, forceLive)
	return ids, attempted, outcome, err
}

func (h *GatewayHandler) dppsLiveCodexManifestSlugsWithProvenance(ctx context.Context, group *service.Group, forceLive bool) ([]string, bool, dppsLiveManifestOutcome, []service.DppsCatalogProvenance, error) {
	ids, attempted, outcome, provs, _, err := h.dppsLiveCodexManifestSlugsWithProvenanceAndSecrets(ctx, group, forceLive)
	return ids, attempted, outcome, provs, err
}

func (h *GatewayHandler) dppsLiveCodexManifestSlugsWithProvenanceAndSecrets(ctx context.Context, group *service.Group, forceLive bool) ([]string, bool, dppsLiveManifestOutcome, []service.DppsCatalogProvenance, []string, error) {
	if h == nil || h.openAIGatewayService == nil || group == nil {
		return nil, false, dppsLiveManifestAuthoritative, nil, nil, nil
	}
	maxSwitches := h.maxAccountSwitches
	if maxSwitches <= 0 {
		maxSwitches = 3
	}
	const maxManifestSteps = 256
	oauthAccounts, hasAnySchedulable, truncated, selectErr := h.openAIGatewayService.DppsListSchedulableOpenAIOAuthAccounts(ctx, group.ID, maxManifestSteps)
	if selectErr != nil {
		if errors.Is(selectErr, service.ErrNoAvailableAccounts) {
			return nil, true, dppsLiveManifestDefinitive, nil, nil, selectErr
		}
		return nil, true, dppsLiveManifestIndeterminate, nil, nil, selectErr
	}
	if len(oauthAccounts) == 0 {
		if truncated {
			return nil, true, dppsLiveManifestIndeterminate, nil, nil, errors.New("codex models manifest scan truncated before discovering schedulable oauth account")
		}
		if hasAnySchedulable {
			return nil, false, dppsLiveManifestAuthoritative, nil, nil, nil
		}
		return nil, true, dppsLiveManifestDefinitive, nil, nil, service.ErrNoAvailableAccounts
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
	var provs []service.DppsCatalogProvenance
	var allRespSecrets []string
	for _, account := range oauthAccounts {
		if oauthFailed >= maxSwitches {
			break
		}
		oauthTried++
		manifest, liveManifest, manifestComplete, prov, respSecrets, ferr := h.openAIGatewayService.DppsFetchCodexModelsManifestWithSecrets(ctx, account, "", "", forceLive)
		if ferr != nil {
			if errors.Is(ferr, context.Canceled) || errors.Is(ferr, context.DeadlineExceeded) {
				return nil, true, dppsLiveManifestIndeterminate, nil, nil, ferr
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
		provs = append(provs, prov)
		allRespSecrets = append(allRespSecrets, respSecrets...)
		unionSlugs = append(unionSlugs, slugs...)
	}
	exhausted := !truncated && oauthTried == len(oauthAccounts)
	if oauthSucceeded > 0 {
		merged := dppsUniqueSortedIDs(unionSlugs)
		respSecs := dppsUniqueSortedIDs(allRespSecrets)
		if !exhausted || oauthFailed > 0 || anyPartial {
			return merged, true, dppsLiveManifestPartial, provs, respSecs, nil
		}
		if anyCached {
			return merged, true, dppsLiveManifestCached, provs, respSecs, nil
		}
		return merged, true, dppsLiveManifestAuthoritative, provs, respSecs, nil
	}
	if lastErr == nil {
		lastErr = errors.New("codex models manifest unavailable")
	}
	if lastDefinitiveErr != nil && retryableFailures == 0 && indeterminateFailures == 0 && exhausted {
		return nil, true, dppsLiveManifestDefinitive, nil, nil, lastDefinitiveErr
	}
	if retryableFailures > 0 || service.IsRetryableCodexModelsManifestError(lastErr) {
		return nil, true, dppsLiveManifestRetryable, nil, nil, lastErr
	}
	return nil, true, dppsLiveManifestIndeterminate, nil, nil, lastErr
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
	provs              []service.DppsCatalogProvenance
	svc                weak.Pointer[service.OpenAIGatewayService]
	lastAppliedGen     uint64
	lastAppliedOutcome dppsLiveManifestOutcome
	inFlight           int
	lastTouched        time.Time
}

func dppsLiveCacheEntryRejected(ent *dppsLiveModelsCacheEntry, svc *service.OpenAIGatewayService) bool {
	if ent == nil || len(ent.models) == 0 {
		return false
	}
	if svc == nil || len(ent.provs) == 0 {
		return true
	}
	entSvc := ent.svc.Value()
	if entSvc == nil || entSvc != svc {
		return true
	}
	return entSvc.DppsIsCatalogProvenanceInvalidated(ent.provs)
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
	models, attempted, outcome, _, err := h.dppsObserveLiveOpenAIModelsWithSecrets(ctx, group, forceLive)
	return models, attempted, outcome, err
}

func (h *GatewayHandler) dppsObserveLiveOpenAIModelsWithSecrets(ctx context.Context, group *service.Group, forceLive bool) ([]string, bool, dppsLiveManifestOutcome, []string, error) {
	if h == nil || group == nil || h.openAIGatewayService == nil {
		return nil, false, dppsLiveManifestAuthoritative, nil, nil
	}
	key := dppsLiveModelsKeyForGroup(group)
	obsGen, admitted := dppsBeginLiveModelsObservation(key)
	if !admitted {
		return nil, false, dppsLiveManifestIndeterminate, nil, errors.New("live codex models fence unavailable: cache at capacity")
	}
	released := false
	defer func() {
		if !released {
			dppsFinishLiveModelsObservation(key)
		}
	}()
	liveIDs, attempted, outcome, provs, respSecrets, err := h.dppsLiveCodexManifestSlugsWithProvenanceAndSecrets(ctx, group, forceLive)
	if len(liveIDs) > 0 {
		gid := group.ID
		secrets, secComplete := h.dppsCollectGroupSecrets(ctx, &gid, service.PlatformOpenAI)
		if !secComplete {
			h.openAIGatewayService.DppsInvalidateCatalogProvenance(provs)
			liveIDs = nil
			outcome = dppsLiveManifestIndeterminate
			err = errors.New("account credential verification failed for live OpenAI models")
		} else {
			combinedSecrets := dppsUniqueSortedIDs(append(append([]string(nil), secrets...), respSecrets...))
			filtered, stripped := dppsFilterModelIDsWithSecrets(liveIDs, combinedSecrets)
			liveIDs = filtered
			if stripped {
				h.openAIGatewayService.DppsInvalidateCatalogProvenance(provs)
				if outcome == dppsLiveManifestAuthoritative {
					outcome = dppsLiveManifestPartial
				}
			}
		}
	}
	switch outcome {
	case dppsLiveManifestAuthoritative:
		if err != nil {
			dppsFinishLiveModelsObservation(key)
			released = true
			return liveIDs, attempted, outcome, respSecrets, err
		}
		obsRejected := len(provs) > 0 && h.openAIGatewayService.DppsIsCatalogProvenanceInvalidated(provs)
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
				ent.provs = nil
				ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
			}
			dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
			dppsLiveOpenAIModelsCache.Unlock()
			released = true
			return nil, attempted, dppsLiveManifestDefinitive, respSecrets, errors.New("live codex models list unavailable: superseded by definitive rejection")
		}
		if obsGen < ent.lastAppliedGen {
			if ent.lastAppliedOutcome == dppsLiveManifestDefinitive || dppsLiveCacheEntryRejected(ent, h.openAIGatewayService) {
				ent.models = nil
				ent.provs = nil
				ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
				dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
				dppsLiveOpenAIModelsCache.Unlock()
				released = true
				return nil, attempted, dppsLiveManifestDefinitive, respSecrets, errors.New("live codex models list unavailable: superseded by definitive rejection")
			}
			cached := append([]string(nil), ent.models...)
			dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
			dppsLiveOpenAIModelsCache.Unlock()
			released = true
			return cached, attempted, outcome, respSecrets, nil
		}
		ent.lastAppliedGen = obsGen
		ent.lastAppliedOutcome = dppsLiveManifestAuthoritative
		if !attempted || len(liveIDs) == 0 || len(provs) == 0 {
			ent.models = nil
			ent.provs = nil
			ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
			dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
			dppsLiveOpenAIModelsCache.Unlock()
			released = true
			return nil, attempted, outcome, respSecrets, nil
		}
		ent.models = append([]string(nil), liveIDs...)
		ent.provs = append([]service.DppsCatalogProvenance(nil), provs...)
		ent.svc = weak.Make(h.openAIGatewayService)
		dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
		dppsLiveOpenAIModelsCache.Unlock()
		released = true
		return append([]string(nil), liveIDs...), attempted, outcome, respSecrets, nil
	case dppsLiveManifestCached, dppsLiveManifestPartial:
		obsRejected := len(provs) > 0 && h.openAIGatewayService.DppsIsCatalogProvenanceInvalidated(provs)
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
					ent.provs = nil
					ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
					ent.lastAppliedOutcome = dppsLiveManifestDefinitive
				}
				dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
				dppsLiveOpenAIModelsCache.Unlock()
				released = true
				return nil, attempted, dppsLiveManifestDefinitive, respSecrets, errors.New("live codex models list unavailable: superseded by definitive rejection")
			}
			if obsGen < ent.lastAppliedGen {
				if ent.lastAppliedOutcome == dppsLiveManifestDefinitive || dppsLiveCacheEntryRejected(ent, h.openAIGatewayService) {
					ent.models = nil
					ent.provs = nil
					ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
					dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
					dppsLiveOpenAIModelsCache.Unlock()
					released = true
					return nil, attempted, dppsLiveManifestDefinitive, respSecrets, errors.New("live codex models list unavailable: superseded by definitive rejection")
				}
				if ent.lastAppliedOutcome == dppsLiveManifestAuthoritative {
					cached := append([]string(nil), ent.models...)
					dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
					dppsLiveOpenAIModelsCache.Unlock()
					released = true
					return cached, attempted, dppsLiveManifestAuthoritative, respSecrets, nil
				}
			}
		} else if obsRejected {
			dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
			dppsLiveOpenAIModelsCache.Unlock()
			released = true
			return nil, attempted, dppsLiveManifestDefinitive, respSecrets, errors.New("live codex models list unavailable: superseded by definitive rejection")
		}
		dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
		dppsLiveOpenAIModelsCache.Unlock()
		released = true
		return append([]string(nil), liveIDs...), attempted, outcome, respSecrets, nil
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
			ent.provs = nil
			ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
		}
		dppsPruneLiveModelsCacheLocked(now, dppsLiveModelsCacheMaxEntries)
		dppsLiveOpenAIModelsCache.Unlock()
		released = true
		return nil, attempted, outcome, respSecrets, err
	case dppsLiveManifestRetryable:
		now := dppsLiveModelsNow()
		dppsLiveOpenAIModelsCache.Lock()
		var cached []string
		if ent := dppsLiveOpenAIModelsCache.entries[key]; ent != nil {
			if dppsLiveCacheEntryRejected(ent, h.openAIGatewayService) {
				ent.models = nil
				ent.provs = nil
				ent.svc = weak.Pointer[service.OpenAIGatewayService]{}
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
		return cached, attempted, outcome, respSecrets, err
	default:
		// Indeterminate outcomes (such as search-budget exhaustion or canceled contexts) neither
		// resurrect cached slugs onto this response nor authoritatively wipe the cache.
		dppsFinishLiveModelsObservation(key)
		released = true
		return nil, attempted, outcome, respSecrets, err
	}
}

func (h *GatewayHandler) dppsMergeLiveOpenAIModelsWithStatus(ctx context.Context, apiKey *service.APIKey, platform string, available []string) ([]string, bool) {
	var groupID *int64
	if apiKey != nil {
		if apiKey.Group != nil {
			gid := apiKey.Group.ID
			groupID = &gid
		} else if apiKey.GroupID != nil {
			gid := *apiKey.GroupID
			groupID = &gid
		}
	}
	safeAvailable, baseStripped, secComplete := h.dppsFilterAccountModelIDs(ctx, groupID, platform, available)
	if platform != service.PlatformOpenAI || apiKey == nil || apiKey.Group == nil ||
		apiKey.Group.Platform != service.PlatformOpenAI || apiKey.Group.CodexModelsManifestConfig.Enabled {
		return safeAvailable, secComplete && !baseStripped
	}
	if h == nil || h.openAIGatewayService == nil {
		return safeAvailable, false
	}
	observed, _, outcome, respSecrets, err := h.dppsObserveLiveOpenAIModelsWithSecrets(ctx, apiKey.Group, false)
	secrets, obsSecComplete := h.dppsCollectGroupSecrets(ctx, groupID, platform)
	secComplete = secComplete && obsSecComplete
	allSecrets := dppsUniqueSortedIDs(append(append([]string(nil), secrets...), respSecrets...))
	filterMerged := func(ids []string) ([]string, bool) {
		if !secComplete {
			return safeAvailable, false
		}
		return dppsFilterModelIDsWithSecrets(ids, allSecrets)
	}
	switch outcome {
	case dppsLiveManifestAuthoritative:
		if err != nil {
			return safeAvailable, false
		}
		merged, mergedStripped := filterMerged(dppsMergeBaseAndLive(safeAvailable, observed))
		return merged, secComplete && !baseStripped && !mergedStripped
	case dppsLiveManifestCached, dppsLiveManifestPartial:
		if err != nil {
			return safeAvailable, false
		}
		merged, _ := filterMerged(dppsMergeBaseAndLive(safeAvailable, observed))
		return merged, false
	case dppsLiveManifestRetryable:
		if len(observed) == 0 {
			return safeAvailable, false
		}
		merged, _ := filterMerged(dppsMergeBaseAndLive(safeAvailable, observed))
		return merged, false
	default:
		return safeAvailable, false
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
