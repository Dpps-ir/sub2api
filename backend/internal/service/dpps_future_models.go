package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"weak"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"golang.org/x/sync/singleflight"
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

type dppsCatalogEntry struct {
	resp            *OpenAIModelsResponse
	upstreamETag    string
	complete        bool
	responseSecrets []string
	expiresAt       time.Time
	staleUntil      time.Time
	order           uint64
	version         uint64
	fetchSeq        uint64
}

type dppsCatalogRefreshResult struct {
	entry *dppsCatalogEntry
	live  bool
}

type dppsCatalogCacheState uint8

const (
	dppsCatalogCacheMiss dppsCatalogCacheState = iota
	dppsCatalogCacheFresh
	dppsCatalogCacheStale
)

type dppsServiceCatalogCache struct {
	mu                      sync.Mutex
	id                      uint64
	entries                 map[string]dppsCatalogEntry
	keyVersion              map[string]uint64
	keyFetchSeq             map[string]uint64
	keyRejectedSeq          map[string]uint64
	accountRejectSeq        map[int64]uint64
	prunedRejectSeq         uint64
	maxAccountRejectEntries int
	inFlight                map[string]int
	nextOrder               uint64
	nextFetchSeq            uint64
	nowFn                   func() time.Time
	refresh                 singleflight.Group
}

func (c *dppsServiceCatalogCache) now() time.Time {
	if c == nil {
		return time.Now()
	}
	c.mu.Lock()
	fn := c.nowFn
	c.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return time.Now()
}

// DppsSetCatalogCacheNow overrides the per-service catalog cache clock (used in tests).
func (s *OpenAIGatewayService) DppsSetCatalogCacheNow(fn func() time.Time) {
	if s == nil {
		return
	}
	c := s.dppsCatalogCache()
	c.mu.Lock()
	c.nowFn = fn
	c.mu.Unlock()
}

// DppsCatalogProvenance binds per-account fetch sequence observations directly to
// the exact issuing per-service catalog cache instance.
type DppsCatalogProvenance struct {
	cache       *dppsServiceCatalogCache
	cacheKey    string
	accountSeqs map[int64]uint64
}

func (s *OpenAIGatewayService) dppsCurrentCatalogCache() *dppsServiceCatalogCache {
	if s == nil {
		return nil
	}
	wk := weak.Make(s)
	dppsCatalogCaches.mu.Lock()
	defer dppsCatalogCaches.mu.Unlock()
	return dppsCatalogCaches.bySvc[wk]
}

// DppsTestCatalogProvenance constructs provenance bound to the service's current
// catalog cache for unit/handler cache-seeding tests.
func (s *OpenAIGatewayService) DppsTestCatalogProvenance(accountID int64, seq uint64) DppsCatalogProvenance {
	if s == nil || accountID <= 0 || seq == 0 {
		return DppsCatalogProvenance{}
	}
	return DppsCatalogProvenance{
		cache:       s.dppsCatalogCache(),
		accountSeqs: map[int64]uint64{accountID: seq},
	}
}

// DppsSetCatalogCacheAccountRejectLimit overrides the account rejection-history cap (used in tests).
func (s *OpenAIGatewayService) DppsSetCatalogCacheAccountRejectLimit(limit int) {
	if s == nil {
		return
	}
	c := s.dppsCatalogCache()
	c.mu.Lock()
	c.maxAccountRejectEntries = limit
	c.mu.Unlock()
}

func dppsCatalogRejectedErr() error {
	return infraerrors.New(http.StatusServiceUnavailable, "OPENAI_CODEX_MODELS_UNAVAILABLE", "upstream OpenAI models catalog superseded by definitive rejection")
}

var dppsCatalogCaches = struct {
	mu      sync.Mutex
	bySvc   map[weak.Pointer[OpenAIGatewayService]]*dppsServiceCatalogCache
	seq     map[weak.Pointer[OpenAIGatewayService]]uint64
	nextSeq uint64
}{
	bySvc: make(map[weak.Pointer[OpenAIGatewayService]]*dppsServiceCatalogCache),
	seq:   make(map[weak.Pointer[OpenAIGatewayService]]uint64),
}

func (s *OpenAIGatewayService) dppsCatalogCache() *dppsServiceCatalogCache {
	if s == nil {
		return &dppsServiceCatalogCache{entries: make(map[string]dppsCatalogEntry)}
	}
	wk := weak.Make(s)
	dppsCatalogCaches.mu.Lock()
	defer dppsCatalogCaches.mu.Unlock()
	for k := range dppsCatalogCaches.bySvc {
		if k.Value() == nil {
			delete(dppsCatalogCaches.bySvc, k)
			delete(dppsCatalogCaches.seq, k)
		}
	}
	if c, ok := dppsCatalogCaches.bySvc[wk]; ok {
		return c
	}
	if len(dppsCatalogCaches.bySvc) >= 256 {
		var oldestKey weak.Pointer[OpenAIGatewayService]
		var oldestSeq uint64
		for k, seq := range dppsCatalogCaches.seq {
			if oldestKey == (weak.Pointer[OpenAIGatewayService]{}) || seq < oldestSeq {
				oldestKey = k
				oldestSeq = seq
			}
		}
		delete(dppsCatalogCaches.bySvc, oldestKey)
		delete(dppsCatalogCaches.seq, oldestKey)
	}
	dppsCatalogCaches.nextSeq++
	c := &dppsServiceCatalogCache{
		id:      dppsCatalogCaches.nextSeq,
		entries: make(map[string]dppsCatalogEntry),
	}
	dppsCatalogCaches.bySvc[wk] = c
	dppsCatalogCaches.seq[wk] = dppsCatalogCaches.nextSeq
	return c
}

func (c *dppsServiceCatalogCache) get(key string, now time.Time) (*dppsCatalogEntry, dppsCatalogCacheState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return nil, dppsCatalogCacheMiss
	}
	if !now.Before(entry.staleUntil) {
		delete(c.entries, key)
		return nil, dppsCatalogCacheMiss
	}
	copied := entry
	if now.Before(entry.expiresAt) {
		return &copied, dppsCatalogCacheFresh
	}
	return &copied, dppsCatalogCacheStale
}

func (c *dppsServiceCatalogCache) beginFetchSeq(key string) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextFetchSeq++
	if c.inFlight == nil {
		c.inFlight = make(map[string]int)
	}
	c.inFlight[key]++
	return c.nextFetchSeq
}

func (c *dppsServiceCatalogCache) endFetchSeq(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inFlight == nil {
		return
	}
	if n := c.inFlight[key] - 1; n > 0 {
		c.inFlight[key] = n
		return
	}
	delete(c.inFlight, key)
	if _, resident := c.entries[key]; !resident {
		delete(c.keyVersion, key)
		delete(c.keyFetchSeq, key)
		delete(c.keyRejectedSeq, key)
	}
}

func (c *dppsServiceCatalogCache) setLocked(key string, entry dppsCatalogEntry, now time.Time) dppsCatalogEntry {
	if c.entries == nil {
		c.entries = make(map[string]dppsCatalogEntry)
	}
	if c.keyVersion == nil {
		c.keyVersion = make(map[string]uint64)
	}
	if c.keyFetchSeq == nil {
		c.keyFetchSeq = make(map[string]uint64)
	}
	if _, exists := c.entries[key]; !exists && len(c.entries) >= openAIModelsCacheMaxEntries {
		oldestKey := ""
		var oldestOrder uint64
		for k, e := range c.entries {
			if !now.Before(e.staleUntil) {
				delete(c.entries, k)
				continue
			}
			if oldestKey == "" || e.order < oldestOrder {
				oldestKey = k
				oldestOrder = e.order
			}
		}
		if len(c.entries) >= openAIModelsCacheMaxEntries && oldestKey != "" {
			delete(c.entries, oldestKey)
		}
	}
	if entry.fetchSeq == 0 {
		c.nextFetchSeq++
		entry.fetchSeq = c.nextFetchSeq
	}
	c.nextOrder++
	entry.order = c.nextOrder
	entry.version = c.nextOrder
	entry.expiresAt = now.Add(openAIModelsCacheTTL)
	entry.staleUntil = now.Add(openAIModelsCacheStaleTTL)
	c.entries[key] = entry
	if len(c.keyVersion) > openAIModelsCacheMaxEntries*4 || len(c.keyFetchSeq) > openAIModelsCacheMaxEntries*4 || len(c.keyRejectedSeq) > openAIModelsCacheMaxEntries*4 {
		nextVersions := make(map[string]uint64, len(c.entries)+len(c.inFlight)+1)
		nextFetchSeqs := make(map[string]uint64, len(c.entries)+len(c.inFlight)+1)
		nextRejectedSeqs := make(map[string]uint64, len(c.entries)+len(c.inFlight)+1)
		for k, e := range c.entries {
			nextVersions[k] = e.version
			nextFetchSeqs[k] = e.fetchSeq
			if rseq := c.keyRejectedSeq[k]; rseq > 0 {
				nextRejectedSeqs[k] = rseq
			}
		}
		for k, inflight := range c.inFlight {
			if inflight <= 0 {
				continue
			}
			if _, ok := nextVersions[k]; !ok {
				if v, hadV := c.keyVersion[k]; hadV {
					nextVersions[k] = v
				}
			}
			if curSeq := nextFetchSeqs[k]; c.keyFetchSeq[k] > curSeq {
				nextFetchSeqs[k] = c.keyFetchSeq[k]
			}
			if curRej := nextRejectedSeqs[k]; c.keyRejectedSeq[k] > curRej {
				nextRejectedSeqs[k] = c.keyRejectedSeq[k]
			}
		}
		c.keyVersion = nextVersions
		c.keyFetchSeq = nextFetchSeqs
		c.keyRejectedSeq = nextRejectedSeqs
	}
	c.keyVersion[key] = entry.version
	if entry.fetchSeq > c.keyFetchSeq[key] {
		c.keyFetchSeq[key] = entry.fetchSeq
	}
	return entry
}

func (c *dppsServiceCatalogCache) set(key string, entry dppsCatalogEntry, now time.Time) {
	if entry.resp == nil || len(entry.resp.Body) > openAIModelsCacheBodyLimit {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setLocked(key, entry, now)
}

func (c *dppsServiceCatalogCache) recordAccountRejectLocked(accountID int64, fetchSeq uint64) {
	if accountID <= 0 || fetchSeq == 0 {
		return
	}
	if c.accountRejectSeq == nil {
		c.accountRejectSeq = make(map[int64]uint64)
	}
	if fetchSeq > c.accountRejectSeq[accountID] {
		c.accountRejectSeq[accountID] = fetchSeq
	}
	limit := c.maxAccountRejectEntries
	if limit <= 0 {
		limit = openAIModelsCacheMaxEntries * 16
	}
	if len(c.accountRejectSeq) <= limit {
		return
	}
	type pair struct {
		id  int64
		seq uint64
	}
	all := make([]pair, 0, len(c.accountRejectSeq))
	for id, seq := range c.accountRejectSeq {
		all = append(all, pair{id: id, seq: seq})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].seq != all[j].seq {
			return all[i].seq < all[j].seq
		}
		return all[i].id < all[j].id
	})
	drop := len(all) - limit/2
	if drop < 1 {
		drop = 1
	}
	for i := 0; i < drop; i++ {
		if all[i].seq > c.prunedRejectSeq {
			c.prunedRejectSeq = all[i].seq
		}
		delete(c.accountRejectSeq, all[i].id)
	}
}

func (c *dppsServiceCatalogCache) setIfNotSuperseded(key string, fetchSeq uint64, entry dppsCatalogEntry, now time.Time) (*dppsCatalogEntry, bool, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.entries[key]; ok && cur.fetchSeq > fetchSeq {
		copied := cur
		return &copied, false, false
	}
	if c.keyRejectedSeq != nil && c.keyRejectedSeq[key] > fetchSeq {
		return nil, false, true
	}
	if c.keyFetchSeq != nil && c.keyFetchSeq[key] > fetchSeq {
		entry.fetchSeq = fetchSeq
		copied := entry
		return &copied, false, false
	}
	if entry.resp == nil || len(entry.resp.Body) > openAIModelsCacheBodyLimit {
		if c.keyFetchSeq == nil {
			c.keyFetchSeq = make(map[string]uint64)
		}
		if fetchSeq > c.keyFetchSeq[key] {
			c.keyFetchSeq[key] = fetchSeq
		}
		delete(c.entries, key)
		entry.fetchSeq = fetchSeq
		copied := entry
		return &copied, true, false
	}
	entry.fetchSeq = fetchSeq
	stored := c.setLocked(key, entry, now)
	return &stored, true, false
}

func (c *dppsServiceCatalogCache) renewIfVersion(key string, prevVersion, fetchSeq uint64, fallback dppsCatalogEntry, now time.Time) (*dppsCatalogEntry, bool, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[string]dppsCatalogEntry)
	}
	cur, ok := c.entries[key]
	if !ok {
		if c.keyRejectedSeq != nil && (c.keyRejectedSeq[key] > fetchSeq || c.keyRejectedSeq[key] > fallback.fetchSeq) {
			return nil, false, true
		}
		copied := fallback
		return &copied, false, false
	}
	if cur.version != prevVersion || cur.fetchSeq > fetchSeq {
		copied := cur
		return &copied, false, false
	}
	if fetchSeq > cur.fetchSeq {
		cur.fetchSeq = fetchSeq
	}
	if c.keyFetchSeq == nil {
		c.keyFetchSeq = make(map[string]uint64)
	}
	if cur.fetchSeq > c.keyFetchSeq[key] {
		c.keyFetchSeq[key] = cur.fetchSeq
	}
	c.nextOrder++
	cur.order = c.nextOrder
	cur.expiresAt = now.Add(openAIModelsCacheTTL)
	cur.staleUntil = now.Add(openAIModelsCacheStaleTTL)
	c.entries[key] = cur
	copied := cur
	return &copied, true, false
}

func (c *dppsServiceCatalogCache) invalidateIfNotSuperseded(key string, accountID, credAccountID int64, fetchSeq uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.recordAccountRejectLocked(accountID, fetchSeq)
	if credAccountID > 0 && credAccountID != accountID {
		c.recordAccountRejectLocked(credAccountID, fetchSeq)
	}
	if c.keyRejectedSeq == nil {
		c.keyRejectedSeq = make(map[string]uint64)
	}
	if fetchSeq > c.keyRejectedSeq[key] {
		c.keyRejectedSeq[key] = fetchSeq
	}
	if cur, ok := c.entries[key]; ok && cur.fetchSeq > fetchSeq {
		return
	}
	if c.keyFetchSeq != nil && c.keyFetchSeq[key] > fetchSeq {
		return
	}
	if c.keyFetchSeq == nil {
		c.keyFetchSeq = make(map[string]uint64)
	}
	if fetchSeq > c.keyFetchSeq[key] {
		c.keyFetchSeq[key] = fetchSeq
	}
	delete(c.entries, key)
}

func (c *dppsServiceCatalogCache) anyAccountRejectedAfterLocked(accountFetchSeqs map[int64]uint64) bool {
	if c == nil || len(accountFetchSeqs) == 0 || (len(c.accountRejectSeq) == 0 && c.prunedRejectSeq == 0) {
		return false
	}
	for accID, entrySeq := range accountFetchSeqs {
		if c.prunedRejectSeq > entrySeq {
			return true
		}
		if rejSeq := c.accountRejectSeq[accID]; rejSeq > entrySeq {
			return true
		}
	}
	return false
}

func (c *dppsServiceCatalogCache) anyAccountRejectedAfter(accountFetchSeqs map[int64]uint64) bool {
	if c == nil || len(accountFetchSeqs) == 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.anyAccountRejectedAfterLocked(accountFetchSeqs)
}

// DppsIsCatalogProvenanceInvalidated atomically verifies across one locked cache
// snapshot that every provenance entry came from s's active catalog cache instance
// (not evicted/replaced) and that none of its accounts were definitively rejected.
func (s *OpenAIGatewayService) DppsIsCatalogProvenanceInvalidated(provs []DppsCatalogProvenance) bool {
	if s == nil || len(provs) == 0 {
		return true
	}
	curCache := s.dppsCurrentCatalogCache()
	if curCache == nil {
		return true
	}
	curCache.mu.Lock()
	invalidated := false
	for _, p := range provs {
		if p.cache == nil || p.cache != curCache || len(p.accountSeqs) == 0 || curCache.anyAccountRejectedAfterLocked(p.accountSeqs) {
			invalidated = true
			break
		}
	}
	curCache.mu.Unlock()
	if invalidated {
		return true
	}
	return s.dppsCurrentCatalogCache() != curCache
}

// DppsInvalidateCatalogProvenance evicts matching cached per-account catalog
// entries from s's active cache without marking accounts as definitively rejected
// by upstream (so subsequent live calls re-fetch and clean recovery succeeds).
func (s *OpenAIGatewayService) DppsInvalidateCatalogProvenance(provs []DppsCatalogProvenance) {
	if s == nil || len(provs) == 0 {
		return
	}
	curCache := s.dppsCurrentCatalogCache()
	if curCache == nil {
		return
	}
	curCache.mu.Lock()
	defer curCache.mu.Unlock()
	for _, p := range provs {
		if p.cache != curCache || p.cacheKey == "" {
			continue
		}
		entry, ok := curCache.entries[p.cacheKey]
		if !ok {
			continue
		}
		var maxSeq uint64
		for _, seq := range p.accountSeqs {
			if seq > maxSeq {
				maxSeq = seq
			}
		}
		if maxSeq > 0 && entry.fetchSeq > maxSeq {
			continue
		}
		delete(curCache.entries, p.cacheKey)
		if curCache.inFlight[p.cacheKey] > 0 {
			curCache.nextFetchSeq++
			if curCache.keyFetchSeq == nil {
				curCache.keyFetchSeq = make(map[string]uint64)
			}
			curCache.keyFetchSeq[p.cacheKey] = curCache.nextFetchSeq
		} else {
			delete(curCache.keyVersion, p.cacheKey)
			delete(curCache.keyFetchSeq, p.cacheKey)
			delete(curCache.keyRejectedSeq, p.cacheKey)
		}
	}
}

// dppsFilterValidCatalogProvenances evaluates all contributor provenances against
// a single locked cache snapshot so shared credential owners are kept or excluded
// atomically together.
func (s *OpenAIGatewayService) dppsFilterValidCatalogProvenances(provs []DppsCatalogProvenance) []bool {
	keep := make([]bool, len(provs))
	if s == nil || len(provs) == 0 {
		return keep
	}
	curCache := s.dppsCurrentCatalogCache()
	if curCache == nil {
		return keep
	}
	curCache.mu.Lock()
	for i, p := range provs {
		keep[i] = p.cache != nil && p.cache == curCache && len(p.accountSeqs) > 0 && !curCache.anyAccountRejectedAfterLocked(p.accountSeqs)
	}
	curCache.mu.Unlock()
	if s.dppsCurrentCatalogCache() != curCache {
		clear(keep)
	}
	return keep
}

// DppsAnyAccountRejectedAfter reports whether any account in accountFetchSeqs
// experienced a definitive per-account rejection strictly newer than the cached
// fetch sequence recorded for that account (or whether older rejection history
// covering that fetch sequence was pruned).
func (s *OpenAIGatewayService) DppsAnyAccountRejectedAfter(accountFetchSeqs map[int64]uint64) bool {
	if s == nil || len(accountFetchSeqs) == 0 {
		return false
	}
	return s.dppsCatalogCache().anyAccountRejectedAfter(accountFetchSeqs)
}

func dppsIsRetryableOrCanceledManifestErr(err error) bool {
	return IsRetryableCodexModelsManifestError(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func (c *dppsServiceCatalogCache) refreshLive(ctx context.Context, cacheKey string, accountID, credAccountID int64, fetch func(ctx context.Context, ifNoneMatch string) (*dppsCatalogEntry, error)) (*dppsCatalogEntry, bool, error) {
	fetchSeq := c.beginFetchSeq(cacheKey)
	defer c.endFetchSeq(cacheKey)
	cached, state := c.get(cacheKey, c.now())
	ifNoneMatch := ""
	if state != dppsCatalogCacheMiss && cached != nil && cached.resp != nil && !cached.resp.NotModified {
		ifNoneMatch = cached.upstreamETag
	}
	fetchCtx, cancel := context.WithTimeout(ctx, codexModelsManifestRequestTimeout)
	defer cancel()
	entry, err := fetch(fetchCtx, ifNoneMatch)
	if err != nil {
		if !dppsIsRetryableOrCanceledManifestErr(err) {
			c.invalidateIfNotSuperseded(cacheKey, accountID, credAccountID, fetchSeq)
		}
		return nil, false, err
	}
	if entry == nil || entry.resp == nil {
		return nil, false, infraerrors.New(http.StatusBadGateway, "OPENAI_CODEX_MODELS_REQUEST_FAILED", "empty upstream OpenAI models response")
	}
	if entry.resp.NotModified {
		if ifNoneMatch == "" || cached == nil || cached.resp == nil || cached.resp.NotModified {
			return nil, false, invalidOpenAIModelsList(fmt.Errorf("upstream returned 304 without a validated cached catalog"))
		}
		renewed, ok, rejected := c.renewIfVersion(cacheKey, cached.version, fetchSeq, *cached, c.now())
		if rejected {
			return nil, false, dppsCatalogRejectedErr()
		}
		return renewed, ok, nil
	}
	finalEntry, wrote, rejected := c.setIfNotSuperseded(cacheKey, fetchSeq, *entry, c.now())
	if rejected {
		return nil, false, dppsCatalogRejectedErr()
	}
	return finalEntry, wrote, nil
}

func (c *dppsServiceCatalogCache) refreshAsync(cacheKey string, accountID, credAccountID int64, fetch func(ctx context.Context, ifNoneMatch string) (*dppsCatalogEntry, error)) <-chan singleflight.Result {
	return c.refresh.DoChan(cacheKey, func() (any, error) {
		fetchSeq := c.beginFetchSeq(cacheKey)
		defer c.endFetchSeq(cacheKey)
		cached, state := c.get(cacheKey, c.now())
		if state == dppsCatalogCacheFresh && cached != nil {
			copied := *cached
			return dppsCatalogRefreshResult{entry: &copied, live: false}, nil
		}
		bgCtx, cancel := context.WithTimeout(context.Background(), codexModelsManifestRequestTimeout)
		defer cancel()
		ifNoneMatch := ""
		if cached != nil && cached.resp != nil && !cached.resp.NotModified {
			ifNoneMatch = cached.upstreamETag
		}
		entry, err := fetch(bgCtx, ifNoneMatch)
		if err != nil {
			if !dppsIsRetryableOrCanceledManifestErr(err) {
				c.invalidateIfNotSuperseded(cacheKey, accountID, credAccountID, fetchSeq)
			}
			return nil, err
		}
		if entry == nil || entry.resp == nil {
			return nil, infraerrors.New(http.StatusBadGateway, "OPENAI_CODEX_MODELS_REQUEST_FAILED", "empty upstream OpenAI models response")
		}
		if entry.resp.NotModified {
			if ifNoneMatch == "" || cached == nil || cached.resp == nil || cached.resp.NotModified {
				return nil, invalidOpenAIModelsList(fmt.Errorf("upstream returned 304 without a validated cached catalog"))
			}
			renewed, ok, rejected := c.renewIfVersion(cacheKey, cached.version, fetchSeq, *cached, c.now())
			if rejected {
				return nil, dppsCatalogRejectedErr()
			}
			return dppsCatalogRefreshResult{entry: renewed, live: ok}, nil
		}
		finalEntry, wrote, rejected := c.setIfNotSuperseded(cacheKey, fetchSeq, *entry, c.now())
		if rejected {
			return nil, dppsCatalogRejectedErr()
		}
		return dppsCatalogRefreshResult{entry: finalEntry, live: wrote}, nil
	})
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
	resp, live, _, err := s.DppsFetchCodexModelsManifestWithCompleteness(ctx, account, clientVersion, ifNoneMatch, forceLive)
	return resp, live, err
}

// DppsFetchCodexModelsManifestWithCompleteness validates, filters, and caches the
// manifest using effective request credentials before entering any cache or
// returning, and reports whether every upstream entry survived intact.
func (s *OpenAIGatewayService) DppsFetchCodexModelsManifestWithCompleteness(ctx context.Context, account *Account, clientVersion, ifNoneMatch string, forceLive bool) (*OpenAIModelsResponse, bool, bool, error) {
	resp, live, complete, _, err := s.DppsFetchCodexModelsManifestWithSeq(ctx, account, clientVersion, ifNoneMatch, forceLive)
	return resp, live, complete, err
}

// DppsFetchCodexModelsManifestWithSeq behaves like DppsFetchCodexModelsManifestWithCompleteness
// and also returns the catalog cache fetchSeq of the contributing entry.
func (s *OpenAIGatewayService) DppsFetchCodexModelsManifestWithSeq(ctx context.Context, account *Account, clientVersion, ifNoneMatch string, forceLive bool) (*OpenAIModelsResponse, bool, bool, uint64, error) {
	resp, live, complete, prov, err := s.DppsFetchCodexModelsManifestWithProvenance(ctx, account, clientVersion, ifNoneMatch, forceLive)
	if err != nil {
		return nil, false, false, 0, err
	}
	var seq uint64
	if account != nil {
		seq = prov.accountSeqs[account.ID]
	}
	return resp, live, complete, seq, nil
}

// DppsFetchCodexModelsManifestWithProvenance behaves like DppsFetchCodexModelsManifestWithCompleteness
// and also returns catalog cache provenance binding the issuing cache instance with both
// the requested account ID and resolved credential-owner account ID.
func (s *OpenAIGatewayService) DppsFetchCodexModelsManifestWithProvenance(ctx context.Context, account *Account, clientVersion, ifNoneMatch string, forceLive bool) (*OpenAIModelsResponse, bool, bool, DppsCatalogProvenance, error) {
	resp, live, complete, prov, _, err := s.DppsFetchCodexModelsManifestWithSecrets(ctx, account, clientVersion, ifNoneMatch, forceLive)
	return resp, live, complete, prov, err
}

// DppsFetchCodexModelsManifestWithSecrets behaves like DppsFetchCodexModelsManifestWithProvenance
// and also returns sanitized secrets extracted from the upstream catalog payload (fresh or cached).
func (s *OpenAIGatewayService) DppsFetchCodexModelsManifestWithSecrets(ctx context.Context, account *Account, clientVersion, ifNoneMatch string, forceLive bool) (*OpenAIModelsResponse, bool, bool, DppsCatalogProvenance, []string, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, false, DppsCatalogProvenance{}, nil, err
	}
	if account == nil {
		return nil, false, false, DppsCatalogProvenance{}, nil, infraerrors.New(http.StatusInternalServerError, "OPENAI_CODEX_MODELS_ACCOUNT_REQUIRED", "account is required")
	}
	credAccount, err := resolveCredentialAccount(ctx, s.accountRepo, account)
	if err != nil {
		return nil, false, false, DppsCatalogProvenance{}, nil, infraerrors.Newf(http.StatusInternalServerError, "OPENAI_CODEX_MODELS_CREDENTIALS_FAILED", "resolve credential account: %v", err)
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
			return nil, false, false, DppsCatalogProvenance{}, nil, infraerrors.New(http.StatusBadGateway, "OPENAI_CODEX_MODELS_TOKEN_MISSING", "account has no Codex backend access token")
		}
	case credAccount.IsOpenAIApiKey():
		baseURL := strings.TrimSpace(credAccount.GetOpenAIBaseURL())
		authToken = strings.TrimSpace(credAccount.GetOpenAIApiKey())
		if authToken == "" {
			return nil, false, false, DppsCatalogProvenance{}, nil, infraerrors.New(http.StatusBadGateway, "OPENAI_CODEX_MODELS_API_KEY_MISSING", "account has no API key for the Codex models upstream")
		}
		normalizedBaseURL, validateErr := s.validateUpstreamBaseURL(baseURL)
		if validateErr != nil {
			return nil, false, false, DppsCatalogProvenance{}, nil, infraerrors.Newf(http.StatusBadGateway, "OPENAI_CODEX_MODELS_API_KEY_UPSTREAM_INVALID", "invalid Codex models upstream base URL: %v", validateErr)
		}
		requestEndpoint = normalizedBaseURL
		useAPIKeyUpstream = true
		appendModelsPath = true
	default:
		return nil, false, false, DppsCatalogProvenance{}, nil, infraerrors.Newf(http.StatusBadGateway, "OPENAI_CODEX_MODELS_ACCOUNT_TYPE_UNSUPPORTED", "account type %q cannot fetch the Codex models manifest", credAccount.Type)
	}

	requestURL, err := buildCodexModelsManifestURL(requestEndpoint, appendModelsPath, clientVersion)
	if err != nil {
		if useAPIKeyUpstream {
			return nil, false, false, DppsCatalogProvenance{}, nil, infraerrors.Newf(http.StatusBadGateway, "OPENAI_CODEX_MODELS_API_KEY_UPSTREAM_INVALID", "invalid Codex models upstream base URL: %v", err)
		}
		return nil, false, false, DppsCatalogProvenance{}, nil, infraerrors.Newf(http.StatusInternalServerError, "OPENAI_CODEX_MODELS_REQUEST_FAILED", "parse codex models request URL: %v", err)
	}

	headers := make(http.Header)
	if useAPIKeyUpstream {
		headers.Set("Authorization", "Bearer "+authToken)
		credAccount.ApplyHeaderOverrides(headers)
	} else {
		authHeaders, authErr := s.buildOpenAIAuthenticationHeaders(ctx, credAccount, authToken)
		if authErr != nil {
			return nil, false, false, DppsCatalogProvenance{}, nil, infraerrors.Newf(http.StatusBadGateway, "OPENAI_CODEX_MODELS_AUTH_FAILED", "build Codex models authentication: %v", authErr)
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

	fetch := func(fetchCtx context.Context, innerIfNoneMatch string) (*dppsCatalogEntry, error) {
		effectiveSecrets := DppsEffectiveAuthSecrets(account, credAccount, authToken, request.headers)
		var manifest *OpenAIModelsResponse
		var fetchErr error
		if useAPIKeyUpstream {
			manifest, fetchErr = s.fetchCodexModelsManifestUpstreamForRequest(request)(fetchCtx, innerIfNoneMatch)
		} else {
			manifest, fetchErr = s.fetchCodexModelsManifestUpstream(fetchCtx, request, innerIfNoneMatch)
			if credAccount.IsOpenAIAgentIdentity() && isAgentIdentityTaskInvalidCodexModelsError(fetchErr) {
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
				effectiveSecrets = DppsEffectiveAuthSecrets(account, credAccount, "", request.headers)
				manifest, fetchErr = s.fetchCodexModelsManifestUpstream(fetchCtx, request, innerIfNoneMatch)
			} else {
				s.handleCodexModelsManifestAccountAuthError(fetchCtx, account, credAccount, fetchErr)
			}
		}
		if fetchErr != nil {
			return nil, fetchErr
		}
		if manifest == nil {
			return nil, infraerrors.New(http.StatusBadGateway, "OPENAI_CODEX_MODELS_REQUEST_FAILED", "empty upstream OpenAI models response")
		}
		if manifest.NotModified {
			return &dppsCatalogEntry{resp: &OpenAIModelsResponse{NotModified: true}}, nil
		}
		origUpstreamETag := manifest.upstreamETag
		rawManifestBody := manifest.Body
		srcComplete := true
		var entryRespSecrets []string
		if len(manifest.upstreamSourceBody) > 0 {
			if manifest.convertedFromOpenAIModelList {
				srcSanitized, srcSecrets, sc, serr := dppsSanitizeOpenAIModelsBodyWithSecrets(manifest.upstreamSourceBody, false, effectiveSecrets)
				if serr != nil {
					return nil, invalidOpenAIModelsList(serr)
				}
				entryRespSecrets = dppsMergeUniqueSecretSlices(entryRespSecrets, srcSecrets)
				srcComplete = sc && dppsIsStrictCompleteOpenAIListBody(manifest.upstreamSourceBody, false)
				if !sc {
					rebuilt := convertOpenAIModelListToCodexManifestForAccount(srcSanitized, credAccount)
					var merr error
					rebuilt, merr = completeAPIKeyCodexModelsManifestMetadata(rebuilt, false, credAccount)
					if merr != nil {
						return nil, invalidOpenAIModelsList(merr)
					}
					rebuilt, merr = adjustAPIKeyCodexModelsManifest(rebuilt, credAccount)
					if merr != nil {
						return nil, invalidOpenAIModelsList(merr)
					}
					rawManifestBody = rebuilt
				}
			} else if !dppsIsStrictCompleteOpenAIListBody(manifest.upstreamSourceBody, true) {
				srcComplete = false
			}
		}
		sanitizedBody, manSecrets, complete, serr := dppsSanitizeOpenAIModelsBodyWithSecrets(rawManifestBody, true, effectiveSecrets)
		if serr != nil {
			return nil, invalidOpenAIModelsList(serr)
		}
		entryRespSecrets = dppsMergeUniqueSecretSlices(entryRespSecrets, manSecrets)
		if !srcComplete || !dppsIsStrictCompleteOpenAIListBody(rawManifestBody, true) {
			complete = false
		}
		cleanResp := &OpenAIModelsResponse{
			Body:         sanitizedBody,
			ETag:         codexModelsManifestBodyETag(sanitizedBody),
			upstreamETag: origUpstreamETag,
		}
		return &dppsCatalogEntry{
			resp:            cleanResp,
			upstreamETag:    origUpstreamETag,
			complete:        complete,
			responseSecrets: entryRespSecrets,
		}, nil
	}

	cacheKey := buildOpenAIModelsCacheKey(request)
	cache := s.dppsCatalogCache()
	mkProv := func(fetchSeq uint64) DppsCatalogProvenance {
		seqs := make(map[int64]uint64, 2)
		if fetchSeq > 0 {
			if account.ID > 0 {
				seqs[account.ID] = fetchSeq
			}
			if credAccount != nil && credAccount.ID > 0 {
				seqs[credAccount.ID] = fetchSeq
			}
		}
		return DppsCatalogProvenance{
			cache:       cache,
			cacheKey:    cacheKey,
			accountSeqs: seqs,
		}
	}
	if forceLive {
		entry, live, ferr := cache.refreshLive(ctx, cacheKey, request.accountID, request.credentialAccountID, fetch)
		if ferr != nil {
			return nil, false, false, DppsCatalogProvenance{}, nil, ferr
		}
		return openAIModelsResponseForClient(entry.resp, ifNoneMatch), live, entry.complete, mkProv(entry.fetchSeq), append([]string(nil), entry.responseSecrets...), nil
	}
	cached, state := cache.get(cacheKey, cache.now())
	if state == dppsCatalogCacheFresh && cached != nil {
		return openAIModelsResponseForClient(cached.resp, ifNoneMatch), false, cached.complete, mkProv(cached.fetchSeq), append([]string(nil), cached.responseSecrets...), nil
	}
	resultCh := cache.refreshAsync(cacheKey, request.accountID, request.credentialAccountID, fetch)
	if state == dppsCatalogCacheStale && cached != nil {
		return openAIModelsResponseForClient(cached.resp, ifNoneMatch), false, cached.complete, mkProv(cached.fetchSeq), append([]string(nil), cached.responseSecrets...), nil
	}
	select {
	case <-ctx.Done():
		return nil, false, false, DppsCatalogProvenance{}, nil, ctx.Err()
	case result := <-resultCh:
		if result.Err != nil {
			return nil, false, false, DppsCatalogProvenance{}, nil, result.Err
		}
		res, ok := result.Val.(dppsCatalogRefreshResult)
		if !ok || res.entry == nil || res.entry.resp == nil {
			return nil, false, false, DppsCatalogProvenance{}, nil, infraerrors.New(http.StatusInternalServerError, "OPENAI_CODEX_MODELS_REQUEST_FAILED", "invalid shared Codex models manifest result")
		}
		return openAIModelsResponseForClient(res.entry.resp, ifNoneMatch), res.live, res.entry.complete, mkProv(res.entry.fetchSeq), append([]string(nil), res.entry.responseSecrets...), nil
	}
}

var (
	dppsSafeModelSlugRE     = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}(?:\[[0-9]+[kKmM]\])?$`)
	dppsURLUserinfoRE       = regexp.MustCompile(`(?i)(?:[a-z][a-z0-9+.-]*:)?//[^\s/?#@]*@`)
	dppsCredShapeRE         = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(?:(?:bearer|basic|token|apikey|api_key|api-key)\s+[a-z0-9._~+/=-]{4,}|(?:bearer|basic|token|apikey|secret)\s*(?::|=)\s*\S+|(?:x-?api-?key|x-?auth-?token|x-?access-?token|api[_-]?key|access[_-]?token|auth[_-]?token|refresh[_-]?token|id[_-]?token|session[_-]?token|client[_-]?secret|secret[_-]?key|private[_-]?key|password|passwd|cookie|set-cookie|authorization|proxy-authorization)\s*(?::|=|\s+)\s*\S+|(?:sk-[a-z0-9_-]{8,}|sk_(?:live|test)_[a-z0-9_-]{8,}|nsin_[a-z0-9_-]{8,}|github_pat_[a-z0-9_]{8,}|gh[pousr]_[a-z0-9]{8,}|glpat-[a-z0-9_-]{8,}|xai-[a-z0-9_-]{8,}|xox[baprs]-[a-z0-9-]{8,}|akia[0-9a-z]{12,}|aiza[0-9a-z_-]{16,}|eyj[a-z0-9_-]{8,}\.[a-z0-9_-]{8,}\.[a-z0-9_-]{6,}))`)
	dppsG17ForbiddenModelRE = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(?:seats?|agy|yeta|noqte|liara|1xai|nsin|usdt|tether)(?:$|[^a-z0-9])|(?:^|[^a-z0-9])(?:arvan|upstream)|(?:^|[^a-z0-9])openai(?:[^/a-z0-9]|$)|figma|nobitex|avalai|metisai|gapgpt|impeccable|dpps[ _.-]?pool|dpps[ _.-]?plan[ _.-]|plus[ _.-]?(?:seat|account|plan)|chatgpt[ _.-]?plus|chat[ _.-]?gpt|sub[ _.-]?2[ _.-]?api|9[ _.-]?router|nine[ _.-]?router|open[ _.-]?router|lite[ _.-]?llm|anti[ _.-]?gravity|usdt_toman|toman_per_usdt|toman_per_usd|spread_bps|تتر|(?:^|[^a-z0-9])(?:af|ag|bm|br|brx|bzl|cbai|cbcn|cc|cl|cu|cx|dv|el|gc|gcli|gh|gpse|if|kc|kgw|kr|mm|mmf|mmg|oc|ocz|qd|qdcn|tr|uc|ws|zd)/[a-z0-9]+(?:[.-][a-z0-9]+)+`)
)

func dppsLooksLikeCredentialString(s string) bool {
	return dppsURLUserinfoRE.MatchString(s) || dppsCredShapeRE.MatchString(s)
}

// DppsIsSafeModelID validates an upstream or served model identifier, rejecting
// whitespace, URLs/userinfo/queries/fragments, credential patterns, and runtime
// G-17 internal terms while allowing valid vendor/model and model:variant IDs.
func DppsIsSafeModelID(raw string) bool {
	if raw == "" || strings.IndexFunc(raw, unicode.IsSpace) >= 0 {
		return false
	}
	low := strings.ToLower(raw)
	if strings.Contains(raw, "://") ||
		strings.Contains(raw, "//") ||
		strings.ContainsAny(raw, "@?#") ||
		strings.HasPrefix(low, "http:") ||
		strings.HasPrefix(low, "https:") {
		return false
	}
	if !dppsSafeModelSlugRE.MatchString(raw) {
		return false
	}
	if dppsCredShapeRE.MatchString(raw) || dppsG17ForbiddenModelRE.MatchString(raw) {
		return false
	}
	return true
}

func dppsAppendUniqueSecret(out []string, seen map[string]struct{}, raw string) []string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return out
	}
	if _, ok := seen[s]; ok {
		return out
	}
	seen[s] = struct{}{}
	return append(out, s)
}

func dppsAppendHeaderToken(out []string, seen map[string]struct{}, raw string) []string {
	s := strings.TrimSpace(raw)
	out = dppsAppendUniqueSecret(out, seen, s)
	unq := strings.TrimSpace(strings.Trim(s, `"'`))
	if unq != s {
		out = dppsAppendUniqueSecret(out, seen, unq)
	}
	return out
}

func dppsExtractHeaderSecretValues(out []string, seen map[string]struct{}, rawVal string) []string {
	val := strings.TrimSpace(rawVal)
	out = dppsAppendHeaderToken(out, seen, val)
	low := strings.ToLower(val)
	switch {
	case strings.HasPrefix(low, "bearer "):
		out = dppsAppendHeaderToken(out, seen, val[7:])
	case strings.HasPrefix(low, "basic "):
		tok := strings.TrimSpace(val[6:])
		out = dppsAppendHeaderToken(out, seen, tok)
		if dec, err := base64.StdEncoding.DecodeString(tok); err == nil {
			if user, pass, ok := strings.Cut(string(dec), ":"); ok {
				out = dppsAppendHeaderToken(out, seen, user)
				out = dppsAppendHeaderToken(out, seen, pass)
			}
		}
	}
	for _, seg := range strings.FieldsFunc(val, func(r rune) bool {
		return r == ';' || r == ',' || unicode.IsSpace(r)
	}) {
		p := strings.TrimSpace(seg)
		lp := strings.ToLower(strings.Trim(p, `"'`))
		switch lp {
		case "bearer", "basic", "token", "apikey", "api_key", "oauth", "digest":
			continue
		}
		out = dppsAppendHeaderToken(out, seen, p)
		if _, cv, ok := strings.Cut(p, "="); ok {
			out = dppsAppendHeaderToken(out, seen, cv)
		}
		if _, cv, ok := strings.Cut(p, ":"); ok {
			out = dppsAppendHeaderToken(out, seen, cv)
		}
	}
	return out
}

func dppsIsStandardNonSecretHeader(name string) bool {
	switch http.CanonicalHeaderKey(name) {
	case "Accept", "Accept-Encoding", "Accept-Language", "Content-Type", "Content-Length",
		"User-Agent", "Originator", "Version", "If-None-Match", "Cache-Control", "Connection", "Host":
		return true
	default:
		return false
	}
}

// DppsEffectiveAuthSecrets returns every unique non-empty sensitive token or header
// value associated with the scheduling account, resolved credential account,
// explicit auth token, and outbound authentication headers (including custom
// ApplyHeaderOverrides headers and individual cookie values). Values shorter
// than 4 bytes are retained so exact-match ID filters can drop verbatim leaks.
func DppsEffectiveAuthSecrets(account, credAccount *Account, authToken string, headers http.Header) []string {
	var out []string
	seen := make(map[string]struct{})
	for _, s := range DppsAccountCredentialSecrets(account) {
		out = dppsAppendUniqueSecret(out, seen, s)
	}
	for _, s := range DppsAccountCredentialSecrets(credAccount) {
		out = dppsAppendUniqueSecret(out, seen, s)
	}
	out = dppsAppendUniqueSecret(out, seen, authToken)
	for hdr, vals := range headers {
		if dppsIsStandardNonSecretHeader(hdr) {
			continue
		}
		for _, rawVal := range vals {
			out = dppsExtractHeaderSecretValues(out, seen, rawVal)
		}
	}
	return out
}

func dppsDecodeStrictJSONValue(dec *json.Decoder, firstTok json.Token) (any, error) {
	if delim, ok := firstTok.(json.Delim); ok {
		switch delim {
		case '{':
			obj := make(map[string]any)
			seen := make(map[string]struct{})
			for dec.More() {
				kt, err := dec.Token()
				if err != nil {
					return nil, err
				}
				k, ok := kt.(string)
				if !ok {
					return nil, errors.New("expected JSON object string key")
				}
				if _, dup := seen[k]; dup {
					return nil, errors.New("duplicate nested JSON object key")
				}
				seen[k] = struct{}{}
				vt, err := dec.Token()
				if err != nil {
					return nil, err
				}
				val, err := dppsDecodeStrictJSONValue(dec, vt)
				if err != nil {
					return nil, err
				}
				obj[k] = val
			}
			end, err := dec.Token()
			if err != nil {
				return nil, err
			}
			if ed, ok := end.(json.Delim); !ok || ed != '}' {
				return nil, errors.New("expected closing JSON brace")
			}
			return obj, nil
		case '[':
			arr := make([]any, 0)
			for dec.More() {
				et, err := dec.Token()
				if err != nil {
					return nil, err
				}
				elem, err := dppsDecodeStrictJSONValue(dec, et)
				if err != nil {
					return nil, err
				}
				arr = append(arr, elem)
			}
			end, err := dec.Token()
			if err != nil {
				return nil, err
			}
			if ed, ok := end.(json.Delim); !ok || ed != ']' {
				return nil, errors.New("expected closing JSON bracket")
			}
			return arr, nil
		default:
			return nil, errors.New("unexpected JSON delimiter")
		}
	}
	return firstTok, nil
}

func dppsDecodeStrictJSONPayload(raw json.RawMessage) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	v, err := dppsDecodeStrictJSONValue(dec, tok)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("unexpected trailing JSON token")
	}
	return v, nil
}

var dppsSensitiveJSONFieldNameRE = regexp.MustCompile(`(?i)^(?:x[_-]?)?(?:tokens?|jwts?|bearers?|apikeys?|(?:api|jwt|access|refresh|id|auth|session|bearer|csrf|oauth)[_-]?tokens?|(?:api|secret|private|signing|encryption|master)[_-]?keys?|(?:client|webhook|shared)[_-]?secrets?|secrets?|passwords?|passwds?|pwds?|credentials?|authorization|proxy[_-]?authorization|cookies?|set[_-]?cookies?|headers?|custom[_-]?headers?|header[_-]?overrides?)$`)

func dppsIsSensitiveJSONFieldName(k string) bool {
	lk := strings.ToLower(strings.TrimSpace(k))
	if lk == "" {
		return false
	}
	if lk == "chatgpt_account_id" || lk == "chatgpt-account-id" {
		return true
	}
	if dppsSensitiveJSONFieldNameRE.MatchString(lk) {
		return true
	}
	if (strings.HasSuffix(lk, "_token") || strings.HasSuffix(lk, "-token")) &&
		!strings.HasSuffix(lk, "_per_token") && !strings.HasSuffix(lk, "-per-token") {
		return true
	}
	for _, suf := range []string{
		"_api_tokens", "-api-tokens", "_jwt_tokens", "-jwt-tokens",
		"_auth_tokens", "-auth-tokens", "_access_tokens", "-access-tokens",
		"_refresh_tokens", "-refresh-tokens", "_id_tokens", "-id-tokens",
		"_session_tokens", "-session-tokens", "_bearer_tokens", "-bearer-tokens",
		"_oauth_tokens", "-oauth-tokens", "_csrf_tokens", "-csrf-tokens",
		"_jwt", "-jwt", "_jwts", "-jwts",
		"_bearer", "-bearer", "_bearers", "-bearers",
		"_apikey", "-apikey", "_apikeys", "-apikeys",
		"_secret", "-secret", "_secrets", "-secrets",
		"_password", "-password", "_passwords", "-passwords",
		"_passwd", "-passwd", "_passwds", "-passwds",
		"_api_key", "-api-key", "_api_keys", "-api-keys",
		"_private_key", "-private-key", "_private_keys", "-private-keys",
		"_secret_key", "-secret-key", "_secret_keys", "-secret-keys",
		"_signing_key", "-signing-key", "_signing_keys", "-signing-keys",
		"_encryption_key", "-encryption-key", "_encryption_keys", "-encryption-keys",
		"_master_key", "-master-key", "_master_keys", "-master-keys",
		"_client_secret", "-client-secret", "_client_secrets", "-client-secrets",
		"_webhook_secret", "-webhook-secret", "_webhook_secrets", "-webhook-secrets",
		"_shared_secret", "-shared-secret", "_shared_secrets", "-shared-secrets",
		"_credential", "-credential", "_credentials", "-credentials",
		"_cookie", "-cookie", "_cookies", "-cookies",
	} {
		if strings.HasSuffix(lk, suf) {
			return true
		}
	}
	return false
}

func dppsCanonicalJSONNumberStrings(raw string) ([]string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > 4096 {
		return nil, false
	}
	cands := []string{s}
	addCand := func(v string) {
		for _, existing := range cands {
			if existing == v {
				return
			}
		}
		cands = append(cands, v)
	}
	neg := false
	if s[0] == '-' {
		neg = true
		s = s[1:]
	}
	if s == "" || s[0] == '+' {
		return cands, false
	}
	mant := s
	expStr := ""
	hasExp := false
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		hasExp = true
		mant = s[:i]
		expStr = s[i+1:]
	}
	intPart, fracPart := mant, ""
	hasDot := false
	if dot := strings.IndexByte(mant, '.'); dot >= 0 {
		hasDot = true
		intPart = mant[:dot]
		fracPart = mant[dot+1:]
	}
	isDigits := func(v string) bool {
		for i := 0; i < len(v); i++ {
			if v[i] < '0' || v[i] > '9' {
				return false
			}
		}
		return true
	}
	if intPart == "" || !isDigits(intPart) || (len(intPart) > 1 && intPart[0] == '0') {
		return cands, false
	}
	if hasDot && (fracPart == "" || !isDigits(fracPart)) {
		return cands, false
	}
	exp := 0
	if hasExp {
		if expStr == "" {
			return cands, false
		}
		eBody := expStr
		if eBody[0] == '+' || eBody[0] == '-' {
			eBody = eBody[1:]
		}
		if eBody == "" || !isDigits(eBody) {
			return cands, false
		}
		v, err := strconv.Atoi(expStr)
		if err != nil || v < -4352 || v > 4352 {
			return cands, false
		}
		exp = v
	}
	scale := len(fracPart) - exp
	if scale < 0 {
		scale = 0
	}
	if scale > 256 {
		return cands, false
	}
	digits := intPart + fracPart
	lead := len(digits) - len(strings.TrimLeft(digits, "0"))
	nz := strings.TrimRight(digits[lead:], "0")
	if nz == "" {
		if exp < -256 || exp > 256 {
			return cands, false
		}
		if neg {
			addCand("-0")
		}
		addCand("0")
		if scale > 0 {
			zs := "0." + strings.Repeat("0", scale)
			addCand(zs)
			if neg {
				addCand("-" + zs)
			}
		}
		return cands, true
	}
	if len(nz) > 256 {
		return cands, false
	}
	pos := len(intPart) - lead + exp
	if pos < -256 || pos > 256 {
		return cands, false
	}
	var dec string
	if pos <= 0 {
		dec = "0." + strings.Repeat("0", -pos) + nz
	} else if pos >= len(nz) {
		dec = nz + strings.Repeat("0", pos-len(nz))
	} else {
		dec = nz[:pos] + "." + nz[pos:]
	}
	scaledDec := dec
	if scale > 0 {
		if dot := strings.IndexByte(scaledDec, '.'); dot >= 0 {
			if fracLen := len(scaledDec) - (dot + 1); scale > fracLen {
				scaledDec += strings.Repeat("0", scale-fracLen)
			}
		} else {
			scaledDec += "." + strings.Repeat("0", scale)
		}
	}
	if neg && dec != "0" {
		dec = "-" + dec
		scaledDec = "-" + scaledDec
	}
	addCand(dec)
	addCand(scaledDec)
	return cands, true
}

func dppsNumberContainsAnySecret(num json.Number, secrets []string) bool {
	cands, ok := dppsCanonicalJSONNumberStrings(num.String())
	if !ok {
		return true
	}
	for _, cand := range cands {
		if DppsIDContainsAnySecret(cand, secrets) {
			return true
		}
	}
	return false
}

func dppsSanitizeJSONValue(v any, idField string, isRootItem bool, secrets []string) (any, bool) {
	switch tv := v.(type) {
	case string:
		if DppsIDContainsAnySecret(tv, secrets) || dppsLooksLikeCredentialString(tv) {
			return nil, true
		}
		return tv, false
	case json.Number:
		if dppsNumberContainsAnySecret(tv, secrets) {
			return nil, true
		}
		return tv, false
	case []any:
		out := make([]any, 0, len(tv))
		scrubbed := false
		for _, elem := range tv {
			cleaned, elemScrubbed := dppsSanitizeJSONValue(elem, "", false, secrets)
			if elemScrubbed {
				scrubbed = true
				if cleaned == nil {
					continue
				}
			}
			out = append(out, cleaned)
		}
		return out, scrubbed
	case map[string]any:
		out := make(map[string]any, len(tv))
		scrubbed := false
		for k, mv := range tv {
			if isRootItem && k == idField {
				out[k] = mv
				continue
			}
			if dppsIsSensitiveJSONFieldName(k) || DppsIDContainsAnySecret(k, secrets) || dppsLooksLikeCredentialString(k) {
				if isRootItem && strings.EqualFold(k, "supported_reasoning_levels") {
					return nil, true
				}
				scrubbed = true
				continue
			}
			cleaned, fieldScrubbed := dppsSanitizeJSONValue(mv, "", false, secrets)
			if isRootItem && strings.EqualFold(k, "supported_reasoning_levels") {
				if fieldScrubbed {
					scrubbed = true
					out[k] = nil
				} else {
					out[k] = cleaned
				}
				continue
			}
			if fieldScrubbed {
				scrubbed = true
				if cleaned == nil {
					continue
				}
			}
			out[k] = cleaned
		}
		return out, scrubbed
	default:
		return v, false
	}
}

func dppsSanitizeRawJSONPayload(raw json.RawMessage, idField string, isRootItem bool, secrets []string) (json.RawMessage, bool, error) {
	parsed, err := dppsDecodeStrictJSONPayload(raw)
	if err != nil {
		return nil, false, err
	}
	cleaned, scrubbed := dppsSanitizeJSONValue(parsed, idField, isRootItem, secrets)
	if cleaned == nil {
		return nil, scrubbed, nil
	}
	rebuilt, err := json.Marshal(cleaned)
	if err != nil {
		return nil, false, err
	}
	return json.RawMessage(rebuilt), scrubbed, nil
}

func dppsFieldUsesHeaderSecrets(lk string, inHeaderMap bool) bool {
	return inHeaderMap ||
		strings.Contains(lk, "header") ||
		lk == "authorization" ||
		lk == "proxy-authorization" ||
		lk == "proxy_authorization" ||
		lk == "cookie" ||
		lk == "cookies" ||
		lk == "set-cookie" ||
		lk == "set_cookie" ||
		strings.HasSuffix(lk, "_cookie") ||
		strings.HasSuffix(lk, "-cookie") ||
		strings.HasSuffix(lk, "_cookies") ||
		strings.HasSuffix(lk, "-cookies")
}

func dppsMergeUniqueSecretSlices(slices ...[]string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, sl := range slices {
		for _, sec := range sl {
			out = dppsAppendUniqueSecret(out, seen, sec)
		}
	}
	return out
}

func dppsAppendSensitiveStringSecret(tv string, underSensitive, inHeaderMap bool, out []string, seen map[string]struct{}) []string {
	if inHeaderMap {
		return dppsExtractHeaderSecretValues(out, seen, tv)
	}
	if underSensitive {
		out = dppsAppendUniqueSecret(out, seen, tv)
		trimmed := strings.TrimSpace(tv)
		low := strings.ToLower(trimmed)
		switch {
		case strings.HasPrefix(low, "bearer "):
			out = dppsAppendUniqueSecret(out, seen, strings.TrimSpace(trimmed[7:]))
		case strings.HasPrefix(low, "basic "):
			tok := strings.TrimSpace(trimmed[6:])
			out = dppsAppendUniqueSecret(out, seen, tok)
			if dec, err := base64.StdEncoding.DecodeString(tok); err == nil {
				if user, pass, ok := strings.Cut(string(dec), ":"); ok {
					out = dppsAppendUniqueSecret(out, seen, user)
					out = dppsAppendUniqueSecret(out, seen, pass)
				}
			}
		}
	}
	return out
}

func dppsAppendSensitiveNumberSecret(rawNum string, underSensitive bool, out []string, seen map[string]struct{}) ([]string, error) {
	if !underSensitive {
		return out, nil
	}
	cands, ok := dppsCanonicalJSONNumberStrings(rawNum)
	if !ok {
		return out, errors.New("sensitive numeric value cannot be canonically normalized")
	}
	for _, cand := range cands {
		out = dppsAppendUniqueSecret(out, seen, cand)
	}
	return out, nil
}

func dppsCollectBodySensitiveValues(v any, underSensitive, inHeaderMap bool, out []string, seen map[string]struct{}) []string {
	switch tv := v.(type) {
	case map[string]any:
		for k, mv := range tv {
			lk := strings.ToLower(strings.TrimSpace(k))
			_, isMap := mv.(map[string]any)
			_, isSlice := mv.([]any)
			if !isMap && !isSlice && inHeaderMap && dppsIsStandardNonSecretHeader(k) {
				continue
			}
			childHdr := dppsFieldUsesHeaderSecrets(lk, inHeaderMap)
			childSens := underSensitive || dppsIsSensitiveJSONFieldName(k)
			out = dppsCollectBodySensitiveValues(mv, childSens, childHdr, out, seen)
		}
		return out
	case []any:
		for _, elem := range tv {
			out = dppsCollectBodySensitiveValues(elem, underSensitive, inHeaderMap, out, seen)
		}
		return out
	case string:
		return dppsAppendSensitiveStringSecret(tv, underSensitive, inHeaderMap, out, seen)
	case json.Number:
		next, _ := dppsAppendSensitiveNumberSecret(tv.String(), underSensitive, out, seen)
		return next
	default:
		return out
	}
}

func dppsCollectJSONStreamValue(dec *json.Decoder, firstTok json.Token, depth int, underSensitive, inHeaderMap bool, out []string, seen map[string]struct{}) ([]string, error) {
	const maxDepth = 64
	switch tv := firstTok.(type) {
	case json.Delim:
		if depth >= maxDepth {
			return out, errors.New("JSON nesting depth exceeds limit")
		}
		switch tv {
		case '{':
			for dec.More() {
				kt, err := dec.Token()
				if err != nil {
					return out, err
				}
				k, ok := kt.(string)
				if !ok {
					return out, errors.New("expected string JSON key")
				}
				vt, err := dec.Token()
				if err != nil {
					return out, err
				}
				lk := strings.ToLower(strings.TrimSpace(k))
				childHdr := dppsFieldUsesHeaderSecrets(lk, inHeaderMap)
				childSens := underSensitive || dppsIsSensitiveJSONFieldName(k)
				if _, isDelim := vt.(json.Delim); !isDelim && inHeaderMap && dppsIsStandardNonSecretHeader(k) {
					continue
				}
				out, err = dppsCollectJSONStreamValue(dec, vt, depth+1, childSens, childHdr, out, seen)
				if err != nil {
					return out, err
				}
			}
			end, err := dec.Token()
			if err != nil {
				return out, err
			}
			if ed, ok := end.(json.Delim); !ok || ed != '}' {
				return out, errors.New("expected closing JSON brace")
			}
			return out, nil
		case '[':
			for dec.More() {
				et, err := dec.Token()
				if err != nil {
					return out, err
				}
				out, err = dppsCollectJSONStreamValue(dec, et, depth+1, underSensitive, inHeaderMap, out, seen)
				if err != nil {
					return out, err
				}
			}
			end, err := dec.Token()
			if err != nil {
				return out, err
			}
			if ed, ok := end.(json.Delim); !ok || ed != ']' {
				return out, errors.New("expected closing JSON bracket")
			}
			return out, nil
		default:
			return out, errors.New("unexpected JSON delimiter")
		}
	case string:
		return dppsAppendSensitiveStringSecret(tv, underSensitive, inHeaderMap, out, seen), nil
	case json.Number:
		return dppsAppendSensitiveNumberSecret(tv.String(), underSensitive, out, seen)
	case bool, nil:
		return out, nil
	default:
		return out, nil
	}
}

func dppsCollectRawJSONSensitiveValues(raw json.RawMessage, underSensitive, inHeaderMap bool, out []string, seen map[string]struct{}) ([]string, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return out, err
	}
	out, err = dppsCollectJSONStreamValue(dec, tok, 0, underSensitive, inHeaderMap, out, seen)
	if err != nil {
		return out, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return out, errors.New("unexpected trailing JSON token")
	}
	return out, nil
}

func dppsSanitizeOpenAIModelsBody(rawBody []byte, fromManifest bool, secrets []string) ([]byte, bool, error) {
	rebuilt, _, complete, err := dppsSanitizeOpenAIModelsBodyWithSecrets(rawBody, fromManifest, secrets)
	return rebuilt, complete, err
}

func dppsSanitizeOpenAIModelsBodyWithSecrets(rawBody []byte, fromManifest bool, secrets []string) ([]byte, []string, bool, error) {
	field, idField := "data", "id"
	if fromManifest {
		field, idField = "models", "slug"
	}
	dec := json.NewDecoder(bytes.NewReader(rawBody))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return nil, nil, false, err
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil, nil, false, errors.New("expected JSON object")
	}
	envelope := make(map[string]json.RawMessage)
	fieldCount := 0
	hasExactField := false
	var rawList json.RawMessage
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return nil, nil, false, err
		}
		k, ok := kt.(string)
		if !ok {
			return nil, nil, false, errors.New("expected string key")
		}
		if _, dupExact := envelope[k]; dupExact {
			return nil, nil, false, errors.New("duplicate object key")
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, nil, false, err
		}
		envelope[k] = val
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
		return nil, nil, false, err
	}
	if ed, ok := endTok.(json.Delim); !ok || ed != '}' {
		return nil, nil, false, errors.New("expected closing brace")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, nil, false, errors.New("unexpected trailing JSON token")
	}
	trimmed := bytes.TrimSpace(rawList)
	if !hasExactField || len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, nil, false, fmt.Errorf("missing or invalid %s array", field)
	}
	var entries []json.RawMessage
	if err := json.Unmarshal(trimmed, &entries); err != nil {
		return nil, nil, false, err
	}
	seenResp := make(map[string]struct{})
	var respSecrets []string
	for k, val := range envelope {
		if k == field {
			continue
		}
		lk := strings.ToLower(strings.TrimSpace(k))
		var perr error
		respSecrets, perr = dppsCollectRawJSONSensitiveValues(
			val,
			dppsIsSensitiveJSONFieldName(k),
			dppsFieldUsesHeaderSecrets(lk, false),
			respSecrets,
			seenResp,
		)
		if perr != nil {
			return nil, nil, false, perr
		}
	}
	for _, rawItem := range entries {
		var perr error
		respSecrets, perr = dppsCollectRawJSONSensitiveValues(rawItem, false, false, respSecrets, seenResp)
		if perr != nil {
			return nil, nil, false, perr
		}
	}
	sort.Strings(respSecrets)
	seenSecrets := make(map[string]struct{}, len(secrets)+len(respSecrets))
	effectiveSecrets := make([]string, 0, len(secrets)+len(respSecrets))
	for _, sec := range secrets {
		effectiveSecrets = dppsAppendUniqueSecret(effectiveSecrets, seenSecrets, sec)
	}
	for _, sec := range respSecrets {
		effectiveSecrets = dppsAppendUniqueSecret(effectiveSecrets, seenSecrets, sec)
	}
	complete := fieldCount == 1
	kept := make([]json.RawMessage, 0, len(entries))
	for _, rawItem := range entries {
		id, ambiguous, ok := dppsStrictModelEntryField(rawItem, idField)
		if !ok {
			complete = false
			continue
		}
		if fromManifest && ambiguous {
			complete = false
			continue
		}
		if strings.Contains(id, "*") || !DppsIsSafeModelID(id) || DppsIDContainsAnySecret(id, effectiveSecrets) {
			complete = false
			continue
		}
		if ambiguous {
			complete = false
		}
		cleanedItem, itemScrubbed, serr := dppsSanitizeRawJSONPayload(rawItem, idField, true, effectiveSecrets)
		if itemScrubbed && dppsItemScrubbedPublicField(rawItem, effectiveSecrets) {
			complete = false
		}
		if serr != nil || cleanedItem == nil {
			complete = false
			continue
		}
		kept = append(kept, cleanedItem)
	}
	for k, val := range envelope {
		if k == field {
			continue
		}
		if dppsIsSensitiveJSONFieldName(k) || DppsIDContainsAnySecret(k, effectiveSecrets) || dppsLooksLikeCredentialString(k) {
			delete(envelope, k)
			continue
		}
		cleanedVal, scrubbed, verr := dppsSanitizeRawJSONPayload(val, "", false, effectiveSecrets)
		if verr != nil {
			complete = false
			delete(envelope, k)
			continue
		}
		if scrubbed {
			if cleanedVal == nil {
				delete(envelope, k)
			} else {
				envelope[k] = cleanedVal
			}
		}
	}
	marshaledList, err := json.Marshal(kept)
	if err != nil {
		return nil, nil, false, err
	}
	envelope[field] = marshaledList
	rebuilt, err := json.Marshal(envelope)
	if err != nil {
		return nil, nil, false, err
	}
	return rebuilt, respSecrets, complete, nil
}

func dppsItemScrubbedPublicField(rawItem json.RawMessage, secrets []string) bool {
	decoded, err := dppsDecodeStrictJSONPayload(rawItem)
	if err != nil {
		return true
	}
	obj, ok := decoded.(map[string]any)
	if !ok {
		return true
	}
	for k, mv := range obj {
		if !strings.EqualFold(k, "created") && !strings.EqualFold(k, "supported_reasoning_levels") {
			continue
		}
		if dppsIsSensitiveJSONFieldName(k) || DppsIDContainsAnySecret(k, secrets) || dppsLooksLikeCredentialString(k) {
			return true
		}
		if _, scrubbed := dppsSanitizeJSONValue(mv, "", false, secrets); scrubbed {
			return true
		}
	}
	return false
}

func dppsCollectCredentialSecrets(v any, underSecretKey, inHeaderMap bool, out []string, seen map[string]struct{}) []string {
	switch tv := v.(type) {
	case string:
		if inHeaderMap {
			return dppsExtractHeaderSecretValues(out, seen, tv)
		}
		if underSecretKey {
			return dppsAppendUniqueSecret(out, seen, tv)
		}
		return out
	case []string:
		for _, s := range tv {
			out = dppsCollectCredentialSecrets(s, underSecretKey, inHeaderMap, out, seen)
		}
		return out
	case []any:
		for _, elem := range tv {
			out = dppsCollectCredentialSecrets(elem, underSecretKey, inHeaderMap, out, seen)
		}
		return out
	case map[string]string:
		for k, val := range tv {
			lk := strings.ToLower(strings.TrimSpace(k))
			childInHeader := inHeaderMap && !dppsIsStandardNonSecretHeader(k)
			if childInHeader {
				out = dppsExtractHeaderSecretValues(out, seen, val)
				continue
			}
			isChatGPTAcct := lk == "chatgpt_account_id" || lk == "chatgpt-account-id"
			isSecret := isChatGPTAcct ||
				strings.Contains(lk, "token") || strings.Contains(lk, "key") ||
				strings.Contains(lk, "secret") || strings.Contains(lk, "pass") ||
				strings.Contains(lk, "auth") || strings.Contains(lk, "cookie")
			if isSecret && (isChatGPTAcct || (!strings.HasSuffix(lk, "_mode") && !strings.HasSuffix(lk, "_type") && !strings.HasSuffix(lk, "_url") && !strings.HasSuffix(lk, "_id"))) {
				out = dppsAppendUniqueSecret(out, seen, val)
			}
		}
		return out
	case map[string]any:
		for k, mv := range tv {
			lk := strings.ToLower(strings.TrimSpace(k))
			if !underSecretKey && !inHeaderMap && (lk == "model_mapping" || lk == "compact_model_mapping") {
				continue
			}
			childHeaderMap := inHeaderMap || strings.Contains(lk, "header")
			isScalar := false
			switch mv.(type) {
			case string:
				isScalar = true
			}
			isChatGPTAcct := lk == "chatgpt_account_id" || lk == "chatgpt-account-id"
			isSecretKey := underSecretKey || isChatGPTAcct ||
				strings.Contains(lk, "token") || strings.Contains(lk, "key") ||
				strings.Contains(lk, "secret") || strings.Contains(lk, "pass") ||
				strings.Contains(lk, "auth") || strings.Contains(lk, "cookie") ||
				strings.Contains(lk, "header")
			if isScalar && !inHeaderMap && !isChatGPTAcct && (strings.HasSuffix(lk, "_mode") || strings.HasSuffix(lk, "_type") || strings.HasSuffix(lk, "_url") || strings.HasSuffix(lk, "_id")) {
				continue
			}
			if isScalar && inHeaderMap && dppsIsStandardNonSecretHeader(k) {
				continue
			}
			out = dppsCollectCredentialSecrets(mv, isSecretKey, childHeaderMap, out, seen)
		}
		return out
	default:
		return out
	}
}

func DppsAccountCredentialSecrets(account *Account) []string {
	if account == nil {
		return nil
	}
	var out []string
	seen := make(map[string]struct{})
	if len(account.Credentials) > 0 {
		out = dppsCollectCredentialSecrets(account.Credentials, false, false, out, seen)
	}
	out = dppsAppendUniqueSecret(out, seen, account.GetChatGPTAccountID())
	for _, key := range []string{"chatgpt_account_id", "chatgpt-account-id"} {
		if raw, ok := account.Extra[key]; ok {
			if s, ok := raw.(string); ok {
				out = dppsAppendUniqueSecret(out, seen, s)
			}
		}
	}
	return out
}

func DppsIDContainsAnySecret(id string, secrets []string) bool {
	if len(secrets) == 0 {
		return false
	}
	trimmedLow := strings.ToLower(strings.TrimSpace(id))
	slugLow := ""
	if _, after, ok := strings.Cut(trimmedLow, "/"); ok {
		slugLow = after
	}
	lastSegLow := ""
	if idx := strings.LastIndexByte(trimmedLow, '/'); idx >= 0 && idx+1 < len(trimmedLow) {
		cand := trimmedLow[idx+1:]
		if cand != slugLow {
			lastSegLow = cand
		}
	}
	low := strings.ToLower(id)
	compact := strings.ToLower(strings.Join(strings.Fields(id), ""))
	for _, sec := range secrets {
		sec = strings.TrimSpace(sec)
		if sec == "" {
			continue
		}
		if len(sec) < 4 {
			secLow := strings.ToLower(sec)
			if trimmedLow == secLow || (slugLow != "" && slugLow == secLow) || (lastSegLow != "" && lastSegLow == secLow) {
				return true
			}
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

func dppsCreatedValueContainsSecret(rawVal json.RawMessage, secrets []string) bool {
	if _, scrubbed, err := dppsSanitizeRawJSONPayload(rawVal, "", false, secrets); err != nil || scrubbed {
		return true
	}
	return false
}

func dppsFilterSecretModelIDs(body []byte, secrets []string) ([]byte, bool) {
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
		if json.Unmarshal(entry["id"], &id) == nil {
			if !DppsIsSafeModelID(id) || DppsIDContainsAnySecret(id, secrets) {
				stripped = true
				continue
			}
		}
		entryModified := false
		for k, rawVal := range entry {
			if strings.EqualFold(k, "created") && dppsCreatedValueContainsSecret(rawVal, secrets) {
				delete(entry, k)
				entryModified = true
				stripped = true
			}
		}
		if entryModified {
			if rebuiltEntry, merr := json.Marshal(entry); merr == nil {
				raw = json.RawMessage(rebuiltEntry)
			}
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
	if id == "" || rawID != id {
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
	resp, live, _, err := s.dppsFetchOpenAIModelsListWithProvenance(ctx, account, forceLive)
	return resp, live, err
}

func (s *OpenAIGatewayService) dppsFetchOpenAIModelsListWithProvenance(ctx context.Context, account *Account, forceLive bool) (*OpenAIModelsResponse, bool, DppsCatalogProvenance, error) {
	resp, live, prov, _, err := s.dppsFetchOpenAIModelsListWithSecrets(ctx, account, forceLive)
	return resp, live, prov, err
}

func (s *OpenAIGatewayService) dppsFetchOpenAIModelsListWithSecrets(ctx context.Context, account *Account, forceLive bool) (*OpenAIModelsResponse, bool, DppsCatalogProvenance, []string, error) {
	if s == nil || account == nil {
		return nil, false, DppsCatalogProvenance{}, nil, infraerrors.New(http.StatusInternalServerError, "OPENAI_MODELS_ACCOUNT_REQUIRED", "OpenAI account is required")
	}
	credentialAccount, err := resolveCredentialAccount(ctx, s.accountRepo, account)
	if err != nil {
		return nil, false, DppsCatalogProvenance{}, nil, fmt.Errorf("resolve model list credentials: %w", err)
	}
	credSecrets := DppsEffectiveAuthSecrets(account, credentialAccount, "", nil)
	if credentialAccount.IsOpenAIOAuth() {
		clientVersion := CodexCanonicalClientVersion()
		if s.settingService != nil {
			clientVersion = s.settingService.GetOpenAICodexClientVersion(ctx)
		}
		response, live, manifestComplete, prov, manSecrets, err := s.DppsFetchCodexModelsManifestWithSecrets(ctx, account, clientVersion, "", forceLive)
		if err != nil {
			return nil, false, DppsCatalogProvenance{}, nil, err
		}
		rawComplete := manifestComplete && dppsIsStrictCompleteOpenAIListBody(response.Body, true)
		body, err := standardOpenAIModelsBody(response.Body, true)
		if err != nil {
			return nil, false, DppsCatalogProvenance{}, nil, invalidOpenAIModelsList(err)
		}
		sanitizedBody, bodySecrets, bodyComplete, serr := dppsSanitizeOpenAIModelsBodyWithSecrets(body, false, dppsMergeUniqueSecretSlices(credSecrets, manSecrets))
		if serr != nil {
			return nil, false, DppsCatalogProvenance{}, nil, invalidOpenAIModelsList(serr)
		}
		return &OpenAIModelsResponse{Body: sanitizedBody, ETag: codexModelsManifestBodyETag(sanitizedBody)}, live && rawComplete && bodyComplete, prov, dppsMergeUniqueSecretSlices(manSecrets, bodySecrets), nil
	}
	req, err := buildOpenAIAPIKeyModelsRequest(ctx, credentialAccount, s.validateUpstreamBaseURL)
	if err != nil {
		return nil, false, DppsCatalogProvenance{}, nil, infraerrors.Newf(http.StatusBadGateway, "OPENAI_MODELS_REQUEST_INVALID", "cannot build upstream model list request: %v", err)
	}
	effectiveSecrets := DppsEffectiveAuthSecrets(account, credentialAccount, req.Header.Get("Authorization"), req.Header)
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
	cache := s.dppsCatalogCache()
	mkProv := func(fetchSeq uint64) DppsCatalogProvenance {
		seqs := make(map[int64]uint64, 2)
		if fetchSeq > 0 {
			if account.ID > 0 {
				seqs[account.ID] = fetchSeq
			}
			if credentialAccount != nil && credentialAccount.ID > 0 {
				seqs[credentialAccount.ID] = fetchSeq
			}
		}
		return DppsCatalogProvenance{
			cache:       cache,
			cacheKey:    cacheKey,
			accountSeqs: seqs,
		}
	}
	fetch := func(fetchCtx context.Context, etag string) (*dppsCatalogEntry, error) {
		response, err := s.fetchOpenAIModelsUpstream(fetchCtx, request, etag)
		if err != nil {
			return nil, err
		}
		if response == nil {
			return nil, infraerrors.New(http.StatusBadGateway, "OPENAI_CODEX_MODELS_REQUEST_FAILED", "empty upstream OpenAI models response")
		}
		if response.NotModified {
			return &dppsCatalogEntry{resp: &OpenAIModelsResponse{NotModified: true}}, nil
		}
		origUpstreamETag := response.upstreamETag
		rawComplete := dppsIsStrictCompleteOpenAIListBody(response.Body, false)
		preBody, preSecrets, preComplete, preErr := dppsSanitizeOpenAIModelsBodyWithSecrets(response.Body, false, effectiveSecrets)
		if preErr != nil {
			return nil, invalidOpenAIModelsList(preErr)
		}
		body, err := standardOpenAIModelsBody(preBody, false)
		if err != nil {
			return nil, invalidOpenAIModelsList(err)
		}
		sanitizedBody, bodySecrets, bodyComplete, serr := dppsSanitizeOpenAIModelsBodyWithSecrets(body, false, dppsMergeUniqueSecretSlices(effectiveSecrets, preSecrets))
		if serr != nil {
			return nil, invalidOpenAIModelsList(serr)
		}
		cleanResp := &OpenAIModelsResponse{
			Body:         sanitizedBody,
			ETag:         codexModelsManifestBodyETag(sanitizedBody),
			upstreamETag: origUpstreamETag,
		}
		return &dppsCatalogEntry{
			resp:            cleanResp,
			upstreamETag:    origUpstreamETag,
			complete:        rawComplete && preComplete && bodyComplete,
			responseSecrets: dppsMergeUniqueSecretSlices(preSecrets, bodySecrets),
		}, nil
	}
	if forceLive {
		entry, live, ferr := cache.refreshLive(ctx, cacheKey, request.accountID, request.credentialAccountID, fetch)
		if ferr != nil {
			return nil, false, DppsCatalogProvenance{}, nil, ferr
		}
		return openAIModelsResponseForClient(entry.resp, ""), live && entry.complete, mkProv(entry.fetchSeq), append([]string(nil), entry.responseSecrets...), nil
	}
	cached, state := cache.get(cacheKey, cache.now())
	if state == dppsCatalogCacheFresh && cached != nil {
		if cached.resp == nil || cached.resp.NotModified {
			return nil, false, DppsCatalogProvenance{}, nil, invalidOpenAIModelsList(fmt.Errorf("upstream returned 304 without a cached catalog"))
		}
		return openAIModelsResponseForClient(cached.resp, ""), false, mkProv(cached.fetchSeq), append([]string(nil), cached.responseSecrets...), nil
	}
	resultCh := cache.refreshAsync(cacheKey, request.accountID, request.credentialAccountID, fetch)
	if state == dppsCatalogCacheStale && cached != nil {
		if cached.resp == nil || cached.resp.NotModified {
			return nil, false, DppsCatalogProvenance{}, nil, invalidOpenAIModelsList(fmt.Errorf("upstream returned 304 without a cached catalog"))
		}
		return openAIModelsResponseForClient(cached.resp, ""), false, mkProv(cached.fetchSeq), append([]string(nil), cached.responseSecrets...), nil
	}
	select {
	case <-ctx.Done():
		return nil, false, DppsCatalogProvenance{}, nil, ctx.Err()
	case result := <-resultCh:
		if result.Err != nil {
			return nil, false, DppsCatalogProvenance{}, nil, result.Err
		}
		res, ok := result.Val.(dppsCatalogRefreshResult)
		if !ok || res.entry == nil || res.entry.resp == nil {
			return nil, false, DppsCatalogProvenance{}, nil, infraerrors.New(http.StatusInternalServerError, "OPENAI_CODEX_MODELS_REQUEST_FAILED", "invalid shared OpenAI models result")
		}
		if res.entry.resp.NotModified {
			return nil, false, DppsCatalogProvenance{}, nil, invalidOpenAIModelsList(fmt.Errorf("upstream returned 304 without a cached catalog"))
		}
		return openAIModelsResponseForClient(res.entry.resp, ""), res.live && res.entry.complete, mkProv(res.entry.fetchSeq), append([]string(nil), res.entry.responseSecrets...), nil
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
	var contribMu sync.Mutex
	contribProvs := make(map[*OpenAIModelsResponse]DppsCatalogProvenance)
	contribRespSecrets := make(map[*OpenAIModelsResponse][]string)
	fetch := func(fetchCtx context.Context, account *Account) (*OpenAIModelsResponse, error) {
		response, live, prov, respSecrets, err := s.dppsFetchOpenAIModelsListWithSecrets(fetchCtx, account, forceLive)
		if err != nil {
			nonAuthoritative.Store(true)
			return nil, err
		}
		projected, perr := projectAccountModelsBody(response.Body, account, group, false)
		if perr != nil {
			nonAuthoritative.Store(true)
			return nil, perr
		}
		if s.accountRepo == nil && account != nil && account.IsShadow() {
			nonAuthoritative.Store(true)
			return nil, errors.New("account credential verification failed for pinned OpenAI model listing")
		}
		credAcc, cerr := resolveCredentialAccount(fetchCtx, s.accountRepo, account)
		if cerr != nil {
			nonAuthoritative.Store(true)
			return nil, cerr
		}
		credSecrets := dppsMergeUniqueSecretSlices(DppsEffectiveAuthSecrets(account, credAcc, "", nil), respSecrets)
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
		contribMu.Lock()
		contribProvs[response] = prov
		contribRespSecrets[response] = respSecrets
		contribMu.Unlock()
		return response, nil
	}
	results, err := s.fetchPinnedOpenAIModels(ctx, group, fetch)
	if err != nil && ctx.Err() == nil && group != nil && group.CodexModelsManifestConfig.FallbackToScheduler {
		nonAuthoritative.Store(true)
		contribMu.Lock()
		contribProvs = make(map[*OpenAIModelsResponse]DppsCatalogProvenance)
		contribRespSecrets = make(map[*OpenAIModelsResponse][]string)
		contribMu.Unlock()
		results, err = s.fetchScheduledOpenAIModels(ctx, group, maxAccountSwitches, fetch)
	}
	if err != nil {
		return nil, nil, false, err
	}
	if len(results) == 0 {
		return nil, nil, false, ErrNoPinnedCodexModelsAccounts
	}
	contribMu.Lock()
	resultProvs := make([]DppsCatalogProvenance, len(results))
	var allRespSecrets []string
	for i, result := range results {
		if result.account != nil && result.response != nil {
			resultProvs[i] = contribProvs[result.response]
			allRespSecrets = append(allRespSecrets, contribRespSecrets[result.response]...)
		}
	}
	contribMu.Unlock()
	keepProvs := s.dppsFilterValidCatalogProvenances(resultProvs)
	usableResults := make([]pinnedOpenAIModelsResult, 0, len(results))
	anyRejected := false
	for i, result := range results {
		if result.account == nil || result.response == nil {
			nonAuthoritative.Store(true)
			continue
		}
		if !keepProvs[i] {
			anyRejected = true
			nonAuthoritative.Store(true)
			continue
		}
		usableResults = append(usableResults, result)
	}
	if len(usableResults) == 0 {
		if anyRejected {
			return nil, nil, false, dppsCatalogRejectedErr()
		}
		return nil, nil, false, ErrNoPinnedCodexModelsAccounts
	}
	models := make([]json.RawMessage, 0)
	modelIDs := make([]string, 0)
	byID := make(map[string]json.RawMessage)
	for _, result := range usableResults {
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
	seenSecret := make(map[string]struct{})
	var allGroupSecrets []string
	appendAccSecrets := func(acc *Account) error {
		if acc == nil {
			return nil
		}
		if s.accountRepo == nil && acc.IsShadow() {
			return errors.New("account credential verification failed for pinned OpenAI model listing")
		}
		credAcc, cerr := resolveCredentialAccount(ctx, s.accountRepo, acc)
		if cerr != nil {
			return errors.New("account credential verification failed for pinned OpenAI model listing")
		}
		for _, sec := range DppsEffectiveAuthSecrets(acc, credAcc, "", nil) {
			allGroupSecrets = dppsAppendUniqueSecret(allGroupSecrets, seenSecret, sec)
		}
		return nil
	}
	if s.accountRepo != nil && group != nil {
		members, lerr := s.accountRepo.ListByGroup(ctx, group.ID)
		if lerr != nil {
			return nil, nil, false, errors.New("account credential verification failed for pinned OpenAI model listing")
		}
		for i := range members {
			if err := appendAccSecrets(&members[i]); err != nil {
				return nil, nil, false, err
			}
		}
	}
	for _, result := range usableResults {
		if err := appendAccSecrets(result.account); err != nil {
			return nil, nil, false, err
		}
	}
	for _, sec := range allRespSecrets {
		allGroupSecrets = dppsAppendUniqueSecret(allGroupSecrets, seenSecret, sec)
	}
	if filtered, stripped := dppsFilterSecretModelIDs(body, allGroupSecrets); stripped {
		nonAuthoritative.Store(true)
		body = filtered
	}
	response := &OpenAIModelsResponse{Body: body, ETag: codexModelsManifestBodyETag(body)}
	return openAIModelsResponseForClient(response, ifNoneMatch), usableResults[0].account, !nonAuthoritative.Load(), nil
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

func dppsCollectEffectiveAuthSecretsForAccounts(ctx context.Context, repo AccountRepository, accounts []Account, complete bool) ([]string, bool) {
	seen := make(map[string]struct{})
	out := make([]string, 0)
	for i := range accounts {
		credAcc, cerr := resolveCredentialAccount(ctx, repo, &accounts[i])
		if cerr != nil {
			complete = false
			credAcc = nil
		}
		for _, sec := range DppsEffectiveAuthSecrets(&accounts[i], credAcc, "", nil) {
			out = dppsAppendUniqueSecret(out, seen, sec)
		}
	}
	sort.Strings(out)
	return out, complete
}

func dppsCollectEffectiveAuthSecrets(ctx context.Context, repo AccountRepository, groupID *int64, _ string) ([]string, bool) {
	if repo == nil {
		return nil, true
	}
	var (
		accounts []Account
		err      error
	)
	if groupID != nil {
		accounts, err = repo.ListSchedulableByGroupID(ctx, *groupID)
	} else {
		accounts, err = repo.ListSchedulable(ctx)
	}
	if err != nil {
		return nil, false
	}
	return dppsCollectEffectiveAuthSecretsForAccounts(ctx, repo, accounts, true)
}

func dppsCollectAllGroupEffectiveAuthSecrets(ctx context.Context, repo AccountRepository, groupID *int64) ([]string, bool) {
	if repo == nil {
		return nil, true
	}
	if groupID == nil {
		return dppsCollectEffectiveAuthSecrets(ctx, repo, nil, "")
	}
	accounts, err := repo.ListByGroup(ctx, *groupID)
	if err != nil {
		return nil, false
	}
	return dppsCollectEffectiveAuthSecretsForAccounts(ctx, repo, accounts, true)
}

// DppsGroupEffectiveAuthSecrets collects all unique effective credential secrets
// across schedulable accounts (and resolved shadow owners) in the target scope.
func (s *GatewayService) DppsGroupEffectiveAuthSecrets(ctx context.Context, groupID *int64, platform string) ([]string, bool) {
	if s == nil {
		return nil, true
	}
	return dppsCollectEffectiveAuthSecrets(ctx, s.accountRepo, groupID, platform)
}

// DppsHasAccountRepo reports whether the gateway service holds a non-nil account repository.
func (s *GatewayService) DppsHasAccountRepo() bool {
	return s != nil && s.accountRepo != nil
}

// DppsAllGroupEffectiveAuthSecrets collects all unique effective credential secrets
// across every account in the group (including paused/disabled/unschedulable members
// and resolved shadow owners).
func (s *GatewayService) DppsAllGroupEffectiveAuthSecrets(ctx context.Context, groupID *int64) ([]string, bool) {
	if s == nil {
		return nil, true
	}
	return dppsCollectAllGroupEffectiveAuthSecrets(ctx, s.accountRepo, groupID)
}

// DppsHasAccountRepo reports whether the OpenAI gateway service holds a non-nil account repository.
func (s *OpenAIGatewayService) DppsHasAccountRepo() bool {
	return s != nil && s.accountRepo != nil
}

// DppsGroupEffectiveAuthSecrets collects all unique effective credential secrets
// across schedulable accounts (and resolved shadow owners) in the target scope.
func (s *OpenAIGatewayService) DppsGroupEffectiveAuthSecrets(ctx context.Context, groupID *int64, platform string) ([]string, bool) {
	if s == nil {
		return nil, true
	}
	return dppsCollectEffectiveAuthSecrets(ctx, s.accountRepo, groupID, platform)
}

// DppsAllGroupEffectiveAuthSecrets collects all unique effective credential secrets
// across every account in the group (including paused/disabled/unschedulable members
// and resolved shadow owners).
func (s *OpenAIGatewayService) DppsAllGroupEffectiveAuthSecrets(ctx context.Context, groupID *int64) ([]string, bool) {
	if s == nil {
		return nil, true
	}
	return dppsCollectAllGroupEffectiveAuthSecrets(ctx, s.accountRepo, groupID)
}
