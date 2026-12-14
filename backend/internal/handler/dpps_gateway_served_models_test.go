package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/Wei-Shaw/sub2api/internal/pkg/xai"
	middleware2 "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func dppsDeleteCacheEntryForTest(key dppsLiveModelsCacheKey) {
	dppsLiveOpenAIModelsCache.Lock()
	delete(dppsLiveOpenAIModelsCache.entries, key)
	dppsLiveOpenAIModelsCache.Unlock()
}

func dppsSetCacheEntryForTest(key dppsLiveModelsCacheKey, models []string) {
	dppsSetCacheEntryForSvcForTest(key, nil, 0, models)
}

func dppsSetCacheEntryForSvcForTest(key dppsLiveModelsCacheKey, svc *service.OpenAIGatewayService, accountID int64, models []string) {
	dppsLiveOpenAIModelsCache.Lock()
	ent := &dppsLiveModelsCacheEntry{
		models:      append([]string(nil), models...),
		lastTouched: dppsLiveModelsNow(),
	}
	if svc != nil && accountID > 0 {
		ent.svc = weak.Make(svc)
		ent.provs = []service.DppsCatalogProvenance{svc.DppsTestCatalogProvenance(accountID, 1)}
	}
	dppsLiveOpenAIModelsCache.entries[key] = ent
	dppsLiveOpenAIModelsCache.Unlock()
}

func dppsPeekCacheEntryForTest(key dppsLiveModelsCacheKey) ([]string, bool) {
	dppsLiveOpenAIModelsCache.Lock()
	ent, ok := dppsLiveOpenAIModelsCache.entries[key]
	var models []string
	if ent != nil {
		models = append([]string(nil), ent.models...)
	}
	dppsLiveOpenAIModelsCache.Unlock()
	return models, ok
}

type dppsSelectorFailAfterOneRepo struct {
	codexModelsFailoverAccountRepo
	calls atomic.Int32
}

func (r *dppsSelectorFailAfterOneRepo) ListByGroup(_ context.Context, _ int64) ([]service.Account, error) {
	r.calls.Add(1)
	return nil, errors.New("db selector outage")
}

func (r *dppsSelectorFailAfterOneRepo) ListSchedulableByGroupID(_ context.Context, _ int64) ([]service.Account, error) {
	r.calls.Add(1)
	return nil, errors.New("db selector outage")
}

func (r *dppsSelectorFailAfterOneRepo) ListSchedulableByGroupIDAndPlatform(_ context.Context, _ int64, _ string) ([]service.Account, error) {
	r.calls.Add(1)
	return nil, errors.New("db selector outage")
}

func (r *dppsSelectorFailAfterOneRepo) ListSchedulableByPlatform(_ context.Context, _ string) ([]service.Account, error) {
	r.calls.Add(1)
	return nil, errors.New("db selector outage")
}

type dppsCountingFailoverRepo struct {
	codexModelsFailoverAccountRepo
	calls *atomic.Int32
}

func (r *dppsCountingFailoverRepo) ListSchedulableByGroupID(ctx context.Context, groupID int64) ([]service.Account, error) {
	r.calls.Add(1)
	return r.codexModelsFailoverAccountRepo.ListSchedulableByGroupID(ctx, groupID)
}

func (r *dppsCountingFailoverRepo) ListSchedulableByGroupIDAndPlatform(ctx context.Context, groupID int64, platform string) ([]service.Account, error) {
	r.calls.Add(1)
	return r.codexModelsFailoverAccountRepo.ListSchedulableByGroupIDAndPlatform(ctx, groupID, platform)
}

func (r *dppsCountingFailoverRepo) ListSchedulableByPlatform(ctx context.Context, platform string) ([]service.Account, error) {
	r.calls.Add(1)
	return r.codexModelsFailoverAccountRepo.ListSchedulableByPlatform(ctx, platform)
}

// The events webhook hashes what /v1/models serves, including the platform
// default lists a group falls back to when no account maps any model.
func TestDppsServedModelIDsFromAvailable_UsesTheSameFallbackAsModelsEndpoint(t *testing.T) {
	anthropic := &service.Group{ID: 1, Platform: service.PlatformAnthropic}
	want := make([]string, 0, len(claude.DefaultModels))
	for _, m := range claude.DefaultModels {
		want = append(want, m.ID)
	}
	require.Equal(t, want, dppsServedModelIDsFromAvailable(anthropic, nil), "no mapping: the default claude list, not an empty one")

	require.Equal(t, []string{"claude-x"}, dppsServedModelIDsFromAvailable(anthropic, []string{"claude-x"}), "explicit mapping wins")
	require.Equal(t, xai.DefaultModelIDs(), dppsServedModelIDsFromAvailable(&service.Group{ID: 2, Platform: service.PlatformGrok}, nil))
	require.NotEmpty(t, dppsServedModelIDsFromAvailable(&service.Group{ID: 3, Platform: service.PlatformOpenAI}, nil), "openai default list")
	require.Equal(t, []string{}, dppsServedModelIDsFromAvailable(&service.Group{ID: 4, Platform: service.PlatformOpenAI}, []string{}),
		"an openai group whose accounts map nothing serves an empty list, as /v1/models does")
	require.NotEmpty(t, dppsServedModelIDsFromAvailable(&service.Group{ID: 5, Platform: service.PlatformGemini}, nil))
}

func TestDppsServedModelIDs_PinnedCodexDiscovery(t *testing.T) {
	t.Run("returns sorted live upstream models and applies allowlist", func(t *testing.T) {
		accounts := []service.Account{newPinnedCodexAccount(1, service.StatusActive, true, false)}
		upstream := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{1: `{"data":[{"id":"gpt-7-nova"},{"id":"gpt-6.3-astra"},{"id":"gpt-6.3-astra"}]}`},
		}
		oh := newPinnedCodexTestHandler(accounts, upstream, 3)
		h := &GatewayHandler{openAIGatewayService: oh.gatewayService, maxAccountSwitches: 3}
		group := &service.Group{
			ID:                        96,
			Platform:                  service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{Enabled: true, AccountIDs: []int64{1}},
			ModelAllowlist:            service.GroupModelAllowlist{Enabled: true, Models: []string{"gpt-6.3-astra"}},
		}
		ids, err := h.DppsServedModelIDs(context.Background(), group)
		require.NoError(t, err)
		require.Equal(t, []string{"gpt-6.3-astra"}, ids)
	})

	t.Run("rejects empty object or upstream error instead of returning empty", func(t *testing.T) {
		accounts := []service.Account{newPinnedCodexAccount(1, service.StatusActive, true, false)}
		for _, tc := range []struct {
			name     string
			upstream *codexModelsPinnedHTTPUpstream
		}{
			{"status 503", &codexModelsPinnedHTTPUpstream{statuses: map[int64]int{1: 503}}},
			{"malformed empty object", &codexModelsPinnedHTTPUpstream{bodies: map[int64]string{1: `{}`}}},
			{"empty model id", &codexModelsPinnedHTTPUpstream{bodies: map[int64]string{1: `{"data":[{"id":"gpt-6.3-astra"},{"id":"  "}]}`}}},
			{"empty body", &codexModelsPinnedHTTPUpstream{bodies: map[int64]string{1: ``}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				oh := newPinnedCodexTestHandler(accounts, tc.upstream, 3)
				h := &GatewayHandler{openAIGatewayService: oh.gatewayService, maxAccountSwitches: 3}
				group := &service.Group{
					ID:                        97,
					Platform:                  service.PlatformOpenAI,
					CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{Enabled: true, AccountIDs: []int64{1}},
				}
				ids, err := h.DppsServedModelIDs(context.Background(), group)
				require.Error(t, err)
				require.Nil(t, ids)
			})
		}
	})
}

func TestDppsServedModelIDs_UnpinnedOAuthLiveManifest(t *testing.T) {
	gin.SetMode(gin.TestMode)
	newOAuthSeat := func(id int64, tok string) service.Account {
		acc := newPinnedCodexAccount(id, service.StatusActive, true, false)
		acc.Type = service.AccountTypeOAuth
		acc.Credentials = map[string]any{"access_token": tok, "chatgpt_account_id": "acct-test"}
		return acc
	}

	t.Run("merges live codex manifest slugs, enforces allowlist, and matches public /v1/models", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			auth := r.Header.Get("Authorization")
			switch {
			case strings.Contains(auth, "tok-group-b"):
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.4-beta"}]}`))
			default:
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-astra"},{"slug":"gpt-6.4-alpha"},{"slug":"gpt-6.4-secret"}]}`))
			}
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		seatA := newOAuthSeat(11, "tok-group-a")
		seatB := newOAuthSeat(12, "tok-group-b")
		byGroup := map[int64][]service.Account{
			98:  {seatA},
			100: {seatB},
		}
		repo := &gatewayModelsAccountRepoStub{byGroup: byGroup}
		oh98 := newPinnedCodexTestHandler([]service.Account{seatA}, nil, 3)
		h98 := &GatewayHandler{
			gatewayService:       service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
			openAIGatewayService: oh98.gatewayService,
			maxAccountSwitches:   3,
		}
		group98 := &service.Group{
			ID:             98,
			Platform:       service.PlatformOpenAI,
			ModelAllowlist: service.GroupModelAllowlist{Enabled: true, Models: []string{"gpt-6.3-astra", "gpt-6.4-alpha"}},
		}
		ids98, err := h98.DppsServedModelIDs(context.Background(), group98)
		require.NoError(t, err)
		require.Equal(t, []string{"gpt-6.3-astra", "gpt-6.4-alpha"}, ids98)
		require.NotContains(t, ids98, "gpt-6.4-secret")

		// Public GET /v1/models must match DppsServedModelIDs identically.
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &group98.ID, Group: group98})
		h98.Models(c)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var resp gatewayModelsResponseForTest
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
		require.Equal(t, ids98, modelIDsForTest(resp.Data))

		// Second group with a different OAuth seat yields its own manifest models without cross-group bleed,
		// and its public /v1/models response matches DppsServedModelIDs identically.
		group100 := &service.Group{
			ID:       100,
			Platform: service.PlatformOpenAI,
		}
		h100 := &GatewayHandler{
			gatewayService:       h98.gatewayService,
			openAIGatewayService: newPinnedCodexTestHandler([]service.Account{seatB}, nil, 3).gatewayService,
			maxAccountSwitches:   3,
		}
		ids100, err := h100.DppsServedModelIDs(context.Background(), group100)
		require.NoError(t, err)
		require.Contains(t, ids100, "gpt-6.4-beta")
		require.NotContains(t, ids100, "gpt-6.4-alpha")
		require.NotContains(t, ids100, "gpt-6.4-secret")

		rec100 := httptest.NewRecorder()
		c100, _ := gin.CreateTestContext(rec100)
		c100.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		c100.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &group100.ID, Group: group100})
		h100.Models(c100)
		require.Equal(t, http.StatusOK, rec100.Code, rec100.Body.String())
		var resp100 gatewayModelsResponseForTest
		require.NoError(t, json.Unmarshal(rec100.Body.Bytes(), &resp100))
		require.Equal(t, ids100, modelIDsForTest(resp100.Data))
	})

	t.Run("enumerates 16 healthy oauth seats cleanly as authoritative", func(t *testing.T) {
		var seenMu sync.Mutex
		seenTokens := make(map[string]int)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			seenMu.Lock()
			seenTokens[tok]++
			seenMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			if tok == "tok-16" {
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-astra"},{"slug":"gpt-6.4-sixteenth"}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-astra"}]}`))
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		accounts := make([]service.Account, 0, 16)
		for i := 1; i <= 16; i++ {
			accounts = append(accounts, newOAuthSeat(int64(800+i), fmt.Sprintf("tok-%02d", i)))
		}
		oh := newPinnedCodexTestHandler(accounts, nil, 3)
		repo := &gatewayModelsAccountRepoStub{byGroup: map[int64][]service.Account{816: accounts}}
		h := &GatewayHandler{
			gatewayService:       service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
			openAIGatewayService: oh.gatewayService,
			maxAccountSwitches:   3,
		}
		group := &service.Group{ID: 816, Platform: service.PlatformOpenAI}
		cacheKey := dppsLiveModelsKeyForGroup(group)
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(cacheKey)
		})

		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &group.ID, Group: group})
		h.Models(c)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.Equal(t, "true", rec.Header().Get("X-Models-Authoritative"))
		require.Contains(t, rec.Body.String(), "gpt-6.4-sixteenth")
		seenMu.Lock()
		gotCount := len(seenTokens)
		seenMu.Unlock()
		require.Equal(t, 16, gotCount)

		ids, err := h.DppsServedModelIDs(context.Background(), group)
		require.NoError(t, err)
		require.Contains(t, ids, "gpt-6.3-astra")
		require.Contains(t, ids, "gpt-6.4-sixteenth")
	})

	t.Run("fails closed when all oauth seats return transient error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"message":"unavailable"}}`))
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		accounts := []service.Account{newOAuthSeat(13, "tok-fail")}
		oh := newPinnedCodexTestHandler(accounts, nil, 3)
		h := &GatewayHandler{openAIGatewayService: oh.gatewayService, maxAccountSwitches: 3}
		group := &service.Group{ID: 99, Platform: service.PlatformOpenAI}
		ids, err := h.DppsServedModelIDs(context.Background(), group)
		require.Error(t, err)
		require.Nil(t, ids)
	})

	t.Run("fails closed on initial account selection error or blank manifest slug", func(t *testing.T) {
		ohEmpty := newPinnedCodexTestHandler(nil, nil, 3)
		hEmpty := &GatewayHandler{openAIGatewayService: ohEmpty.gatewayService, maxAccountSwitches: 3}
		ids, err := hEmpty.DppsServedModelIDs(context.Background(), &service.Group{ID: 101, Platform: service.PlatformOpenAI})
		require.Error(t, err)
		require.Nil(t, ids)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-astra"},{"slug":""}]}`))
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		ohBlank := newPinnedCodexTestHandler([]service.Account{newOAuthSeat(14, "tok-blank")}, nil, 3)
		hBlank := &GatewayHandler{openAIGatewayService: ohBlank.gatewayService, maxAccountSwitches: 3}
		ids, err = hBlank.DppsServedModelIDs(context.Background(), &service.Group{ID: 102, Platform: service.PlatformOpenAI})
		require.Error(t, err)
		require.Nil(t, ids)
	})

	t.Run("public models merge preserves last known live slugs across manifest outage while DppsServedModelIDs fails closed", func(t *testing.T) {
		var fail atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if fail.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"unavailable"}}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-astra"},{"slug":"gpt-6.4-cached"}]}`))
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		seat := newOAuthSeat(15, "tok-cache")
		group := &service.Group{ID: 103, Platform: service.PlatformOpenAI}
		repo := &gatewayModelsAccountRepoStub{byGroup: map[int64][]service.Account{103: {seat}}}
		oh := newPinnedCodexTestHandler([]service.Account{seat}, nil, 3)
		h := &GatewayHandler{
			gatewayService:       service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
			openAIGatewayService: oh.gatewayService,
			maxAccountSwitches:   3,
		}
		key := &service.APIKey{GroupID: &group.ID, Group: group}
		cacheKey := dppsLiveModelsKeyForGroup(group)
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(cacheKey)
		})

		var clockUnix atomic.Int64
		baseTime := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
		clockUnix.Store(baseTime.UnixNano())
		oh.gatewayService.DppsSetCatalogCacheNow(func() time.Time { return time.Unix(0, clockUnix.Load()) })

		first := h.dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		require.Contains(t, first, "gpt-6.3-astra")
		require.Contains(t, first, "gpt-6.4-cached")

		clockUnix.Store(baseTime.Add(10 * time.Minute).UnixNano())
		fail.Store(true)
		duringOutage := h.dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		require.Contains(t, duringOutage, "gpt-6.3-astra")
		require.Contains(t, duringOutage, "gpt-6.4-cached")

		// Changing group allowlist config invalidates cached key reuse.
		changedGroup := &service.Group{
			ID:             group.ID,
			Platform:       service.PlatformOpenAI,
			ModelAllowlist: service.GroupModelAllowlist{Enabled: true, Models: []string{"gpt-6.1-sol"}},
		}
		changedKey := &service.APIKey{GroupID: &changedGroup.ID, Group: changedGroup}
		changedConfigRes := h.dppsMergeLiveOpenAIModels(context.Background(), changedKey, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		require.Equal(t, []string{"gpt-6.1-sol"}, changedConfigRes)

		ids, err := h.DppsServedModelIDs(context.Background(), group)
		require.Error(t, err)
		require.Nil(t, ids)

		// Replacing OpenAIGatewayService discards cross-service process-wide group cache on retryable outage.
		ohOutage := newPinnedCodexTestHandler([]service.Account{seat}, nil, 3)
		hOutage := &GatewayHandler{
			gatewayService:       h.gatewayService,
			openAIGatewayService: ohOutage.gatewayService,
			maxAccountSwitches:   3,
		}
		replaced := hOutage.dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		require.Equal(t, []string{"gpt-6.1-sol"}, replaced)
		_, stillCached := dppsPeekCacheEntryForTest(cacheKey)
		require.False(t, stillCached)
	})

	t.Run("non-exhaustion selector error fails closed after non-oauth seat, empty manifest clears cache, and invalid slug rejected", func(t *testing.T) {
		apiSeat := newPinnedCodexAccount(20, service.StatusActive, true, false)
		failRepo := &dppsSelectorFailAfterOneRepo{codexModelsFailoverAccountRepo: codexModelsFailoverAccountRepo{accounts: []service.Account{apiSeat}}}
		cfg := &config.Config{RunMode: config.RunModeSimple}
		failOG := service.NewOpenAIGatewayService(failRepo, nil, nil, nil, nil, nil, nil, cfg, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		hFail := &GatewayHandler{openAIGatewayService: failOG, maxAccountSwitches: 3}
		ids, err := hFail.DppsServedModelIDs(context.Background(), &service.Group{ID: 104, Platform: service.PlatformOpenAI})
		require.Error(t, err)
		require.Nil(t, ids)

		var mode atomic.Int32 // 0=ok, 1=empty, 2=503, 3=400, 4=badslug
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch mode.Load() {
			case 1:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"models":[]}`))
			case 2:
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"unavailable"}}`))
			case 3:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"message":"bad request"}}`))
			case 4:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"models":[{"slug":"bad slug!"}]}`))
			default:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.4-ephemeral"}]}`))
			}
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		seat := newOAuthSeat(21, "tok-clear")
		group := &service.Group{ID: 105, Platform: service.PlatformOpenAI}
		key := &service.APIKey{GroupID: &group.ID, Group: group}
		cacheKey := dppsLiveModelsKeyForGroup(group)
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(cacheKey)
		})

		newHandler := func() *GatewayHandler {
			return &GatewayHandler{openAIGatewayService: newPinnedCodexTestHandler([]service.Account{seat}, nil, 3).gatewayService, maxAccountSwitches: 3}
		}
		require.Contains(t, newHandler().dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"}), "gpt-6.4-ephemeral")

		// Definitive 400 error invalidates cached slugs with generation ordering so an immediate 503 outage cannot resurrect them.
		mode.Store(3)
		require.Equal(t, []string{"gpt-6.1-sol"}, newHandler().dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"}))
		mode.Store(2)
		require.Equal(t, []string{"gpt-6.1-sol"}, newHandler().dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"}))

		// Re-populate cache, then authoritative empty list clears stale cache so subsequent 503 does NOT resurrect removed slug.
		mode.Store(0)
		require.Contains(t, newHandler().dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"}), "gpt-6.4-ephemeral")
		mode.Store(1)
		require.Equal(t, []string{"gpt-6.1-sol"}, newHandler().dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"}))
		mode.Store(2)
		require.Equal(t, []string{"gpt-6.1-sol"}, newHandler().dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"}))

		// Cross-reader definitive 400 error via DppsServedModelIDs still returns error AND invalidates shared cache so listing 503 cannot resurrect old slug.
		mode.Store(0)
		require.Contains(t, newHandler().dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"}), "gpt-6.4-ephemeral")
		mode.Store(3)
		_, servedErr := newHandler().DppsServedModelIDs(context.Background(), group)
		require.Error(t, servedErr)
		mode.Store(2)
		require.Equal(t, []string{"gpt-6.1-sol"}, newHandler().dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"}))

		// Invalid manifest slug rejected cleanly by DppsServedModelIDs.
		mode.Store(4)
		_, badErr := newHandler().DppsServedModelIDs(context.Background(), group)
		require.Error(t, badErr)
	})

	t.Run("mixed group bypasses non-oauth starvation and 257-oauth cap marks partial or preserves cache on failure", func(t *testing.T) {
		var fail257 atomic.Bool
		srvCap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if fail257.Load() {
				http.Error(w, "upstream failure", http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-astra"}]}`))
		}))
		defer srvCap.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srvCap.URL)

		// (a) 17 non-OAuth accounts + 1 healthy OAuth account discovers OAuth manifest cleanly and authoritatively.
		mixedSeats := make([]service.Account, 18)
		for i := 0; i < 17; i++ {
			mixedSeats[i] = newPinnedCodexAccount(int64(300+i), service.StatusActive, true, false)
		}
		mixedSeats[17] = newOAuthSeat(399, "tok-mixed-oauth")
		mixedCfg := &config.Config{RunMode: config.RunModeSimple}
		mixedRepo := &codexModelsFailoverAccountRepo{accounts: mixedSeats}
		mixedOG := service.NewOpenAIGatewayService(mixedRepo, nil, nil, nil, nil, nil, nil, mixedCfg, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		hMixed := &GatewayHandler{openAIGatewayService: mixedOG, maxAccountSwitches: 3}
		mixedGroup := &service.Group{ID: 106, Platform: service.PlatformOpenAI}
		mixedKey := &service.APIKey{GroupID: &mixedGroup.ID, Group: mixedGroup}
		mixedCacheKey := dppsLiveModelsKeyForGroup(mixedGroup)
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(mixedCacheKey)
		})

		wm := httptest.NewRecorder()
		cm, _ := gin.CreateTestContext(wm)
		cm.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		mergedMixed := hMixed.dppsMergeLiveOpenAIModelsHTTP(cm, mixedKey, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		require.Equal(t, "true", wm.Header().Get("X-Models-Authoritative"))
		require.Contains(t, mergedMixed, "gpt-6.3-astra")

		dppsDeleteCacheEntryForTest(mixedCacheKey)
		idsMixed, errMixed := hMixed.DppsServedModelIDs(context.Background(), mixedGroup)
		require.NoError(t, errMixed)
		require.Equal(t, []string{"gpt-6.3-astra"}, idsMixed)

		// (b) 257 OAuth seats exceed maxManifestSteps=256: failing seats preserve cached models without resurrecting cleared cache;
		// succeeding truncated scan returns partial / non-authoritative.
		capSeats := make([]service.Account, 257)
		for i := range capSeats {
			capSeats[i] = newOAuthSeat(int64(9000+i), fmt.Sprintf("tok-cap-%03d", i))
		}
		budgetCfg := &config.Config{RunMode: config.RunModeSimple}
		budgetRepo := &codexModelsFailoverAccountRepo{accounts: capSeats}
		budgetOG := service.NewOpenAIGatewayService(budgetRepo, nil, nil, nil, nil, nil, nil, budgetCfg, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		hBudget := &GatewayHandler{openAIGatewayService: budgetOG, maxAccountSwitches: 3}
		budgetGroup := &service.Group{ID: 107, Platform: service.PlatformOpenAI}
		budgetKey := &service.APIKey{GroupID: &budgetGroup.ID, Group: budgetGroup}
		budgetCacheKey := dppsLiveModelsKeyForGroup(budgetGroup)
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(budgetCacheKey)
		})

		fail257.Store(true)
		dppsSetCacheEntryForSvcForTest(budgetCacheKey, budgetOG, 9000, []string{"gpt-6.4-kept"})
		_, budgetErr := hBudget.DppsServedModelIDs(context.Background(), budgetGroup)
		require.Error(t, budgetErr)
		_ = hBudget.dppsMergeLiveOpenAIModels(context.Background(), budgetKey, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		kept, ok := dppsPeekCacheEntryForTest(budgetCacheKey)
		require.True(t, ok)
		require.Equal(t, []string{"gpt-6.4-kept"}, kept)

		fail257.Store(false)
		dppsDeleteCacheEntryForTest(budgetCacheKey)
		wc := httptest.NewRecorder()
		cc, _ := gin.CreateTestContext(wc)
		cc.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		mergedCap := hBudget.dppsMergeLiveOpenAIModelsHTTP(cc, budgetKey, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		require.Equal(t, "false", wc.Header().Get("X-Models-Authoritative"))
		require.Contains(t, mergedCap, "gpt-6.3-astra")
		require.Contains(t, mergedCap, "gpt-6.1-sol")

		dppsDeleteCacheEntryForTest(budgetCacheKey)
		capIDs, capErr := hBudget.DppsServedModelIDs(context.Background(), budgetGroup)
		require.Error(t, capErr)
		require.Contains(t, capErr.Error(), "incomplete")
		require.Nil(t, capIDs)

		slowEntered := make(chan struct{})
		releaseSlow := make(chan struct{})
		var slowOnce sync.Once
		var reqSeq atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := reqSeq.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				slowOnce.Do(func() { close(slowEntered) })
				<-releaseSlow
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.4-stale"}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"models":[]}`))
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		seat := newOAuthSeat(320, "tok-order")
		orderGroup := &service.Group{ID: 107, Platform: service.PlatformOpenAI}
		orderKey := &service.APIKey{GroupID: &orderGroup.ID, Group: orderGroup}
		orderCacheKey := dppsLiveModelsKeyForGroup(orderGroup)
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(orderCacheKey)
		})
		dppsSetCacheEntryForTest(orderCacheKey, []string{"gpt-6.4-stale"})

		h1 := &GatewayHandler{openAIGatewayService: newPinnedCodexTestHandler([]service.Account{seat}, nil, 3).gatewayService, maxAccountSwitches: 3}
		h2 := &GatewayHandler{openAIGatewayService: newPinnedCodexTestHandler([]service.Account{seat}, nil, 3).gatewayService, maxAccountSwitches: 3}

		done1 := make(chan []string, 1)
		go func() {
			done1 <- h1.dppsMergeLiveOpenAIModels(context.Background(), orderKey, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		}()
		<-slowEntered

		res2 := h2.dppsMergeLiveOpenAIModels(context.Background(), orderKey, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		require.Equal(t, []string{"gpt-6.1-sol"}, res2)

		close(releaseSlow)
		res1 := <-done1
		require.Equal(t, []string{"gpt-6.1-sol"}, res1)

		_, exists := dppsPeekCacheEntryForTest(orderCacheKey)
		require.False(t, exists)
	})

	t.Run("out-of-order slow success cannot resurrect cache cleared by newer definitive 400 error", func(t *testing.T) {
		slowEntered := make(chan struct{})
		releaseSlow := make(chan struct{})
		var slowOnce sync.Once
		var reqSeq atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := reqSeq.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				slowOnce.Do(func() { close(slowEntered) })
				<-releaseSlow
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.4-stale"}]}`))
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"bad request"}}`))
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		seat := newOAuthSeat(321, "tok-definitive-order")
		defGroup := &service.Group{ID: 108, Platform: service.PlatformOpenAI}
		defKey := &service.APIKey{GroupID: &defGroup.ID, Group: defGroup}
		defCacheKey := dppsLiveModelsKeyForGroup(defGroup)
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(defCacheKey)
		})
		dppsSetCacheEntryForTest(defCacheKey, []string{"gpt-6.4-stale"})

		h1 := &GatewayHandler{openAIGatewayService: newPinnedCodexTestHandler([]service.Account{seat}, nil, 3).gatewayService, maxAccountSwitches: 3}
		h2 := &GatewayHandler{openAIGatewayService: newPinnedCodexTestHandler([]service.Account{seat}, nil, 3).gatewayService, maxAccountSwitches: 3}

		done1 := make(chan []string, 1)
		go func() {
			done1 <- h1.dppsMergeLiveOpenAIModels(context.Background(), defKey, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		}()
		<-slowEntered

		res2 := h2.dppsMergeLiveOpenAIModels(context.Background(), defKey, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		require.Equal(t, []string{"gpt-6.1-sol"}, res2)

		close(releaseSlow)
		res1 := <-done1
		require.Equal(t, []string{"gpt-6.1-sol"}, res1)

		_, exists := dppsPeekCacheEntryForTest(defCacheKey)
		require.False(t, exists)
	})

	t.Run("slow DppsServedModelIDs overtaken by newer 400 fails closed instead of returning empty or stale list", func(t *testing.T) {
		var calls atomic.Int32
		slowEntered := make(chan struct{})
		var slowOnce sync.Once
		releaseSlow := make(chan struct{})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				slowOnce.Do(func() { close(slowEntered) })
				<-releaseSlow
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.4-stale"}]}`))
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"bad request"}}`))
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		seat := newOAuthSeat(322, "tok-served-superseded-400")
		group := &service.Group{ID: 109, Platform: service.PlatformOpenAI}
		cacheKey := dppsLiveModelsKeyForGroup(group)
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(cacheKey)
		})

		repo := &gatewayModelsAccountRepoStub{byGroup: map[int64][]service.Account{group.ID: {seat}}}
		h1 := &GatewayHandler{
			gatewayService:       service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
			openAIGatewayService: newPinnedCodexTestHandler([]service.Account{seat}, nil, 3).gatewayService,
			maxAccountSwitches:   3,
		}
		h2 := &GatewayHandler{
			gatewayService:       h1.gatewayService,
			openAIGatewayService: newPinnedCodexTestHandler([]service.Account{seat}, nil, 3).gatewayService,
			maxAccountSwitches:   3,
		}

		type servedRes struct {
			ids []string
			err error
		}
		done1 := make(chan servedRes, 1)
		go func() {
			ids, err := h1.DppsServedModelIDs(context.Background(), group)
			done1 <- servedRes{ids: ids, err: err}
		}()
		<-slowEntered

		ids2, err2 := h2.DppsServedModelIDs(context.Background(), group)
		require.Error(t, err2)
		require.Nil(t, ids2)

		close(releaseSlow)
		res1 := <-done1
		require.Error(t, res1.err)
		require.Contains(t, res1.err.Error(), "superseded by definitive rejection")
		require.Nil(t, res1.ids)

		_, exists := dppsPeekCacheEntryForTest(cacheKey)
		require.False(t, exists)
	})

	t.Run("slow DppsServedModelIDs overtaken by newer authoritative empty manifest keeps empty live result", func(t *testing.T) {
		var calls atomic.Int32
		slowEntered := make(chan struct{})
		var slowOnce sync.Once
		releaseSlow := make(chan struct{})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				slowOnce.Do(func() { close(slowEntered) })
				<-releaseSlow
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.4-stale"}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"models":[]}`))
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		seat := newOAuthSeat(323, "tok-served-superseded-empty")
		group := &service.Group{ID: 110, Platform: service.PlatformOpenAI}
		cacheKey := dppsLiveModelsKeyForGroup(group)
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(cacheKey)
		})

		repo := &gatewayModelsAccountRepoStub{byGroup: map[int64][]service.Account{group.ID: {seat}}}
		h1 := &GatewayHandler{
			gatewayService:       service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
			openAIGatewayService: newPinnedCodexTestHandler([]service.Account{seat}, nil, 3).gatewayService,
			maxAccountSwitches:   3,
		}
		h2 := &GatewayHandler{
			gatewayService:       h1.gatewayService,
			openAIGatewayService: newPinnedCodexTestHandler([]service.Account{seat}, nil, 3).gatewayService,
			maxAccountSwitches:   3,
		}

		type servedRes struct {
			ids []string
			err error
		}
		done1 := make(chan servedRes, 1)
		go func() {
			ids, err := h1.DppsServedModelIDs(context.Background(), group)
			done1 <- servedRes{ids: ids, err: err}
		}()
		<-slowEntered

		ids2, err2 := h2.DppsServedModelIDs(context.Background(), group)
		require.NoError(t, err2)
		require.NotContains(t, ids2, "gpt-6.4-stale")

		close(releaseSlow)
		res1 := <-done1
		require.NoError(t, res1.err)
		require.NotContains(t, res1.ids, "gpt-6.4-stale")

		_, exists := dppsPeekCacheEntryForTest(cacheKey)
		require.False(t, exists)
	})

	t.Run("public HTTP /v1/models sets X-Models-Authoritative header accurately across cold outage, warm outage, and recovery", func(t *testing.T) {
		var mode atomic.Int32 // 0=ok, 1=503, 2=400
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch mode.Load() {
			case 1:
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"unavailable"}}`))
			case 2:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"message":"bad request"}}`))
			default:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.4-live-test"}]}`))
			}
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		seat := newOAuthSeat(324, "tok-auth-hdr")
		group := &service.Group{ID: 111, Platform: service.PlatformOpenAI}
		repo := &gatewayModelsAccountRepoStub{byGroup: map[int64][]service.Account{group.ID: {seat}}}
		gwSvc := service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		cacheKey := dppsLiveModelsKeyForGroup(group)
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(cacheKey)
		})
		var clockUnix atomic.Int64
		baseTime := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
		clockUnix.Store(baseTime.UnixNano())
		sharedOG := newPinnedCodexTestHandler([]service.Account{seat}, nil, 3).gatewayService
		sharedOG.DppsSetCatalogCacheNow(func() time.Time { return time.Unix(0, clockUnix.Load()) })
		sharedH := &GatewayHandler{
			gatewayService:       gwSvc,
			openAIGatewayService: sharedOG,
			maxAccountSwitches:   3,
		}
		callHTTP := func() (int, string, []string) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &group.ID, Group: group})
			sharedH.Models(c)
			var resp gatewayModelsResponseForTest
			_ = json.Unmarshal(rec.Body.Bytes(), &resp)
			return rec.Code, rec.Header().Get("X-Models-Authoritative"), modelIDsForTest(resp.Data)
		}

		// Cold cache 503 outage returns 200 base list with X-Models-Authoritative: false.
		mode.Store(1)
		code, hdr, ids := callHTTP()
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, "false", hdr)
		require.NotContains(t, ids, "gpt-6.4-live-test")

		// Authoritative recovery sets X-Models-Authoritative: true and includes live slug.
		mode.Store(0)
		code, hdr, ids = callHTTP()
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, "true", hdr)
		require.Contains(t, ids, "gpt-6.4-live-test")

		// Warm-cache 503 serves cached slug but still marks X-Models-Authoritative: false.
		clockUnix.Store(baseTime.Add(10 * time.Minute).UnixNano())
		mode.Store(1)
		code, hdr, ids = callHTTP()
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, "false", hdr)
		require.Contains(t, ids, "gpt-6.4-live-test")

		// Definitive 400 marks X-Models-Authoritative: false and retires entry cleanly.
		clockUnix.Store(baseTime.Add(20 * time.Minute).UnixNano())
		mode.Store(2)
		code, hdr, ids = callHTTP()
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, "false", hdr)
		require.NotContains(t, ids, "gpt-6.4-live-test")
		_, exists := dppsPeekCacheEntryForTest(cacheKey)
		require.False(t, exists)
	})

	t.Run("inactive live-model cache entries retire cleanly on TTL and size cap without evicting active in-flight fences", func(t *testing.T) {
		origNow := dppsLiveModelsNow
		nowVal := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		var nowMu sync.Mutex
		dppsLiveModelsNow = func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return nowVal
		}
		t.Cleanup(func() {
			dppsLiveModelsNow = origNow
			dppsLiveOpenAIModelsCache.Lock()
			dppsLiveOpenAIModelsCache.entries = make(map[dppsLiveModelsCacheKey]*dppsLiveModelsCacheEntry)
			dppsLiveOpenAIModelsCache.Unlock()
		})

		// Seed an in-flight entry and idle entries beyond cap; verify idle entries are evicted before active in-flight ones.
		activeKey := dppsLiveModelsCacheKey{groupID: 90001, platform: service.PlatformOpenAI}
		dppsLiveOpenAIModelsCache.Lock()
		dppsLiveOpenAIModelsCache.entries[activeKey] = &dppsLiveModelsCacheEntry{
			models:      []string{"gpt-6.3-inflight"},
			inFlight:    1,
			lastTouched: nowVal.Add(-2 * time.Hour),
		}
		for i := 0; i < dppsLiveModelsCacheMaxEntries+20; i++ {
			k := dppsLiveModelsCacheKey{groupID: int64(91000 + i), platform: service.PlatformOpenAI}
			dppsLiveOpenAIModelsCache.entries[k] = &dppsLiveModelsCacheEntry{
				models:      []string{"gpt-6.3-idle"},
				lastTouched: nowVal.Add(-time.Duration(i) * time.Second),
			}
		}
		dppsPruneLiveModelsCacheLocked(nowVal, dppsLiveModelsCacheMaxEntries)
		require.LessOrEqual(t, len(dppsLiveOpenAIModelsCache.entries), dppsLiveModelsCacheMaxEntries)
		_, activeStillPresent := dppsLiveOpenAIModelsCache.entries[activeKey]
		require.True(t, activeStillPresent, "active in-flight entry must never be evicted")

		// Bounded admission: 256 idle entries + 257th begin MUST stay <= 256 even while in flight.
		dppsLiveOpenAIModelsCache.entries = make(map[dppsLiveModelsCacheKey]*dppsLiveModelsCacheEntry)
		for i := 0; i < dppsLiveModelsCacheMaxEntries; i++ {
			k := dppsLiveModelsCacheKey{groupID: int64(92000 + i), platform: service.PlatformOpenAI}
			dppsLiveOpenAIModelsCache.entries[k] = &dppsLiveModelsCacheEntry{
				models:      []string{"gpt-6.3-idle"},
				lastTouched: nowVal.Add(-time.Duration(i) * time.Second),
			}
		}
		dppsLiveOpenAIModelsCache.Unlock()
		extraIdleKey := dppsLiveModelsCacheKey{groupID: 99001, platform: service.PlatformOpenAI}
		_, admittedIdle := dppsBeginLiveModelsObservation(extraIdleKey)
		require.True(t, admittedIdle)
		dppsLiveOpenAIModelsCache.Lock()
		require.LessOrEqual(t, len(dppsLiveOpenAIModelsCache.entries), dppsLiveModelsCacheMaxEntries)

		// Bounded admission when all 256 slots are actively in-flight: 257th key is rejected from cache map without evicting in-flight fences.
		dppsLiveOpenAIModelsCache.entries = make(map[dppsLiveModelsCacheKey]*dppsLiveModelsCacheEntry)
		for i := 0; i < dppsLiveModelsCacheMaxEntries; i++ {
			k := dppsLiveModelsCacheKey{groupID: int64(93000 + i), platform: service.PlatformOpenAI}
			dppsLiveOpenAIModelsCache.entries[k] = &dppsLiveModelsCacheEntry{
				models:      []string{"gpt-6.3-busy"},
				inFlight:    1,
				lastTouched: nowVal,
			}
		}
		dppsLiveOpenAIModelsCache.Unlock()
		extraBusyKey := dppsLiveModelsCacheKey{groupID: 99002, platform: service.PlatformOpenAI}
		_, admittedBusy := dppsBeginLiveModelsObservation(extraBusyKey)
		require.False(t, admittedBusy)
		dppsLiveOpenAIModelsCache.Lock()
		require.Equal(t, dppsLiveModelsCacheMaxEntries, len(dppsLiveOpenAIModelsCache.entries))
		_, extraStored := dppsLiveOpenAIModelsCache.entries[extraBusyKey]
		require.False(t, extraStored)

		// Restore single activeKey scenario for TTL retirement check.
		dppsLiveOpenAIModelsCache.entries = map[dppsLiveModelsCacheKey]*dppsLiveModelsCacheEntry{
			activeKey: {
				models:      []string{"gpt-6.3-inflight"},
				inFlight:    1,
				lastTouched: nowVal.Add(-2 * time.Hour),
			},
		}
		dppsLiveOpenAIModelsCache.Unlock()

		// Advance clock past idle TTL; finishing activeKey updates activeKey.lastTouched=nowVal while evicting older idle entries.
		nowMu.Lock()
		nowVal = nowVal.Add(dppsLiveModelsCacheIdleTTL + time.Minute)
		nowMu.Unlock()
		dppsFinishLiveModelsObservation(activeKey)
		dppsLiveOpenAIModelsCache.Lock()
		require.Equal(t, 1, len(dppsLiveOpenAIModelsCache.entries))
		dppsLiveOpenAIModelsCache.Unlock()

		// Advancing clock once more past idle TTL retires activeKey now that inFlight == 0.
		nowMu.Lock()
		nowVal = nowVal.Add(dppsLiveModelsCacheIdleTTL + time.Minute)
		pruneAt := nowVal
		nowMu.Unlock()
		dppsLiveOpenAIModelsCache.Lock()
		dppsPruneLiveModelsCacheLocked(pruneAt, dppsLiveModelsCacheMaxEntries)
		remaining := len(dppsLiveOpenAIModelsCache.entries)
		dppsLiveOpenAIModelsCache.Unlock()
		require.Zero(t, remaining)
	})

	t.Run("257th concurrent observation under full in-flight cache returns indeterminate without exceeding cap or reviving expired entries", func(t *testing.T) {
		origNow := dppsLiveModelsNow
		nowVal := time.Date(2026, 12, 12, 14, 0, 0, 0, time.UTC)
		var nowMu sync.Mutex
		dppsLiveModelsNow = func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return nowVal
		}
		dppsLiveOpenAIModelsCache.Lock()
		saved := dppsLiveOpenAIModelsCache.entries
		dppsLiveOpenAIModelsCache.entries = make(map[dppsLiveModelsCacheKey]*dppsLiveModelsCacheEntry, dppsLiveModelsCacheMaxEntries)
		for i := 0; i < dppsLiveModelsCacheMaxEntries; i++ {
			k := dppsLiveModelsCacheKey{groupID: int64(95000 + i), platform: service.PlatformOpenAI}
			dppsLiveOpenAIModelsCache.entries[k] = &dppsLiveModelsCacheEntry{inFlight: 1, lastTouched: nowVal}
		}
		dppsLiveOpenAIModelsCache.Unlock()
		t.Cleanup(func() {
			dppsLiveModelsNow = origNow
			dppsLiveOpenAIModelsCache.Lock()
			dppsLiveOpenAIModelsCache.entries = saved
			dppsLiveOpenAIModelsCache.Unlock()
		})

		seat := newOAuthSeat(325, "tok-cap")
		group := &service.Group{ID: 99999, Platform: service.PlatformOpenAI}
		var selectorCalls atomic.Int32
		var manifestCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			manifestCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.4-cap"}]}`))
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		ogCfg := &config.Config{RunMode: config.RunModeSimple}
		countingOGRepo := &dppsCountingFailoverRepo{
			codexModelsFailoverAccountRepo: codexModelsFailoverAccountRepo{accounts: []service.Account{seat}},
			calls:                          &selectorCalls,
		}
		ogSvc := service.NewOpenAIGatewayService(countingOGRepo, nil, nil, nil, nil, nil, nil, ogCfg, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		repo := &gatewayModelsAccountRepoStub{byGroup: map[int64][]service.Account{group.ID: {seat}}}
		gwSvc := service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		h := &GatewayHandler{
			gatewayService:       gwSvc,
			openAIGatewayService: ogSvc,
			maxAccountSwitches:   3,
		}
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		apiKey := &service.APIKey{GroupID: &group.ID, Group: group}
		c.Set(string(middleware2.ContextKeyAPIKey), apiKey)
		merged := h.dppsMergeLiveOpenAIModelsHTTP(c, apiKey, service.PlatformOpenAI, []string{"gpt-6.2-sol"})
		require.Equal(t, "false", rec.Header().Get("X-Models-Authoritative"))
		require.NotContains(t, merged, "gpt-6.4-cap")
		require.Zero(t, selectorCalls.Load(), "rejected admission must perform zero selector calls")
		require.Zero(t, manifestCalls.Load(), "rejected admission must perform zero manifest fetch calls")

		dppsLiveOpenAIModelsCache.Lock()
		require.Equal(t, dppsLiveModelsCacheMaxEntries, len(dppsLiveOpenAIModelsCache.entries))
		_, exists := dppsLiveOpenAIModelsCache.entries[dppsLiveModelsKeyForGroup(group)]
		require.False(t, exists)

		// Idle expiry on same key BEFORE touching lastTouched must not resurrect stale slugs during retryable outage.
		expiredKey := dppsLiveModelsKeyForGroup(group)
		dppsLiveOpenAIModelsCache.entries = map[dppsLiveModelsCacheKey]*dppsLiveModelsCacheEntry{
			expiredKey: {
				models:      []string{"gpt-6.4-expired"},
				inFlight:    0,
				lastTouched: nowVal.Add(-(dppsLiveModelsCacheIdleTTL + time.Minute)),
			},
		}
		dppsLiveOpenAIModelsCache.Unlock()

		srv503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv503.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv503.URL)

		rec2 := httptest.NewRecorder()
		c2, _ := gin.CreateTestContext(rec2)
		c2.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		c2.Set(string(middleware2.ContextKeyAPIKey), apiKey)
		merged2 := h.dppsMergeLiveOpenAIModelsHTTP(c2, apiKey, service.PlatformOpenAI, []string{"gpt-6.2-sol"})
		require.Equal(t, "false", rec2.Header().Get("X-Models-Authoritative"))
		require.NotContains(t, merged2, "gpt-6.4-expired")

		_, dupErr, derr1 := dppsDecodeStrictJSONFields([]byte(`{"models":[{"slug":"a"}],"Models":[{"slug":"b"}]}`), []string{"models"})
		require.NoError(t, derr1)
		require.True(t, dupErr)
		_, dupID, derr2 := dppsDecodeStrictJSONFields([]byte(`{"id":"gpt-6.3-astra","ID":"gpt-7"}`), []string{"id"})
		require.NoError(t, derr2)
		require.True(t, dupID)
	})

	t.Run("warm inner openAIModelsCache hit marks X-Models-Authoritative false while DppsServedModelIDs synchronously revalidates", func(t *testing.T) {
		var calls atomic.Int32
		var failUpstream atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			if failUpstream.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"transient 503"}}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if n >= 2 {
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.4-warm-ttl"},{"slug":"gpt-6.4-revalidated"}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.4-warm-ttl"}]}`))
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		seat := newOAuthSeat(391, "tok-warm-ttl")
		group := &service.Group{ID: 191, Platform: service.PlatformOpenAI}
		repo := &gatewayModelsAccountRepoStub{byGroup: map[int64][]service.Account{group.ID: {seat}}}
		gwSvc := service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		sharedOpenAISvc := newPinnedCodexTestHandler([]service.Account{seat}, nil, 3).gatewayService
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(dppsLiveModelsKeyForGroup(group))
		})
		h := &GatewayHandler{
			gatewayService:       gwSvc,
			openAIGatewayService: sharedOpenAISvc,
			maxAccountSwitches:   3,
		}
		call := func() (string, []string) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &group.ID, Group: group})
			merged := h.dppsMergeLiveOpenAIModelsHTTP(c, &service.APIKey{GroupID: &group.ID, Group: group}, service.PlatformOpenAI, []string{"gpt-6.2-sol"})
			return rec.Header().Get("X-Models-Authoritative"), merged
		}

		hdr1, ids1 := call()
		require.Equal(t, "true", hdr1)
		require.Contains(t, ids1, "gpt-6.4-warm-ttl")
		require.EqualValues(t, 1, calls.Load())

		hdr2, ids2 := call()
		require.Equal(t, "false", hdr2)
		require.Contains(t, ids2, "gpt-6.4-warm-ttl")
		require.EqualValues(t, 1, calls.Load())

		// M3: DppsServedModelIDs must synchronously revalidate instead of being starved by warm openAIModelsCache.
		idsReval, evErr := h.DppsServedModelIDs(context.Background(), group)
		require.NoError(t, evErr)
		require.Contains(t, idsReval, "gpt-6.4-revalidated")
		require.EqualValues(t, 2, calls.Load())

		ds := service.NewDppsEventsDataSource(nil, &dppsStaticGroupRepo{groups: []service.Group{*group}}, gwSvc, nil, nil)
		service.SetDppsEventsServedModelsLister(h.DppsServedModelIDs)
		t.Cleanup(func() { service.SetDppsEventsServedModelsLister(nil) })
		listsLive, lerr := ds.GroupModelLists(context.Background())
		require.NoError(t, lerr)
		require.Len(t, listsLive, 1)
		require.False(t, listsLive[0].Unavailable)
		require.Contains(t, listsLive[0].Models, "gpt-6.4-revalidated")

		// M3: if upstream fails during revalidation while cache is warm, DppsServedModelIDs fails closed.
		failUpstream.Store(true)
		listsErr, lerr2 := ds.GroupModelLists(context.Background())
		require.NoError(t, lerr2)
		require.Len(t, listsErr, 1)
		require.True(t, listsErr[0].Unavailable)
		require.Empty(t, listsErr[0].Models)
	})

	t.Run("R15 M3 unpinned multi-OAuth group merges union and marks partial failure non-authoritative", func(t *testing.T) {
		var seat2Fail atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			auth := r.Header.Get("Authorization")
			if strings.Contains(auth, "tok-seat2") {
				if seat2Fail.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = w.Write([]byte(`{"error":{"message":"seat2 503"}}`))
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-seat2"}]}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-seat1"}]}`))
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		seat1 := newOAuthSeat(395, "tok-seat1")
		seat2 := newOAuthSeat(396, "tok-seat2")
		group := &service.Group{ID: 195, Platform: service.PlatformOpenAI}
		repo := &gatewayModelsAccountRepoStub{byGroup: map[int64][]service.Account{group.ID: {seat1, seat2}}}
		gwSvc := service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		openAISvc := newPinnedCodexTestHandler([]service.Account{seat1, seat2}, nil, 3).gatewayService
		t.Cleanup(func() { dppsDeleteCacheEntryForTest(dppsLiveModelsKeyForGroup(group)) })
		h := &GatewayHandler{gatewayService: gwSvc, openAIGatewayService: openAISvc, maxAccountSwitches: 3}

		ids, err := h.DppsServedModelIDs(context.Background(), group)
		require.NoError(t, err)
		require.Contains(t, ids, "gpt-6.3-seat1")
		require.Contains(t, ids, "gpt-6.3-seat2")

		// Partial failure: seat1 succeeds, seat2 returns 503 -> HTTP degrades with X-Models-Authoritative=false, DppsServedModelIDs fails closed.
		seat2Fail.Store(true)
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		merged := h.dppsMergeLiveOpenAIModelsHTTP(c, &service.APIKey{GroupID: &group.ID, Group: group}, service.PlatformOpenAI, []string{"gpt-6.2-sol"})
		require.Equal(t, "false", rec.Header().Get("X-Models-Authoritative"))
		require.Contains(t, merged, "gpt-6.3-seat1")

		_, errPartial := h.DppsServedModelIDs(context.Background(), group)
		require.Error(t, errPartial)
	})

	t.Run("R15 M3 pinned OpenAI revalidates live and fails closed on partial failure", func(t *testing.T) {
		accounts := []service.Account{newPinnedCodexAccount(701, service.StatusActive, true, false)}
		upstream := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{701: `{"data":[{"id":"gpt-6.3-astra"},{"id":"foo_sk-testsecret9999"},{"id":"bar_xai-testsecret9999"}]}`},
		}
		oh := newPinnedCodexTestHandler(accounts, upstream, 3)
		h := &GatewayHandler{openAIGatewayService: oh.gatewayService, maxAccountSwitches: 3}
		pinnedGroup := &service.Group{
			ID:                        701,
			Platform:                  service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{Enabled: true, AccountIDs: []int64{701}},
		}
		// Pinned path rejects underscore-embedded credential slugs when present in response.
		_, badPinnedErr := h.DppsServedModelIDs(context.Background(), pinnedGroup)
		require.Error(t, badPinnedErr)

		// Clean pinned catalog revalidates synchronously on DppsServedModelIDs, then fails closed when upstream errors or partially fails.
		var calls702 atomic.Int32
		var fail702 atomic.Bool
		cleanUpstream := &dppsFuncHTTPUpstream{do: func(_ int64) (*http.Response, error) {
			n := calls702.Add(1)
			if fail702.Load() {
				return &http.Response{StatusCode: http.StatusServiceUnavailable, Status: "503 Service Unavailable", Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"error":{"message":"503"}}`))}, nil
			}
			body := `{"data":[{"id":"gpt-6.3-astra"}]}`
			if n >= 2 {
				body = `{"data":[{"id":"gpt-6.3-astra"},{"id":"gpt-6.3-reval"}]}`
			}
			return &http.Response{StatusCode: http.StatusOK, Status: "200 OK", Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
		}}
		cleanAccs := []service.Account{newPinnedCodexAccount(702, service.StatusActive, true, false)}
		hClean := &GatewayHandler{openAIGatewayService: dppsNewCustomPinnedOpenAISvc(cleanAccs, cleanUpstream), maxAccountSwitches: 3}
		cleanGroup := &service.Group{
			ID:                        702,
			Platform:                  service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{Enabled: true, AccountIDs: []int64{702}},
		}
		idsLive, errLive := hClean.DppsServedModelIDs(context.Background(), cleanGroup)
		require.NoError(t, errLive)
		require.Equal(t, []string{"gpt-6.3-astra"}, idsLive)

		idsReval, errReval := hClean.DppsServedModelIDs(context.Background(), cleanGroup)
		require.NoError(t, errReval)
		require.Equal(t, []string{"gpt-6.3-astra", "gpt-6.3-reval"}, idsReval)
		require.EqualValues(t, 2, calls702.Load())

		fail702.Store(true)
		_, errDown := hClean.DppsServedModelIDs(context.Background(), cleanGroup)
		require.Error(t, errDown)

		// Partial pinned failure: Account 704 succeeds, Account 705 returns 503 -> HTTP marks non-authoritative, DppsServedModelIDs fails closed.
		partUpstream := &codexModelsPinnedHTTPUpstream{
			bodies:   map[int64]string{704: `{"data":[{"id":"gpt-6.3-pin1"}]}`},
			statuses: map[int64]int{705: http.StatusServiceUnavailable},
		}
		partAccs := []service.Account{
			newPinnedCodexAccount(704, service.StatusActive, true, false),
			newPinnedCodexAccount(705, service.StatusActive, true, false),
		}
		ohPart := newPinnedCodexTestHandler(partAccs, partUpstream, 3)
		hPart := &GatewayHandler{openAIGatewayService: ohPart.gatewayService, maxAccountSwitches: 3}
		partGroup := &service.Group{
			ID:                        704,
			Platform:                  service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{Enabled: true, AccountIDs: []int64{704, 705}},
		}
		recPart := httptest.NewRecorder()
		cPart, _ := gin.CreateTestContext(recPart)
		cPart.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		cPart.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &partGroup.ID, Group: partGroup})
		hPart.Models(cPart)
		require.Equal(t, http.StatusOK, recPart.Code)
		require.Equal(t, "false", recPart.Header().Get("X-Models-Authoritative"))
		_, partEvErr := hPart.DppsServedModelIDs(context.Background(), partGroup)
		require.Error(t, partEvErr)

		// Unpinned manifest + available list reject underscore-prefixed credential slugs.
		for _, cred := range []string{
			"foo_sk-1234567890",
			"bar_xai-1234567890",
			"m_github_pat_11ABCDEF1234567890",
			"x_nsin_1234567890",
			"y_aizaSyA12345678901234",
		} {
			require.False(t, dppsIsValidServedSlug(cred), "must reject credential slug %q", cred)
		}
		require.True(t, dppsIsValidServedSlug("gpt-6.3_astra"))
		filtered := dppsFilterNonCredentialIDs([]string{"gpt-6.3-astra", "foo_sk-1234567890", "bar_github_pat_11ABCDEF1234567890"})
		require.Equal(t, []string{"gpt-6.3-astra"}, filtered)

		credSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"models":[{"slug":"foo_sk-1234567890"}]}`))
		}))
		defer credSrv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", credSrv.URL)
		seatCred := newOAuthSeat(703, "tok-cred-slug")
		ohCred := newPinnedCodexTestHandler([]service.Account{seatCred}, nil, 3)
		hCred := &GatewayHandler{openAIGatewayService: ohCred.gatewayService, maxAccountSwitches: 3}
		_, credErr := hCred.DppsServedModelIDs(context.Background(), &service.Group{ID: 703, Platform: service.PlatformOpenAI})
		require.Error(t, credErr)
	})
}

type dppsFuncHTTPUpstream struct {
	service.HTTPUpstream
	do func(accountID int64) (*http.Response, error)
}

func (f *dppsFuncHTTPUpstream) Do(_ *http.Request, _ string, accountID int64, _ int) (*http.Response, error) {
	return f.do(accountID)
}

func dppsNewCustomPinnedOpenAISvc(accounts []service.Account, upstream service.HTTPUpstream) *service.OpenAIGatewayService {
	return service.NewOpenAIGatewayService(
		codexModelsFailoverAccountRepo{accounts: accounts},
		nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple},
		nil, nil, nil, nil, nil, upstream,
		nil, nil, nil, nil, nil, nil, nil, nil,
	)
}

func TestDppsPinnedOpenAIModelsHTTP_FreshnessAndCredentialFiltering(t *testing.T) {
	gin.SetMode(gin.TestMode)
	seat := newPinnedCodexAccount(714, service.StatusActive, true, false)
	credOwned := "foo_sk-1234567890"
	upstream := &codexModelsPinnedHTTPUpstream{
		bodies: map[int64]string{
			714: `{"object":"list","extra_root":"drop","data":[{"id":"gpt-6.3-astra","created":123,"owned_by":"provider","extra_secret":"` + credOwned + `"},{"id":"gpt-6.3-credowned","owned_by":"` + credOwned + `"},{"id":"foo_sk-1234567890"},{"id":"` + "sk_live_" + `00000000"}]}`,
		},
	}
	oh := newPinnedCodexTestHandler([]service.Account{seat}, upstream, 3)
	h := &GatewayHandler{openAIGatewayService: oh.gatewayService, maxAccountSwitches: 3}
	grp := &service.Group{
		ID:       714,
		Platform: service.PlatformOpenAI,
		CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
			Enabled:    true,
			AccountIDs: []int64{714},
		},
	}

	w1 := httptest.NewRecorder()
	c1, _ := gin.CreateTestContext(w1)
	c1.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	c1.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
	h.Models(c1)
	require.Equal(t, http.StatusOK, w1.Code, w1.Body.String())
	// Incomplete upstream payload (dirty items dropped) must not claim X-Models-Authoritative=true.
	require.Equal(t, "false", w1.Header().Get("X-Models-Authoritative"))
	etag := w1.Header().Get("ETag")
	require.NotEmpty(t, etag)
	// H4d: arbitrary extra fields are stripped and owned_by is always constant "openai".
	require.NotContains(t, w1.Body.String(), "extra_secret")
	require.NotContains(t, w1.Body.String(), "extra_root")
	require.NotContains(t, w1.Body.String(), credOwned)
	var payload struct {
		Data []struct {
			ID      string `json:"id"`
			Object  string `json:"object"`
			Created int64  `json:"created"`
			OwnedBy string `json:"owned_by"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w1.Body.Bytes(), &payload))
	require.Len(t, payload.Data, 2)
	require.Equal(t, "gpt-6.3-astra", payload.Data[0].ID)
	require.Equal(t, "openai", payload.Data[0].OwnedBy)
	require.EqualValues(t, 123, payload.Data[0].Created)
	require.Equal(t, "gpt-6.3-credowned", payload.Data[1].ID)
	require.Equal(t, "openai", payload.Data[1].OwnedBy)
	require.Equal(t, []int64{714}, upstream.accountIDs())

	// Clean live upstream response with zero dropped items asserts X-Models-Authoritative=true and constant owned_by="openai".
	cleanSeat := newPinnedCodexAccount(716, service.StatusActive, true, false)
	cleanUpstream := &codexModelsPinnedHTTPUpstream{
		bodies: map[int64]string{
			716: `{"object":"list","data":[{"id":"gpt-6.3-astra","created":123,"owned_by":"arbitrary-vendor","extra_secret":"` + credOwned + `"}]}`,
		},
	}
	cleanHandler := &GatewayHandler{openAIGatewayService: newPinnedCodexTestHandler([]service.Account{cleanSeat}, cleanUpstream, 3).gatewayService, maxAccountSwitches: 3}
	cleanGrp := &service.Group{
		ID:       716,
		Platform: service.PlatformOpenAI,
		CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
			Enabled:    true,
			AccountIDs: []int64{716},
		},
	}
	wc := httptest.NewRecorder()
	cc, _ := gin.CreateTestContext(wc)
	cc.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	cc.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &cleanGrp.ID, Group: cleanGrp})
	cleanHandler.Models(cc)
	require.Equal(t, http.StatusOK, wc.Code, wc.Body.String())
	require.Equal(t, "true", wc.Header().Get("X-Models-Authoritative"))
	require.NotContains(t, wc.Body.String(), "extra_secret")
	require.Contains(t, wc.Body.String(), `"owned_by":"openai"`)
	require.NotContains(t, wc.Body.String(), "arbitrary-vendor")

	// H4c: upstream error returns fixed public message without leaking upstream error text or secrets.
	errSeat := newPinnedCodexAccount(715, service.StatusActive, true, false)
	errUp := &dppsFuncHTTPUpstream{do: func(_ int64) (*http.Response, error) {
		return nil, errors.New("dial tcp 10.0.0.5:443 failed secret " + credOwned)
	}}
	hErr := &GatewayHandler{openAIGatewayService: dppsNewCustomPinnedOpenAISvc([]service.Account{errSeat}, errUp), maxAccountSwitches: 3}
	errGrp := &service.Group{
		ID:       715,
		Platform: service.PlatformOpenAI,
		CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
			Enabled:    true,
			AccountIDs: []int64{715},
		},
	}
	wErr := httptest.NewRecorder()
	cErr, _ := gin.CreateTestContext(wErr)
	cErr.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	cErr.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &errGrp.ID, Group: errGrp})
	hErr.Models(cErr)
	require.Equal(t, http.StatusBadGateway, wErr.Code)
	require.NotContains(t, wErr.Body.String(), credOwned)
	require.NotContains(t, wErr.Body.String(), "10.0.0.5")
	require.Contains(t, wErr.Body.String(), "Failed to fetch upstream OpenAI models")

	w2 := httptest.NewRecorder()
	c2, _ := gin.CreateTestContext(w2)
	c2.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	c2.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
	h.Models(c2)
	require.Equal(t, http.StatusOK, w2.Code)
	require.Equal(t, "false", w2.Header().Get("X-Models-Authoritative"))
	require.Equal(t, etag, w2.Header().Get("ETag"))
	require.Equal(t, []int64{714}, upstream.accountIDs())

	w3 := httptest.NewRecorder()
	c3, _ := gin.CreateTestContext(w3)
	c3.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	c3.Request.Header.Set("If-None-Match", etag)
	c3.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
	h.Models(c3)
	require.Equal(t, http.StatusNotModified, w3.Code)
	require.Equal(t, "false", w3.Header().Get("X-Models-Authoritative"))
	require.Equal(t, []int64{714}, upstream.accountIDs())

	w4 := httptest.NewRecorder()
	c4, _ := gin.CreateTestContext(w4)
	c4.Params = gin.Params{{Key: "model", Value: "gpt-6.3-astra"}}
	c4.Request = httptest.NewRequest(http.MethodGet, "/v1/models/gpt-6.3-astra", nil)
	c4.Request.Header.Set("If-None-Match", etag)
	c4.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
	h.Models(c4)
	require.Equal(t, http.StatusOK, w4.Code, w4.Body.String())
	require.Equal(t, "false", w4.Header().Get("X-Models-Authoritative"))
	var single struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(w4.Body.Bytes(), &single))
	require.Equal(t, "gpt-6.3-astra", single.ID)

	// Short (<4 byte) effective custom authentication header values must be filtered on exact match on both cold and warm GET /v1/models.
	shortSeat := newPinnedCodexAccount(720, service.StatusActive, true, false)
	shortSeat.Credentials["header_override_enabled"] = true
	shortSeat.Credentials["header_overrides"] = map[string]string{"x-tenant-auth": "k9x"}
	var shortCalls atomic.Int32
	var gotTenantHeader atomic.Value
	shortUp := &dppsScriptedUpstream{fn: func(req *http.Request) (*http.Response, error) {
		shortCalls.Add(1)
		for k, vs := range req.Header {
			if strings.EqualFold(k, "x-tenant-auth") && len(vs) > 0 {
				gotTenantHeader.Store(vs[0])
			}
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"object":"list","data":[{"id":"k9x","created":1,"owned_by":"openai"},{"id":"gpt-6.3-astra","created":2,"owned_by":"openai"}]}`)),
		}, nil
	}}
	shortSvc := dppsNewCustomPinnedOpenAISvc([]service.Account{shortSeat}, shortUp)
	shortHandler := &GatewayHandler{openAIGatewayService: shortSvc, maxAccountSwitches: 3}
	shortGrp := &service.Group{
		ID:       720,
		Platform: service.PlatformOpenAI,
		CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
			Enabled:    true,
			AccountIDs: []int64{720},
		},
	}
	doShortHTTP := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		ctxGin, _ := gin.CreateTestContext(rec)
		ctxGin.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		ctxGin.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &shortGrp.ID, Group: shortGrp})
		shortHandler.Models(ctxGin)
		return rec
	}
	recShortCold := doShortHTTP()
	require.Equal(t, http.StatusOK, recShortCold.Code, recShortCold.Body.String())
	require.Equal(t, "k9x", gotTenantHeader.Load())
	require.Equal(t, "false", recShortCold.Header().Get("X-Models-Authoritative"))
	require.Contains(t, recShortCold.Body.String(), `"gpt-6.3-astra"`)
	require.NotContains(t, recShortCold.Body.String(), `"k9x"`)
	recShortWarm := doShortHTTP()
	require.Equal(t, http.StatusOK, recShortWarm.Code, recShortWarm.Body.String())
	require.Equal(t, "false", recShortWarm.Header().Get("X-Models-Authoritative"))
	require.Contains(t, recShortWarm.Body.String(), `"gpt-6.3-astra"`)
	require.NotContains(t, recShortWarm.Body.String(), `"k9x"`)
	require.EqualValues(t, 1, shortCalls.Load())
}

type dppsHookListRepo struct {
	codexModelsFailoverAccountRepo
	onList func()
}

func (r *dppsHookListRepo) ListByGroup(ctx context.Context, groupID int64) ([]service.Account, error) {
	if r.onList != nil {
		r.onList()
	}
	return r.codexModelsFailoverAccountRepo.ListByGroup(ctx, groupID)
}

func TestDppsPinnedOpenAIModelsHTTP_OverlappingRejectionBlocksRetiredBody(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("delayed_200_superseded_by_definitive_403_returns_503_without_retired_body", func(t *testing.T) {
		seat := newPinnedCodexAccount(721, service.StatusActive, true, false)
		grp := &service.Group{
			ID:       721,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{721},
			},
		}
		started200 := make(chan struct{})
		release200 := make(chan struct{})
		var releaseOnce sync.Once
		closeRelease := func() {
			releaseOnce.Do(func() { close(release200) })
		}
		defer closeRelease()

		var callNum atomic.Int32
		up := &dppsScriptedUpstream{fn: func(_ *http.Request) (*http.Response, error) {
			if callNum.Add(1) == 1 {
				close(started200)
				<-release200
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"object":"list","data":[{"id":"gpt-6.3-retired","owned_by":"openai"}]}`)),
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusForbidden,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"forbidden"}}`)),
			}, nil
		}}
		svc := dppsNewCustomPinnedOpenAISvc([]service.Account{seat}, up)
		h := &GatewayHandler{openAIGatewayService: svc, maxAccountSwitches: 3}

		rec1 := httptest.NewRecorder()
		done1 := make(chan struct{})
		go func() {
			defer close(done1)
			c1, _ := gin.CreateTestContext(rec1)
			c1.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			c1.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
			h.Models(c1)
		}()
		<-started200

		_, _, _, liveErr := svc.DppsFetchPinnedOpenAIModelsListLive(context.Background(), grp, 3)
		require.Error(t, liveErr)

		closeRelease()
		<-done1
		require.Equal(t, http.StatusServiceUnavailable, rec1.Code, rec1.Body.String())
		require.Equal(t, "false", rec1.Header().Get("X-Models-Authoritative"))
		require.NotContains(t, rec1.Body.String(), "gpt-6.3-retired")
	})

	t.Run("delayed_304_superseded_by_definitive_403_returns_503_without_retired_body", func(t *testing.T) {
		seat := newPinnedCodexAccount(722, service.StatusActive, true, false)
		grp := &service.Group{
			ID:       722,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{722},
			},
		}
		var clockUnix atomic.Int64
		baseTime := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
		clockUnix.Store(baseTime.UnixNano())

		started304 := make(chan struct{})
		release304 := make(chan struct{})
		var releaseOnce sync.Once
		closeRelease := func() {
			releaseOnce.Do(func() { close(release304) })
		}
		defer closeRelease()

		r1bRepoEntered := make(chan struct{})
		var trackR1b atomic.Bool
		repo := &dppsHookListRepo{
			codexModelsFailoverAccountRepo: codexModelsFailoverAccountRepo{accounts: []service.Account{seat}},
			onList: func() {
				if trackR1b.CompareAndSwap(true, false) {
					close(r1bRepoEntered)
				}
			},
		}
		var calls atomic.Int32
		var gotIfNoneMatch atomic.Value
		up := &dppsScriptedUpstream{fn: func(req *http.Request) (*http.Response, error) {
			n := calls.Add(1)
			switch n {
			case 1:
				h1 := make(http.Header)
				h1.Set("Content-Type", "application/json")
				h1.Set("ETag", `"up-v1"`)
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     h1,
					Body:       io.NopCloser(strings.NewReader(`{"object":"list","data":[{"id":"gpt-6.3-retired","owned_by":"openai"}]}`)),
				}, nil
			case 2:
				gotIfNoneMatch.Store(req.Header.Get("If-None-Match"))
				close(started304)
				<-release304
				return &http.Response{
					StatusCode: http.StatusNotModified,
					Header:     http.Header{},
					Body:       io.NopCloser(strings.NewReader("")),
				}, nil
			default:
				return &http.Response{
					StatusCode: http.StatusForbidden,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"forbidden"}}`)),
				}, nil
			}
		}}
		svc := service.NewOpenAIGatewayService(
			repo,
			nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple},
			nil, nil, nil, nil, nil, up,
			nil, nil, nil, nil, nil, nil, nil, nil,
		)
		svc.DppsSetCatalogCacheNow(func() time.Time { return time.Unix(0, clockUnix.Load()) })
		h := &GatewayHandler{openAIGatewayService: svc, maxAccountSwitches: 3}

		// Warm v1 cache.
		recWarm := httptest.NewRecorder()
		cWarm, _ := gin.CreateTestContext(recWarm)
		cWarm.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		cWarm.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
		h.Models(cWarm)
		require.Equal(t, http.StatusOK, recWarm.Code)
		require.Contains(t, recWarm.Body.String(), `"gpt-6.3-retired"`)

		// Stale read triggers background refreshAsync sending If-None-Match: "up-v1".
		clockUnix.Store(baseTime.Add(2 * time.Minute).UnixNano())
		recStale := httptest.NewRecorder()
		cStale, _ := gin.CreateTestContext(recStale)
		cStale.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		cStale.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
		h.Models(cStale)
		require.Equal(t, http.StatusOK, recStale.Code)
		<-started304

		// Advance past staleUntil so an HTTP GET /v1/models caller misses cache and joins the in-flight 304 singleflight.
		clockUnix.Store(baseTime.Add(2 * time.Hour).UnixNano())
		trackR1b.Store(true)
		rec1b := httptest.NewRecorder()
		done1b := make(chan struct{})
		go func() {
			defer close(done1b)
			c1b, _ := gin.CreateTestContext(rec1b)
			c1b.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			c1b.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
			h.Models(c1b)
		}()
		<-r1bRepoEntered
		time.Sleep(15 * time.Millisecond)

		// Concurrent forceLive fetch receives definitive 403 and invalidates cache with keyRejectedSeq.
		_, _, _, liveErr := svc.DppsFetchPinnedOpenAIModelsListLive(context.Background(), grp, 3)
		require.Error(t, liveErr)

		// Unblock delayed 304: HTTP GET /v1/models waiter must receive 503 and NOT gpt-6.3-retired.
		closeRelease()
		<-done1b
		require.Equal(t, `"up-v1"`, gotIfNoneMatch.Load())
		require.EqualValues(t, 3, calls.Load())
		require.Equal(t, http.StatusServiceUnavailable, rec1b.Code, rec1b.Body.String())
		require.Equal(t, "false", rec1b.Header().Get("X-Models-Authoritative"))
		require.NotContains(t, rec1b.Body.String(), "gpt-6.3-retired")
	})

	for _, tc := range []struct {
		name     string
		idBase   int64
		bSucceed bool
	}{
		{name: "multi_account_a_rejected_while_b_delayed_200_omits_retired_a", idBase: 723, bSucceed: true},
		{name: "multi_account_a_rejected_while_b_delayed_503_returns_503", idBase: 725, bSucceed: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seatA := newPinnedCodexAccount(tc.idBase, service.StatusActive, true, false)
			seatB := newPinnedCodexAccount(tc.idBase+1, service.StatusActive, true, false)
			grp := &service.Group{
				ID:       tc.idBase,
				Platform: service.PlatformOpenAI,
				CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
					Enabled:    true,
					AccountIDs: []int64{seatA.ID, seatB.ID},
				},
			}
			aDone := make(chan struct{})
			startedB := make(chan struct{})
			releaseB := make(chan struct{})
			var relBOnce sync.Once
			closeB := func() { relBOnce.Do(func() { close(releaseB) }) }
			defer closeB()

			var callsA, callsB atomic.Int32
			wantAuthB := "sk-pinned-" + fmt.Sprintf("%d", seatB.ID)
			up := &dppsScriptedUpstream{fn: func(req *http.Request) (*http.Response, error) {
				if strings.Contains(req.Header.Get("Authorization"), wantAuthB) {
					n := callsB.Add(1)
					if n == 1 {
						close(startedB)
						<-releaseB
					}
					if tc.bSucceed {
						return &http.Response{
							StatusCode: http.StatusOK,
							Header:     http.Header{"Content-Type": []string{"application/json"}},
							Body:       io.NopCloser(strings.NewReader(`{"object":"list","data":[{"id":"gpt-6.3-live-b","owned_by":"openai"}]}`)),
						}, nil
					}
					return &http.Response{
						StatusCode: http.StatusServiceUnavailable,
						Header:     http.Header{"Content-Type": []string{"application/json"}},
						Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"unavailable"}}`)),
					}, nil
				}
				if callsA.Add(1) == 1 {
					close(aDone)
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{"application/json"}},
						Body:       io.NopCloser(strings.NewReader(`{"object":"list","data":[{"id":"gpt-6.3-retired-a","owned_by":"openai"}]}`)),
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusForbidden,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"forbidden"}}`)),
				}, nil
			}}
			svc := dppsNewCustomPinnedOpenAISvc([]service.Account{seatA, seatB}, up)
			h := &GatewayHandler{openAIGatewayService: svc, maxAccountSwitches: 3}

			rec := httptest.NewRecorder()
			doneHTTP := make(chan struct{})
			go func() {
				defer close(doneHTTP)
				c, _ := gin.CreateTestContext(rec)
				c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
				c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
				h.Models(c)
			}()
			<-aDone
			<-startedB
			time.Sleep(20 * time.Millisecond)

			liveResp, _, liveAuth, liveErr := svc.DppsFetchPinnedOpenAIModelsListLive(context.Background(), grp, 3)
			if tc.bSucceed {
				require.NoError(t, liveErr)
				require.False(t, liveAuth)
				require.NotContains(t, string(liveResp.Body), "gpt-6.3-retired-a")
			} else {
				require.Error(t, liveErr)
			}

			closeB()
			<-doneHTTP
			require.Equal(t, "false", rec.Header().Get("X-Models-Authoritative"))
			require.NotContains(t, rec.Body.String(), "gpt-6.3-retired-a")
			if tc.bSucceed {
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				require.Contains(t, rec.Body.String(), `"gpt-6.3-live-b"`)
			} else {
				require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
			}
		})
	}
}

type dppsStaticGroupRepo struct {
	service.GroupRepository
	groups []service.Group
}

func (r *dppsStaticGroupRepo) ListActive(context.Context) ([]service.Group, error) {
	return append([]service.Group(nil), r.groups...), nil
}

func TestDppsPinnedOpenAIModelsHTTP_AmbiguousCaseFoldedKeysAndNilService(t *testing.T) {
	// Ambiguous "id"/"ID" entries and duplicate root "Data" must drop "ID"-only items, keep exact "id" non-authoritative on HTTP, and fail closed on events path.
	for _, tc := range []struct {
		name    string
		groupID int64
		body    string
		wantIDs []string
	}{
		{
			name:    "ambiguous_id_ID_entry",
			groupID: 717,
			body:    `{"object":"list","data":[{"id":"gpt-6.3-astra"},{"id":"gpt-6.3-bad","ID":"gpt-6.3-evil"}]}`,
			wantIDs: []string{"gpt-6.3-astra", "gpt-6.3-bad"},
		},
		{
			name:    "duplicate_root_Data_key",
			groupID: 718,
			body:    `{"object":"list","Data":[{"id":"gpt-6.3-dup"}],"data":[{"id":"gpt-6.3-astra"}]}`,
			wantIDs: []string{"gpt-6.3-astra"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seat := newPinnedCodexAccount(tc.groupID, service.StatusActive, true, false)
			upstream := &codexModelsPinnedHTTPUpstream{bodies: map[int64]string{tc.groupID: tc.body}}
			oh := newPinnedCodexTestHandler([]service.Account{seat}, upstream, 3)
			h := &GatewayHandler{openAIGatewayService: oh.gatewayService, maxAccountSwitches: 3}
			grp := &service.Group{
				ID:       tc.groupID,
				Platform: service.PlatformOpenAI,
				CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
					Enabled:    true,
					AccountIDs: []int64{tc.groupID},
				},
			}
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
			h.Models(c)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.Equal(t, "false", w.Header().Get("X-Models-Authoritative"))
			var out struct {
				Data []struct {
					ID string `json:"id"`
				} `json:"data"`
			}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
			gotIDs := make([]string, 0, len(out.Data))
			for _, it := range out.Data {
				gotIDs = append(gotIDs, it.ID)
			}
			require.Equal(t, tc.wantIDs, gotIDs)

			_, evErr := h.DppsServedModelIDs(context.Background(), grp)
			require.Error(t, evErr)
		})
	}

	// Direct projection filter drops "ID"-only entries without lowercase "id" and marks incomplete.
	filtered, complete, ok := dppsFilterPinnedOpenAIModelsResponse(&service.OpenAIModelsResponse{
		Body: []byte(`{"object":"list","data":[{"id":"gpt-6.3-astra"},{"ID":"gpt-6.3-idonly"}]}`),
	})
	require.True(t, ok)
	require.False(t, complete)
	var projOut struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(filtered.Body, &projOut))
	require.Len(t, projOut.Data, 1)
	require.Equal(t, "gpt-6.3-astra", projOut.Data[0].ID)

	// Unpinned OpenAI group with nil openAIGatewayService must return authoritative=false, filter credentials,
	// and fail closed on DppsServedModelIDs for both pinned and unpinned OpenAI groups.
	unpinnedGrp := &service.Group{ID: 719, Platform: service.PlatformOpenAI}
	apiKey := &service.APIKey{GroupID: &unpinnedGrp.ID, Group: unpinnedGrp}
	merged, auth := (&GatewayHandler{openAIGatewayService: nil}).dppsMergeLiveOpenAIModelsWithStatus(
		context.Background(),
		apiKey,
		service.PlatformOpenAI,
		[]string{"gpt-6.3-astra", "sk_live_" + "0000111122223333"},
	)
	require.False(t, auth)
	require.Equal(t, []string{"gpt-6.3-astra"}, merged)

	nilSvcHandler := &GatewayHandler{openAIGatewayService: nil}
	_, errUnpinned := nilSvcHandler.DppsServedModelIDs(context.Background(), unpinnedGrp)
	require.Error(t, errUnpinned)
	pinnedNilGrp := &service.Group{
		ID:       720,
		Platform: service.PlatformOpenAI,
		CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
			Enabled:    true,
			AccountIDs: []int64{1},
		},
	}
	_, errPinned := nilSvcHandler.DppsServedModelIDs(context.Background(), pinnedNilGrp)
	require.Error(t, errPinned)

	// Reflected opaque account credentials (without known prefix) must be stripped from both unpinned OAuth live manifests and pinned OpenAI responses.
	t.Run("reflected_opaque_account_credential_filtered_and_per_account_completeness_isolated", func(t *testing.T) {
		opaqueOAuthTok := "alpha-9988-opaque-slug"
		oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"models":[{"slug":"gpt-6.3-astra"},{"slug":%q}]}`, opaqueOAuthTok)
		}))
		defer oauthSrv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", oauthSrv.URL)

		oauthSeat := newPinnedCodexAccount(721, service.StatusActive, true, false)
		oauthSeat.Type = service.AccountTypeOAuth
		oauthSeat.Credentials = map[string]any{"access_token": opaqueOAuthTok, "chatgpt_account_id": "acct-opaque"}
		oauthRepo := &codexModelsFailoverAccountRepo{accounts: []service.Account{oauthSeat}}
		oauthOG := service.NewOpenAIGatewayService(oauthRepo, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		oauthHandler := &GatewayHandler{openAIGatewayService: oauthOG, maxAccountSwitches: 3}
		oauthGrp := &service.Group{ID: 721, Platform: service.PlatformOpenAI}
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(dppsLiveModelsKeyForGroup(oauthGrp))
		})
		_, oauthErr := oauthHandler.DppsServedModelIDs(context.Background(), oauthGrp)
		require.Error(t, oauthErr)

		// Pinned OpenAI upstream reflecting opaque api_key must strip it and mark non-authoritative.
		opaqueAPIKey := "beta-7766-custom-key"
		pinnedSeatA := newPinnedCodexAccount(722, service.StatusActive, true, false)
		pinnedSeatA.Credentials = map[string]any{"api_key": opaqueAPIKey, "base_url": "https://upstream.example/v1"}
		pinnedSeatB := newPinnedCodexAccount(723, service.StatusActive, true, false)
		pinnedSeatB.Credentials = map[string]any{"api_key": "gamma-5544-clean-key", "base_url": "https://upstream.example/v1"}
		upstream := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				// Seat A returns ambiguous entry + reflected api_key (normalizes identically to Seat B's clean response).
				722: fmt.Sprintf(`{"object":"list","data":[{"id":"gpt-6.3-astra","ID":"evil"},{"id":%q}]}`, opaqueAPIKey),
				723: `{"object":"list","data":[{"id":"gpt-6.3-astra"}]}`,
			},
		}
		ohAB := newPinnedCodexTestHandler([]service.Account{pinnedSeatA, pinnedSeatB}, upstream, 3)
		hAB := &GatewayHandler{openAIGatewayService: ohAB.gatewayService, maxAccountSwitches: 3}
		grpA := &service.Group{
			ID:       722,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{722},
			},
		}
		grpB := &service.Group{
			ID:       723,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{723},
			},
		}

		// Prime A (incomplete + reflected secret stripped), then fetch clean B (identical normalized body/ETag),
		// then verify A remains incomplete/non-authoritative when re-queried synchronously.
		wa1 := httptest.NewRecorder()
		ca1, _ := gin.CreateTestContext(wa1)
		ca1.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		ca1.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grpA.ID, Group: grpA})
		hAB.Models(ca1)
		require.Equal(t, http.StatusOK, wa1.Code)
		require.Equal(t, "false", wa1.Header().Get("X-Models-Authoritative"))
		require.NotContains(t, wa1.Body.String(), opaqueAPIKey)

		wb := httptest.NewRecorder()
		cb, _ := gin.CreateTestContext(wb)
		cb.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		cb.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grpB.ID, Group: grpB})
		hAB.Models(cb)
		require.Equal(t, http.StatusOK, wb.Code)
		require.Equal(t, "true", wb.Header().Get("X-Models-Authoritative"))

		_, evErrA := hAB.DppsServedModelIDs(context.Background(), grpA)
		require.Error(t, evErrA)
	})

	t.Run("delegated_shadow_oauth_and_header_secrets_never_cached_or_exposed", func(t *testing.T) {
		opaqueParentTok := "OpaqueDelegatedToken7711"
		opaqueAcctHeader := "acct-delegated-8822"
		var capturedAuth, capturedAcctID atomic.Value
		oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			capturedAuth.Store(r.Header.Get("Authorization"))
			capturedAcctID.Store(r.Header.Get("ChatGPT-Account-ID"))
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"models":[{"slug":"gpt-6.3-safe"},{"slug":%q},{"slug":%q}]}`, opaqueParentTok, opaqueAcctHeader)
		}))
		defer oauthSrv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", oauthSrv.URL)

		parentID := int64(730)
		parentSeat := newPinnedCodexAccount(parentID, service.StatusActive, true, false)
		parentSeat.Type = service.AccountTypeOAuth
		parentSeat.Credentials = map[string]any{
			"access_token":       opaqueParentTok,
			"chatgpt_account_id": opaqueAcctHeader,
		}
		shadowSeat := newPinnedCodexAccount(731, service.StatusActive, true, false)
		shadowSeat.Type = service.AccountTypeOAuth
		shadowSeat.ParentAccountID = &parentID
		shadowSeat.Credentials = map[string]any{}
		require.True(t, shadowSeat.IsShadow())

		repo := &dppsDelegatedTestRepo{
			codexModelsFailoverAccountRepo: codexModelsFailoverAccountRepo{accounts: []service.Account{shadowSeat}},
			byID: map[int64]service.Account{
				parentID:      parentSeat,
				shadowSeat.ID: shadowSeat,
			},
		}
		og := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		h := &GatewayHandler{
			gatewayService:       service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
			openAIGatewayService: og,
			maxAccountSwitches:   3,
		}
		grp := &service.Group{ID: 731, Platform: service.PlatformOpenAI}
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(dppsLiveModelsKeyForGroup(grp))
		})

		// Cold and warm DppsFetchCodexModelsManifestWithCompleteness must sanitize before caching and mark incomplete.
		for _, forceLive := range []bool{true, false} {
			resp, _, complete, err := og.DppsFetchCodexModelsManifestWithCompleteness(context.Background(), &shadowSeat, "", "", forceLive)
			require.NoError(t, err)
			require.False(t, complete)
			require.Contains(t, string(resp.Body), "gpt-6.3-safe")
			require.NotContains(t, string(resp.Body), opaqueParentTok)
			require.NotContains(t, string(resp.Body), opaqueAcctHeader)
		}
		require.Equal(t, "Bearer "+opaqueParentTok, capturedAuth.Load())
		require.Equal(t, opaqueAcctHeader, capturedAcctID.Load())

		// Clear live-models handler cache so HTTP /v1/models exercises cold then warm service reads.
		dppsDeleteCacheEntryForTest(dppsLiveModelsKeyForGroup(grp))
		for i := 0; i < 2; i++ {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
			h.Models(c)
			require.Equal(t, http.StatusOK, w.Code)
			require.Equal(t, "false", w.Header().Get("X-Models-Authoritative"))
			require.Contains(t, w.Body.String(), "gpt-6.3-safe")
			require.NotContains(t, w.Body.String(), opaqueParentTok)
			require.NotContains(t, w.Body.String(), opaqueAcctHeader)
		}

		// DppsServedModelIDs must fail closed (partial/non-authoritative manifest).
		_, evErr := h.DppsServedModelIDs(context.Background(), grp)
		require.Error(t, evErr)
	})

	t.Run("overlapping_same_account_pinned_refreshes_and_304_preserve_exact_completeness", func(t *testing.T) {
		sameKey := "aaaa-same-test-1111"
		sameSeat := newPinnedCodexAccount(740, service.StatusActive, true, false)
		sameSeat.Credentials = map[string]any{"api_key": sameKey, "base_url": "https://same-acct.example/v1"}
		upstream := &dppsScriptedUpstream{}
		og := service.NewOpenAIGatewayService(
			codexModelsFailoverAccountRepo{accounts: []service.Account{sameSeat}},
			nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil,
			upstream,
			nil, nil, nil, nil, nil, nil, nil, nil,
		)
		grp := &service.Group{
			ID:       740,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{740},
			},
		}

		cleanBody := `{"object":"list","data":[{"id":"gpt-6.3-same"}]}`
		dirtyBody := fmt.Sprintf(`{"object":"list","data":[{"id":"gpt-6.3-same"},{"id":%q}]}`, sameKey)
		// Prime once so call 1 sends "up-clean", call 2 overlaps and sends "up-dirty", both projecting identically.
		started1, started2 := make(chan struct{}), make(chan struct{})
		release1, release2 := make(chan struct{}), make(chan struct{})
		hdrETag := func(v string) http.Header {
			h := make(http.Header)
			h.Set("ETag", v)
			return h
		}
		var seq atomic.Int32
		upstream.fn = func(req *http.Request) (*http.Response, error) {
			n := seq.Add(1)
			switch n {
			case 1:
				close(started1)
				<-release1
				return &http.Response{
					StatusCode: http.StatusOK,
					Status:     "200 OK",
					Header:     hdrETag(`"up-clean"`),
					Body:       io.NopCloser(strings.NewReader(cleanBody)),
				}, nil
			case 2:
				close(started2)
				<-release2
				return &http.Response{
					StatusCode: http.StatusOK,
					Status:     "200 OK",
					Header:     hdrETag(`"up-dirty"`),
					Body:       io.NopCloser(strings.NewReader(dirtyBody)),
				}, nil
			case 3:
				require.Equal(t, `"up-dirty"`, req.Header.Get("If-None-Match"))
				return &http.Response{StatusCode: http.StatusNotModified, Status: "304 Not Modified", Header: make(http.Header), Body: http.NoBody}, nil
			case 4:
				return &http.Response{
					StatusCode: http.StatusOK,
					Status:     "200 OK",
					Header:     hdrETag(`"up-clean-2"`),
					Body:       io.NopCloser(strings.NewReader(cleanBody)),
				}, nil
			default:
				require.Equal(t, `"up-clean-2"`, req.Header.Get("If-None-Match"))
				return &http.Response{StatusCode: http.StatusNotModified, Status: "304 Not Modified", Header: make(http.Header), Body: http.NoBody}, nil
			}
		}

		type resOut struct {
			auth bool
			err  error
			body string
		}
		ch1 := make(chan resOut, 1)
		go func() {
			r, _, a, err := og.DppsFetchPinnedOpenAIModelsListLive(context.Background(), grp, 3)
			b := ""
			if r != nil {
				b = string(r.Body)
			}
			ch1 <- resOut{a, err, b}
		}()
		<-started1
		ch2 := make(chan resOut, 1)
		go func() {
			r, _, a, err := og.DppsFetchPinnedOpenAIModelsListLive(context.Background(), grp, 3)
			b := ""
			if r != nil {
				b = string(r.Body)
			}
			ch2 <- resOut{a, err, b}
		}()
		<-started2
		// Complete clean call 1 first, then dirty call 2 while clean body is already cached with equal normalized ETag.
		close(release1)
		out1 := <-ch1
		require.NoError(t, out1.err)
		require.True(t, out1.auth)

		close(release2)
		out2 := <-ch2
		require.NoError(t, out2.err)
		require.False(t, out2.auth)
		require.NotContains(t, out2.body, sameKey)

		// Validated 304 for dirty cached entry must keep authoritative=false.
		r3, _, auth3, err3 := og.DppsFetchPinnedOpenAIModelsListLive(context.Background(), grp, 3)
		require.NoError(t, err3)
		require.False(t, auth3)
		require.NotContains(t, string(r3.Body), sameKey)

		// Refresh to clean, then validated 304 must preserve authoritative=true.
		r4, _, auth4, err4 := og.DppsFetchPinnedOpenAIModelsListLive(context.Background(), grp, 3)
		require.NoError(t, err4)
		require.True(t, auth4)
		require.Contains(t, string(r4.Body), "gpt-6.3-same")

		r5, _, auth5, err5 := og.DppsFetchPinnedOpenAIModelsListLive(context.Background(), grp, 3)
		require.NoError(t, err5)
		require.True(t, auth5)
		require.Contains(t, string(r5.Body), "gpt-6.3-same")

		// API-key manifest conversion (convertedFromOpenAIModelList == true) strips unsafe URL slug pre-cache.
		convKey := "bbbb-conv-test-2222"
		convSeat := newPinnedCodexAccount(741, service.StatusActive, true, false)
		convSeat.Credentials = map[string]any{"api_key": convKey, "base_url": "https://conv.example/v1"}
		convUp := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				741: fmt.Sprintf(`{"object":"list","data":[{"id":"gpt-6.3-ok"},{"id":" gpt-6.3-pad "},{"id":"https://evil.example/v1/model"},{"id":%q}]}`, convKey),
			},
		}
		convOG := service.NewOpenAIGatewayService(
			codexModelsFailoverAccountRepo{accounts: []service.Account{convSeat}},
			nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil,
			convUp,
			nil, nil, nil, nil, nil, nil, nil, nil,
		)
		convResp, _, convComplete, convErr := convOG.DppsFetchCodexModelsManifestWithCompleteness(context.Background(), &convSeat, "", "", true)
		require.NoError(t, convErr)
		require.False(t, convComplete)
		require.Contains(t, string(convResp.Body), "gpt-6.3-ok")
		require.NotContains(t, string(convResp.Body), "gpt-6.3-pad")
		require.NotContains(t, string(convResp.Body), "evil.example")
		require.NotContains(t, string(convResp.Body), convKey)
	})

	t.Run("url_whitespace_and_g17_seat_slugs_rejected_while_vendor_and_codex_allowed", func(t *testing.T) {
		badSlugs := []string{
			"https://evil.example/v1/model",
			"http://host/foo",
			"alice:pass@host",
			" gpt-6.3-pad ",
			"gpt-6.3\u00a0nb",
			"gpt-seat-6.3",
			"seat",
		}
		goodSlugs := []string{"openai/gpt-6.3-astra", "gpt-5.3-codex"}

		for _, s := range badSlugs {
			require.False(t, service.DppsIsSafeModelID(s), "expected DppsIsSafeModelID(%q) false", s)
			require.False(t, dppsIsValidServedSlug(s), "expected dppsIsValidServedSlug(%q) false", s)
		}
		for _, s := range goodSlugs {
			require.True(t, service.DppsIsSafeModelID(s), "expected DppsIsSafeModelID(%q) true", s)
			require.True(t, dppsIsValidServedSlug(s), "expected dppsIsValidServedSlug(%q) true", s)
		}
		filtered := dppsFilterNonCredentialIDs(append(append([]string(nil), goodSlugs...), badSlugs...))
		require.Equal(t, goodSlugs, filtered)

		// Unpinned OAuth manifest containing good + bad slugs marks non-authoritative and drops all bad slugs.
		oauthBody := `{"models":[{"slug":"openai/gpt-6.3-astra"},{"slug":"gpt-5.3-codex"},{"slug":"https://evil.example/v1/model"},{"slug":"http://host/foo"},{"slug":"alice:pass@host"},{"slug":" gpt-6.3-pad "},{"slug":"gpt-6.3\u00a0nb"},{"slug":"gpt-seat-6.3"},{"slug":"seat"}]}`
		oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(oauthBody))
		}))
		defer oauthSrv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", oauthSrv.URL)

		seatOAuth := newPinnedCodexAccount(750, service.StatusActive, true, false)
		seatOAuth.Type = service.AccountTypeOAuth
		seatOAuth.Credentials = map[string]any{"access_token": "tok-clean-750", "chatgpt_account_id": "acct-clean-750"}
		ogOAuth := service.NewOpenAIGatewayService(
			&codexModelsFailoverAccountRepo{accounts: []service.Account{seatOAuth}},
			nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
		)
		gwOAuthRepo := &gatewayModelsAccountRepoStub{byGroup: map[int64][]service.Account{750: {seatOAuth}}}
		hOAuth := &GatewayHandler{
			gatewayService:       service.NewGatewayService(gwOAuthRepo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
			openAIGatewayService: ogOAuth,
			maxAccountSwitches:   3,
		}
		grpOAuth := &service.Group{ID: 750, Platform: service.PlatformOpenAI}
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(dppsLiveModelsKeyForGroup(grpOAuth))
		})
		wo := httptest.NewRecorder()
		co, _ := gin.CreateTestContext(wo)
		co.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		co.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grpOAuth.ID, Group: grpOAuth})
		hOAuth.Models(co)
		require.Equal(t, http.StatusOK, wo.Code)
		require.Equal(t, "false", wo.Header().Get("X-Models-Authoritative"))
		var outOAuth struct {
			Data []struct {
				ID string `json:"id"`
			} `json:"data"`
		}
		require.NoError(t, json.Unmarshal(wo.Body.Bytes(), &outOAuth))
		gotOAuth := make([]string, 0, len(outOAuth.Data))
		for _, it := range outOAuth.Data {
			gotOAuth = append(gotOAuth, it.ID)
		}
		require.Subset(t, gotOAuth, goodSlugs)
		for _, bad := range badSlugs {
			require.NotContains(t, gotOAuth, bad)
		}

		// Pinned API-key upstream containing good + bad slugs also drops all bad slugs and sets X-Models-Authoritative: false.
		pinnedSeat := newPinnedCodexAccount(751, service.StatusActive, true, false)
		pinnedUp := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				751: `{"object":"list","data":[{"id":"openai/gpt-6.3-astra"},{"id":"gpt-5.3-codex"},{"id":"https://evil.example/v1/model"},{"id":"http://host/foo"},{"id":"alice:pass@host"},{"id":" gpt-6.3-pad "},{"id":"gpt-6.3\u00a0nb"},{"id":"gpt-seat-6.3"},{"id":"seat"}]}`,
			},
		}
		ohPin := newPinnedCodexTestHandler([]service.Account{pinnedSeat}, pinnedUp, 3)
		hPin := &GatewayHandler{openAIGatewayService: ohPin.gatewayService, maxAccountSwitches: 3}
		grpPin := &service.Group{
			ID:       751,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{751},
			},
		}
		wp := httptest.NewRecorder()
		cp, _ := gin.CreateTestContext(wp)
		cp.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		cp.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grpPin.ID, Group: grpPin})
		hPin.Models(cp)
		require.Equal(t, http.StatusOK, wp.Code)
		require.Equal(t, "false", wp.Header().Get("X-Models-Authoritative"))
		var outPin struct {
			Data []struct {
				ID string `json:"id"`
			} `json:"data"`
		}
		require.NoError(t, json.Unmarshal(wp.Body.Bytes(), &outPin))
		gotPin := make([]string, 0, len(outPin.Data))
		for _, it := range outPin.Data {
			gotPin = append(gotPin, it.ID)
		}
		require.Equal(t, goodSlugs, gotPin)
	})

	t.Run("custom_header_and_cookie_and_metadata_secrets_never_cached_or_exposed", func(t *testing.T) {
		hdrSecret := "aaaa-hdr-test-1111"
		cookieSecret := "bbbb-cook-test-2222"
		akSecret := "cccc-ak-test-3333"
		pinSecret := "998877665544"
		padZeroPin := pinSecret + "." + strings.Repeat("0", 260)
		leadExpPin := "0." + strings.Repeat("0", 260) + pinSecret + "e272"
		overBudgetNum := strings.Repeat("123456789", 30)
		scaleFracSecret := "12300"
		scaleIntSecret := "1234.00"
		bareTokKey := "token"
		bareTokVal := "opaque-unfamiliar-tok2"
		seat := newPinnedCodexAccount(752, service.StatusActive, true, false)
		seat.Credentials = map[string]any{
			"api_key":                akSecret,
			"base_url":               "https://custhdr.example/v1",
			"custom_headers_enabled": true,
			"custom_headers":         map[string]any{"X-Tenant-Auth": "Token " + hdrSecret, "X-Tenant-Pin": pinSecret, "X-Scale-Frac": scaleFracSecret, "X-Scale-Int": scaleIntSecret, "Cookie": fmt.Sprintf(`sid="%s"`, cookieSecret)},
		}
		up := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				752: fmt.Sprintf(`{"object":"list","meta":%q,%q:%q,"root_%s":"ok","access_token":"opaque-unfamiliar-tok",%q:%q,"reflected_pin":%s,"reflected_exp_pin":9.98877665544e11,"reflected_pad_pin":%s,"reflected_lead_exp_pin":%s,"reflected_overbudget":%s,"reflected_scale_frac":1.2300e-1,"reflected_scale_int":1.23400e3,"reflected_zero_overflow":0e999999999,"benign_zero":0.00,"data":[{"id":"gpt-6.3-safe","max_output_tokens":128000,"access_token":"opaque-unfamiliar-tok",%q:%q,"tenant_secret":12345,"reflected_pin":%s,"reflected_exp_pin":9.98877665544e11,"reflected_pad_pin":%s,"reflected_lead_exp_pin":%s,"reflected_overbudget":%s,"reflected_scale_frac":1.2300e-1,"reflected_scale_int":1.23400e3,"reflected_zero_overflow":0e999999999,"description":%q,%q:"leak","nested":{"ok":"clean"}},{"id":"gpt-6.3-dupnest","nested":{"note":%q,"note":"clean"}},{"id":%q},{"id":%q}]}`,
					cookieSecret, hdrSecret, "val", akSecret, bareTokKey, bareTokVal, pinSecret, padZeroPin, leadExpPin, overBudgetNum, bareTokKey, bareTokVal, pinSecret, padZeroPin, leadExpPin, overBudgetNum, "desc "+hdrSecret, hdrSecret, hdrSecret, hdrSecret, cookieSecret),
				753: fmt.Sprintf(`{"object":"list","root_%s":"ok","access_token":"opaque-unfamiliar-tok",%q:%q,"reflected_pin":%s,"reflected_exp_pin":9.98877665544e11,"reflected_pad_pin":%s,"reflected_lead_exp_pin":%s,"reflected_overbudget":%s,"reflected_scale_frac":1.2300e-1,"reflected_scale_int":1.23400e3,"reflected_zero_overflow":0e999999999,"benign_zero":0.00,"models":[{"slug":"gpt-6.3-safe","context_window":400000,"max_output_tokens":128000,"access_token":"opaque-unfamiliar-tok",%q:%q,"tenant_secret":12345,"reflected_pin":%s,"reflected_exp_pin":9.98877665544e11,"reflected_pad_pin":%s,"reflected_lead_exp_pin":%s,"reflected_overbudget":%s,"reflected_scale_frac":1.2300e-1,"reflected_scale_int":1.23400e3,"reflected_zero_overflow":0e999999999}]}`,
					akSecret, bareTokKey, bareTokVal, pinSecret, padZeroPin, leadExpPin, overBudgetNum, bareTokKey, bareTokVal, pinSecret, padZeroPin, leadExpPin, overBudgetNum),
			},
		}
		og := service.NewOpenAIGatewayService(
			codexModelsFailoverAccountRepo{accounts: []service.Account{seat}},
			nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil,
			up,
			nil, nil, nil, nil, nil, nil, nil, nil,
		)
		// Cold fetch + cache write (/v1/models fallback normalized into manifest).
		r1, live1, comp1, err1 := og.DppsFetchCodexModelsManifestWithCompleteness(context.Background(), &seat, "", "", true)
		require.NoError(t, err1)
		require.True(t, live1)
		require.False(t, comp1)
		require.Contains(t, string(r1.Body), "gpt-6.3-safe")
		require.Contains(t, string(r1.Body), `"context_window":272000`)
		for _, leaked := range []string{hdrSecret, cookieSecret, akSecret, pinSecret, "9.98877665544e11", "reflected_exp_pin", "reflected_pad_pin", "reflected_lead_exp_pin", "reflected_overbudget", "reflected_scale_frac", "reflected_scale_int", "reflected_zero_overflow", "123456789123456789", "root_", "access_token", "opaque-unfamiliar-tok", "opaque-unfamiliar-tok2", `"token"`, "tenant_secret"} {
			require.NotContains(t, string(r1.Body), leaked)
		}

		// Warm cached read via handler /v1/models.
		r2, live2, comp2, err2 := og.DppsFetchCodexModelsManifestWithCompleteness(context.Background(), &seat, "", "", false)
		require.NoError(t, err2)
		require.False(t, live2)
		require.False(t, comp2)
		require.Contains(t, string(r2.Body), "gpt-6.3-safe")
		require.Contains(t, string(r2.Body), `"context_window":272000`)
		for _, leaked := range []string{hdrSecret, cookieSecret, akSecret, pinSecret, "9.98877665544e11", "reflected_exp_pin", "reflected_pad_pin", "reflected_lead_exp_pin", "reflected_overbudget", "reflected_scale_frac", "reflected_scale_int", "reflected_zero_overflow", "123456789123456789", "root_", "access_token", "opaque-unfamiliar-tok", "opaque-unfamiliar-tok2", `"token"`, "tenant_secret"} {
			require.NotContains(t, string(r2.Body), leaked)
		}

		// Native manifest read (cold + warm): preserves max_output_tokens while dropping sensitive field names and numeric secrets.
		seatNative := seat
		seatNative.ID = 753
		rm1, liveM1, compM1, errM1 := og.DppsFetchCodexModelsManifestWithCompleteness(context.Background(), &seatNative, "", "", true)
		require.NoError(t, errM1)
		require.True(t, liveM1)
		require.True(t, compM1)
		require.Contains(t, string(rm1.Body), `"max_output_tokens":128000`)
		require.Contains(t, string(rm1.Body), `"benign_zero":0.00`)
		for _, leaked := range []string{akSecret, pinSecret, "9.98877665544e11", "reflected_exp_pin", "reflected_pad_pin", "reflected_lead_exp_pin", "reflected_overbudget", "reflected_scale_frac", "reflected_scale_int", "reflected_zero_overflow", "123456789123456789", "access_token", "opaque-unfamiliar-tok", "opaque-unfamiliar-tok2", `"token"`, "tenant_secret"} {
			require.NotContains(t, string(rm1.Body), leaked)
		}

		rm2, liveM2, compM2, errM2 := og.DppsFetchCodexModelsManifestWithCompleteness(context.Background(), &seatNative, "", "", false)
		require.NoError(t, errM2)
		require.False(t, liveM2)
		require.True(t, compM2)
		require.Contains(t, string(rm2.Body), `"max_output_tokens":128000`)
		require.Contains(t, string(rm2.Body), `"benign_zero":0.00`)
		for _, leaked := range []string{akSecret, pinSecret, "9.98877665544e11", "reflected_exp_pin", "reflected_pad_pin", "reflected_lead_exp_pin", "reflected_overbudget", "reflected_scale_frac", "reflected_scale_int", "reflected_zero_overflow", "123456789123456789", "access_token", "opaque-unfamiliar-tok", "opaque-unfamiliar-tok2", `"token"`, "tenant_secret"} {
			require.NotContains(t, string(rm2.Body), leaked)
		}
	})

	t.Run("older_partial_observation_after_newer_authoritative_empty_returns_empty_authoritative", func(t *testing.T) {
		seat1 := newPinnedCodexAccount(754, service.StatusActive, true, false)
		seat1.Type = service.AccountTypeOAuth
		seat1.Credentials = map[string]any{"access_token": "tok-obs-phase1", "chatgpt_account_id": "acct-obs-1"}
		seat2 := newPinnedCodexAccount(755, service.StatusActive, true, false)
		seat2.Type = service.AccountTypeOAuth
		seat2.Credentials = map[string]any{"access_token": "tok-obs-phase2", "chatgpt_account_id": "acct-obs-2"}
		grp := &service.Group{ID: 754, Platform: service.PlatformOpenAI}
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(dppsLiveModelsKeyForGroup(grp))
		})

		startedPartial := make(chan struct{})
		releasePartial := make(chan struct{})
		var startedOnce sync.Once
		var releaseOnce sync.Once
		closeRelease := func() {
			releaseOnce.Do(func() { close(releasePartial) })
		}
		var phase atomic.Int32
		phase.Store(1)
		phasedRepo := &dppsPhasedAccountRepo{
			phase: &phase,
			byPh: map[int32][]service.Account{
				1: {seat1},
				2: {seat2},
			},
		}
		oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if strings.Contains(r.Header.Get("Authorization"), "tok-obs-phase1") {
				startedOnce.Do(func() { close(startedPartial) })
				<-releasePartial
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-stale"},{"slug":"seat"}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"models":[]}`))
		}))
		defer oauthSrv.Close()
		defer closeRelease()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", oauthSrv.URL)

		og := service.NewOpenAIGatewayService(
			phasedRepo,
			nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil,
			nil,
			nil, nil, nil, nil, nil, nil, nil, nil,
		)
		h := &GatewayHandler{
			gatewayService:       service.NewGatewayService(phasedRepo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
			openAIGatewayService: og,
			maxAccountSwitches:   3,
		}

		type obsRes struct {
			ids     []string
			outcome dppsLiveManifestOutcome
			err     error
		}
		ch1 := make(chan obsRes, 1)
		go func() {
			ids, _, outcome, err := h.dppsObserveLiveOpenAIModelsWithMode(context.Background(), grp, true)
			ch1 <- obsRes{ids: ids, outcome: outcome, err: err}
		}()
		<-startedPartial

		phase.Store(2)
		ids2, _, outcome2, err2 := h.dppsObserveLiveOpenAIModelsWithMode(context.Background(), grp, true)
		require.NoError(t, err2)
		require.Equal(t, dppsLiveManifestAuthoritative, outcome2)
		require.Empty(t, ids2)

		closeRelease()
		r1 := <-ch1
		require.NoError(t, r1.err)
		require.Equal(t, dppsLiveManifestAuthoritative, r1.outcome)
		require.Empty(t, r1.ids)
	})

	t.Run("definitive_live_rejection_invalidates_per_account_cache_on_same_service", func(t *testing.T) {
		seat := newPinnedCodexAccount(756, service.StatusActive, true, false)
		seat.Type = service.AccountTypeOAuth
		seat.Credentials = map[string]any{"access_token": "tok-ret-26", "chatgpt_account_id": "acct-ret-26"}
		grp := &service.Group{ID: 756, Platform: service.PlatformOpenAI}
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(dppsLiveModelsKeyForGroup(grp))
		})

		var mode atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch mode.Load() {
			case 1:
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":{"message":"forbidden"}}`))
			case 2:
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-replacement"}]}`))
			case 3:
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"retry later"}}`))
			default:
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-retired"}]}`))
			}
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		repo := codexModelsFailoverAccountRepo{accounts: []service.Account{seat}}
		og := service.NewOpenAIGatewayService(
			repo,
			nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil,
			nil,
			nil, nil, nil, nil, nil, nil, nil, nil,
		)
		h := &GatewayHandler{
			gatewayService:       service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
			openAIGatewayService: og,
			maxAccountSwitches:   3,
		}
		doModelsHTTP := func() *httptest.ResponseRecorder {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
			h.Models(c)
			return rec
		}

		// 1. Warm per-account + group caches with gpt-6.3-retired.
		recWarm := doModelsHTTP()
		require.Equal(t, http.StatusOK, recWarm.Code, recWarm.Body.String())
		require.Contains(t, recWarm.Body.String(), `"gpt-6.3-retired"`)

		// 2. Definitive live rejection invalidates per-account cache too.
		mode.Store(1)
		_, _, outDef, errDef := h.dppsObserveLiveOpenAIModelsWithMode(context.Background(), grp, true)
		require.Error(t, errDef)
		require.Equal(t, dppsLiveManifestDefinitive, outDef)

		// 3. Even after group cache entry is evicted/pruned, sequential non-forceLive reads on the same service never serve stale gpt-6.3-retired.
		dppsDeleteCacheEntryForTest(dppsLiveModelsKeyForGroup(grp))
		idsAfter, _, outAfter, errAfter := h.dppsObserveLiveOpenAIModelsWithMode(context.Background(), grp, false)
		require.Error(t, errAfter)
		require.Equal(t, dppsLiveManifestDefinitive, outAfter)
		require.Empty(t, idsAfter)
		recBlocked := doModelsHTTP()
		require.NotContains(t, recBlocked.Body.String(), `"gpt-6.3-retired"`)

		// 4. Subsequent recovery serves new replacement cleanly via HTTP GET /v1/models.
		dppsDeleteCacheEntryForTest(dppsLiveModelsKeyForGroup(grp))
		mode.Store(2)
		recRepl := doModelsHTTP()
		require.Equal(t, http.StatusOK, recRepl.Code, recRepl.Body.String())
		require.Contains(t, recRepl.Body.String(), `"gpt-6.3-replacement"`)
		require.NotContains(t, recRepl.Body.String(), `"gpt-6.3-retired"`)

		// 5. Control: retryable 503 does not evict a warm per-account cache entry.
		mode.Store(3)
		_, _, outRetry, errRetry := h.dppsObserveLiveOpenAIModelsWithMode(context.Background(), grp, true)
		require.Error(t, errRetry)
		require.Equal(t, dppsLiveManifestRetryable, outRetry)
		dppsDeleteCacheEntryForTest(dppsLiveModelsKeyForGroup(grp))
		idsCached, _, _, errCached := h.dppsObserveLiveOpenAIModelsWithMode(context.Background(), grp, false)
		require.NoError(t, errCached)
		require.Equal(t, []string{"gpt-6.3-replacement"}, idsCached)
	})

	t.Run("stale_read_background_403_invalidates_group_cache_before_503", func(t *testing.T) {
		seat := newPinnedCodexAccount(757, service.StatusActive, true, false)
		seat.Type = service.AccountTypeOAuth
		seat.Credentials = map[string]any{"access_token": "tok-bg403-27", "chatgpt_account_id": "acct-bg403-27"}
		grp := &service.Group{ID: 757, Platform: service.PlatformOpenAI}
		grpKey := dppsLiveModelsKeyForGroup(grp)
		t.Cleanup(func() {
			dppsDeleteCacheEntryForTest(grpKey)
		})

		var mode atomic.Int32
		started403 := make(chan struct{})
		release403 := make(chan struct{})
		var startOnce, relOnce sync.Once
		closeRel403 := func() {
			relOnce.Do(func() { close(release403) })
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch mode.Load() {
			case 1:
				startOnce.Do(func() { close(started403) })
				<-release403
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":{"message":"forbidden"}}`))
			case 2:
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"retry later"}}`))
			case 3:
				w.Header().Set("ETag", `"v2"`)
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-replacement"}]}`))
			default:
				w.Header().Set("ETag", `"v1"`)
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-retired"}]}`))
			}
		}))
		defer srv.Close()
		defer closeRel403()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		var clockUnix atomic.Int64
		baseTime := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
		clockUnix.Store(baseTime.UnixNano())

		repo := codexModelsFailoverAccountRepo{accounts: []service.Account{seat}}
		og := service.NewOpenAIGatewayService(
			repo,
			nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil,
			nil,
			nil, nil, nil, nil, nil, nil, nil, nil,
		)
		og.DppsSetCatalogCacheNow(func() time.Time { return time.Unix(0, clockUnix.Load()) })
		h := &GatewayHandler{
			gatewayService:       service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
			openAIGatewayService: og,
			maxAccountSwitches:   3,
		}
		doModelsHTTP := func() *httptest.ResponseRecorder {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
			h.Models(c)
			return rec
		}

		// 1. Warm per-account + group caches with gpt-6.3-retired.
		recWarm := doModelsHTTP()
		require.Equal(t, http.StatusOK, recWarm.Code, recWarm.Body.String())
		require.Contains(t, recWarm.Body.String(), `"gpt-6.3-retired"`)
		peekWarm, hasWarm := dppsPeekCacheEntryForTest(grpKey)
		require.True(t, hasWarm)
		require.Contains(t, peekWarm, "gpt-6.3-retired")

		// 2. Stale read triggers background refreshAsync (403) while immediately returning cached gpt-6.3-retired.
		clockUnix.Store(baseTime.Add(2 * time.Minute).UnixNano())
		mode.Store(1)
		recStale := doModelsHTTP()
		require.Equal(t, http.StatusOK, recStale.Code, recStale.Body.String())
		require.Contains(t, recStale.Body.String(), `"gpt-6.3-retired"`)
		<-started403

		// 3. Complete background 403 while leaving the group cache entry intact.
		closeRel403()
		require.Eventually(t, func() bool {
			return og.DppsAnyAccountRejectedAfter(map[int64]uint64{seat.ID: 0})
		}, 2*time.Second, 5*time.Millisecond)
		peekStill, stillHasGroup := dppsPeekCacheEntryForTest(grpKey)
		require.True(t, stillHasGroup)
		require.Contains(t, peekStill, "gpt-6.3-retired")

		// 4. Subsequent 503 hits dppsLiveManifestRetryable with intact group cache and must NOT serve gpt-6.3-retired.
		mode.Store(2)
		idsAfter503, _, outAfter503, errAfter503 := h.dppsObserveLiveOpenAIModelsWithMode(context.Background(), grp, false)
		require.Error(t, errAfter503)
		require.Equal(t, dppsLiveManifestRetryable, outAfter503)
		require.Empty(t, idsAfter503)
		_, stillPresent := dppsPeekCacheEntryForTest(grpKey)
		require.False(t, stillPresent)

		recHTTP503 := doModelsHTTP()
		require.NotContains(t, recHTTP503.Body.String(), `"gpt-6.3-retired"`)

		// 5. Control: fresh 200 recovery works and subsequent 503 preserves recovered group models.
		mode.Store(3)
		recRec := doModelsHTTP()
		require.Equal(t, http.StatusOK, recRec.Code, recRec.Body.String())
		require.Contains(t, recRec.Body.String(), `"gpt-6.3-replacement"`)
		require.NotContains(t, recRec.Body.String(), `"gpt-6.3-retired"`)

		clockUnix.Store(baseTime.Add(2 * time.Hour).UnixNano())
		mode.Store(2)
		idsWarm503, _, outWarm503, errWarm503 := h.dppsObserveLiveOpenAIModelsWithMode(context.Background(), grp, false)
		require.Error(t, errWarm503)
		require.Equal(t, dppsLiveManifestRetryable, outWarm503)
		require.Equal(t, []string{"gpt-6.3-replacement"}, idsWarm503)
	})

	t.Run("service_replacement_and_rejection_pruning_discard_group_cache_on_503", func(t *testing.T) {
		mkSeat := func(id int64, tok string) service.Account {
			s := newPinnedCodexAccount(id, service.StatusActive, true, false)
			s.Type = service.AccountTypeOAuth
			s.Credentials = map[string]any{"access_token": tok, "chatgpt_account_id": fmt.Sprintf("acct-%d", id)}
			return s
		}
		seat1 := mkSeat(758, "tok-r28-s1")
		seat2 := mkSeat(759, "tok-r28-s2")
		seat3 := mkSeat(760, "tok-r28-s3")
		grp := &service.Group{ID: 758, Platform: service.PlatformOpenAI}
		grpKey := dppsLiveModelsKeyForGroup(grp)
		t.Cleanup(func() { dppsDeleteCacheEntryForTest(grpKey) })

		var mode atomic.Int32 // 0=retired, 1=403, 2=503, 3=postprune
		var phase403 atomic.Int32
		started403 := make(chan struct{})
		release403 := make(chan struct{})
		var startOnce, relOnce sync.Once
		closeRel := func() { relOnce.Do(func() { close(release403) }) }
		defer closeRel()

		started403P2 := make(chan struct{})
		release403P2 := make(chan struct{})
		var startOnceP2, relOnceP2 sync.Once
		closeRelP2 := func() { relOnceP2.Do(func() { close(release403P2) }) }
		defer closeRelP2()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch mode.Load() {
			case 1:
				switch phase403.Load() {
				case 0:
					startOnce.Do(func() { close(started403) })
					<-release403
				case 1:
					startOnceP2.Do(func() { close(started403P2) })
					<-release403P2
				}
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":{"message":"forbidden"}}`))
			case 2:
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"retry"}}`))
			case 3:
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-postprune"}]}`))
			default:
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-retired"}]}`))
			}
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		var clockUnix atomic.Int64
		baseTime := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
		newSvc := func() (*service.OpenAIGatewayService, *GatewayHandler) {
			repo := codexModelsFailoverAccountRepo{accounts: []service.Account{seat1}}
			og := service.NewOpenAIGatewayService(
				repo, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple},
				nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
			)
			og.DppsSetCatalogCacheNow(func() time.Time { return time.Unix(0, clockUnix.Load()) })
			return og, &GatewayHandler{
				gatewayService:       service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
				openAIGatewayService: og,
				maxAccountSwitches:   3,
			}
		}
		getHTTP := func(h *GatewayHandler) *httptest.ResponseRecorder {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
			h.Models(c)
			return rec
		}

		// 1. Warm group cache on og1, trigger background 403 keeping group cache intact, then replace service (og2) on 503.
		clockUnix.Store(baseTime.UnixNano())
		og1, h1 := newSvc()
		rec1 := getHTTP(h1)
		require.Equal(t, http.StatusOK, rec1.Code)
		require.Contains(t, rec1.Body.String(), `"gpt-6.3-retired"`)

		clockUnix.Store(baseTime.Add(2 * time.Minute).UnixNano())
		mode.Store(1)
		_ = getHTTP(h1)
		<-started403
		closeRel()
		require.Eventually(t, func() bool {
			return og1.DppsAnyAccountRejectedAfter(map[int64]uint64{seat1.ID: 0})
		}, 2*time.Second, 5*time.Millisecond)
		_, intact1 := dppsPeekCacheEntryForTest(grpKey)
		require.True(t, intact1)

		_, h2 := newSvc()
		mode.Store(2)
		recReplaced := getHTTP(h2)
		require.NotContains(t, recReplaced.Body.String(), `"gpt-6.3-retired"`)
		_, afterRepl := dppsPeekCacheEntryForTest(grpKey)
		require.False(t, afterRepl)

		// 2. Re-warm on a single service with cap=2, prune seat1 rejection via seat2+seat3 403s while group cache stays intact, then hit 503.
		mode.Store(0)
		og3, h3 := newSvc()
		og3.DppsSetCatalogCacheAccountRejectLimit(2)
		clockUnix.Store(baseTime.Add(10 * time.Minute).UnixNano())
		require.Contains(t, getHTTP(h3).Body.String(), `"gpt-6.3-retired"`)

		phase403.Store(1)
		clockUnix.Store(baseTime.Add(12 * time.Minute).UnixNano())
		mode.Store(1)
		_ = getHTTP(h3)
		<-started403P2
		phase403.Store(2)
		closeRelP2()
		require.Eventually(t, func() bool {
			return og3.DppsAnyAccountRejectedAfter(map[int64]uint64{seat1.ID: 0})
		}, 2*time.Second, 5*time.Millisecond)
		for _, extra := range []*service.Account{&seat2, &seat3} {
			_, _, _, _, err403 := og3.DppsFetchCodexModelsManifestWithSeq(context.Background(), extra, "", "", true)
			require.Error(t, err403)
		}
		_, stillIntact := dppsPeekCacheEntryForTest(grpKey)
		require.True(t, stillIntact)

		mode.Store(2)
		idsPruned, _, outPruned, errPruned := h3.dppsObserveLiveOpenAIModelsWithMode(context.Background(), grp, false)
		require.Error(t, errPruned)
		require.Equal(t, dppsLiveManifestRetryable, outPruned)
		require.Empty(t, idsPruned)
		_, afterPrune503 := dppsPeekCacheEntryForTest(grpKey)
		require.False(t, afterPrune503)
		require.NotContains(t, getHTTP(h3).Body.String(), `"gpt-6.3-retired"`)

		// 3. Control: post-prune 200 write survives a later 503.
		mode.Store(3)
		require.Contains(t, getHTTP(h3).Body.String(), `"gpt-6.3-postprune"`)
		clockUnix.Store(baseTime.Add(2 * time.Hour).UnixNano())
		mode.Store(2)
		idsPost, _, outPost, errPost := h3.dppsObserveLiveOpenAIModelsWithMode(context.Background(), grp, false)
		require.Error(t, errPost)
		require.Equal(t, dppsLiveManifestRetryable, outPost)
		require.Equal(t, []string{"gpt-6.3-postprune"}, idsPost)
	})

	t.Run("non_openai_early_return_filters_g17_slugs", func(t *testing.T) {
		h := &GatewayHandler{openAIGatewayService: nil}
		nonOpenAIKey := &service.APIKey{Group: &service.Group{ID: 753, Platform: service.PlatformAnthropic}}
		merged, auth := h.dppsMergeLiveOpenAIModelsWithStatus(
			context.Background(),
			nonOpenAIKey,
			service.PlatformAnthropic,
			[]string{"gpt-6.3-astra", "gpt-seat-6.3", "gpt_seat_preview", "seat", "https://evil.example/v1/model"},
		)
		require.False(t, auth)
		require.Equal(t, []string{"gpt-6.3-astra"}, merged)

		cleanMerged, cleanAuth := h.dppsMergeLiveOpenAIModelsWithStatus(
			context.Background(),
			nonOpenAIKey,
			service.PlatformAnthropic,
			[]string{"gpt-6.3-astra"},
		)
		require.True(t, cleanAuth)
		require.Equal(t, []string{"gpt-6.3-astra"}, cleanMerged)
	})

	t.Run("underscore_delimited_g17_slugs_blocked_and_shadow_sibling_rejection_invalidates_group_cache", func(t *testing.T) {
		for _, bad := range []string{"gpt_seat_preview", "gpt_seats_1", "gpt_nsin_1", "gpt_yeta_1", "gpt_arvan_1"} {
			require.False(t, service.DppsIsSafeModelID(bad), "must reject %q", bad)
		}
		require.True(t, service.DppsIsSafeModelID("gpt-6.3_astra"))
		require.True(t, service.DppsIsSafeModelID("gpt-6.3-unseated"))

		// Public GET /v1/models pinned path filters gpt_seat_preview while keeping gpt-6.3_astra and gpt-6.3-unseated.
		pinnedAcc := newPinnedCodexAccount(809, service.StatusActive, true, false)
		pinnedGrp := &service.Group{
			ID:                        809,
			Platform:                  service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{Enabled: true, AccountIDs: []int64{809}},
		}
		pinnedUp := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{809: `{"object":"list","data":[{"id":"gpt-6.3_astra"},{"id":"gpt-6.3-unseated"},{"id":"gpt_seat_preview"}]}`},
		}
		hPinned := &GatewayHandler{openAIGatewayService: dppsNewCustomPinnedOpenAISvc([]service.Account{pinnedAcc}, pinnedUp), maxAccountSwitches: 3}
		wP := httptest.NewRecorder()
		cP, _ := gin.CreateTestContext(wP)
		cP.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		cP.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &pinnedGrp.ID, Group: pinnedGrp})
		hPinned.Models(cP)
		require.Equal(t, http.StatusOK, wP.Code)
		require.Equal(t, "false", wP.Header().Get("X-Models-Authoritative"))
		require.Contains(t, wP.Body.String(), `"gpt-6.3_astra"`)
		require.Contains(t, wP.Body.String(), `"gpt-6.3-unseated"`)
		require.NotContains(t, wP.Body.String(), "gpt_seat_preview")

		// Unpinned shadow sibling rejection (403 on shadowB shares parentID with shadowA) invalidates groupA cache before 503.
		parentID := int64(810)
		parentSeat := newPinnedCodexAccount(parentID, service.StatusActive, true, false)
		parentSeat.Type = service.AccountTypeOAuth
		parentSeat.Credentials = map[string]any{"access_token": "tok-shadow-parent", "chatgpt_account_id": "acct-shadow-parent"}
		shadowA := newPinnedCodexAccount(811, service.StatusActive, true, false)
		shadowA.Type = service.AccountTypeOAuth
		shadowA.ParentAccountID = &parentID
		shadowA.Credentials = map[string]any{}
		shadowB := newPinnedCodexAccount(812, service.StatusActive, true, false)
		shadowB.Type = service.AccountTypeOAuth
		shadowB.ParentAccountID = &parentID
		shadowB.Credentials = map[string]any{}
		grpA := &service.Group{ID: 811, Platform: service.PlatformOpenAI}
		grpAKey := dppsLiveModelsKeyForGroup(grpA)
		t.Cleanup(func() { dppsDeleteCacheEntryForTest(grpAKey) })

		var mode atomic.Int32 // 0=ok clean retired, 1=403, 2=503, 3=underscore g17 partial
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch mode.Load() {
			case 1:
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":{"message":"forbidden"}}`))
			case 2:
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"unavailable"}}`))
			case 3:
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-astra"},{"slug":"gpt_seat_preview"}]}`))
			default:
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-retired-shadow"}]}`))
			}
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		var clockUnix atomic.Int64
		baseTime := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
		clockUnix.Store(baseTime.UnixNano())
		repo := &dppsDelegatedTestRepo{
			codexModelsFailoverAccountRepo: codexModelsFailoverAccountRepo{accounts: []service.Account{shadowA}},
			byID: map[int64]service.Account{
				parentID:   parentSeat,
				shadowA.ID: shadowA,
				shadowB.ID: shadowB,
			},
		}
		og := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		og.DppsSetCatalogCacheNow(func() time.Time { return time.Unix(0, clockUnix.Load()) })
		h := &GatewayHandler{
			gatewayService:       service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
			openAIGatewayService: og,
			maxAccountSwitches:   3,
		}
		doA := func() *httptest.ResponseRecorder {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grpA.ID, Group: grpA})
			h.Models(c)
			return rec
		}

		// Underscore-delimited gpt_seat_preview is filtered cleanly on unpinned path and marks manifest non-authoritative (never persisted to group cache).
		mode.Store(3)
		recG17 := doA()
		require.Equal(t, http.StatusOK, recG17.Code)
		require.Equal(t, "false", recG17.Header().Get("X-Models-Authoritative"))
		require.Contains(t, recG17.Body.String(), `"gpt-6.3-astra"`)
		require.NotContains(t, recG17.Body.String(), "gpt_seat_preview")
		_, cachedG17 := dppsPeekCacheEntryForTest(grpAKey)
		require.False(t, cachedG17)

		// Advance past staleTTL, switch to clean manifest -> authoritative warm group cache is populated.
		warmTime := baseTime.Add(10 * time.Minute)
		clockUnix.Store(warmTime.UnixNano())
		mode.Store(0)
		recWarm := doA()
		require.Equal(t, http.StatusOK, recWarm.Code)
		require.Equal(t, "true", recWarm.Header().Get("X-Models-Authoritative"))
		require.Contains(t, recWarm.Body.String(), `"gpt-6.3-retired-shadow"`)
		_, hasWarm := dppsPeekCacheEntryForTest(grpAKey)
		require.True(t, hasWarm)

		// Reject via sibling shadowB -> records rejection on shared parentID while grpA cache stays intact.
		mode.Store(1)
		_, _, _, _, err403 := og.DppsFetchCodexModelsManifestWithProvenance(context.Background(), &shadowB, "", "", true)
		require.Error(t, err403)
		_, stillIntact := dppsPeekCacheEntryForTest(grpAKey)
		require.True(t, stillIntact)

		// Advance past staleTTL on shadowA -> 503 detects parentID rejection via provenance, wipes grpA cache, and omits retired slug.
		clockUnix.Store(warmTime.Add(10 * time.Minute).UnixNano())
		mode.Store(2)
		idsAfter, _, outAfter, errAfter := h.dppsObserveLiveOpenAIModelsWithMode(context.Background(), grpA, false)
		require.Error(t, errAfter)
		require.Equal(t, dppsLiveManifestRetryable, outAfter)
		require.Empty(t, idsAfter)
		_, stillAfter := dppsPeekCacheEntryForTest(grpAKey)
		require.False(t, stillAfter)
		require.NotContains(t, doA().Body.String(), `"gpt-6.3-retired-shadow"`)
	})

	t.Run("pinned_shared_owner_rejection_excludes_both_sibling_shadows_together", func(t *testing.T) {
		pinParentID := int64(820)
		pinParent := newPinnedCodexAccount(pinParentID, service.StatusActive, true, false)
		pinParent.Type = service.AccountTypeOAuth
		pinParent.Credentials = map[string]any{"access_token": "tok-pin-parent", "chatgpt_account_id": "acct-pin-parent"}
		pinShadowA := newPinnedCodexAccount(821, service.StatusActive, true, false)
		pinShadowA.Type = service.AccountTypeOAuth
		pinShadowA.ParentAccountID = &pinParentID
		pinShadowA.Credentials = map[string]any{}
		pinShadowB := newPinnedCodexAccount(822, service.StatusActive, true, false)
		pinShadowB.Type = service.AccountTypeOAuth
		pinShadowB.ParentAccountID = &pinParentID
		pinShadowB.Credentials = map[string]any{}
		pinGrp := &service.Group{
			ID:       821,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{pinShadowA.ID, pinShadowB.ID},
			},
		}

		started := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
		defer closeRelease()

		var reqNum atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			n := reqNum.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n <= 2 {
				if n == 2 {
					close(started)
				}
				<-release
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-retired-pinned-shadow"}]}`))
				return
			}
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"message":"forbidden"}}`))
		}))
		defer srv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srv.URL)

		repo := &dppsDelegatedTestRepo{
			codexModelsFailoverAccountRepo: codexModelsFailoverAccountRepo{
				accounts: []service.Account{pinShadowA, pinShadowB},
			},
			byID: map[int64]service.Account{
				pinParentID:   pinParent,
				pinShadowA.ID: pinShadowA,
				pinShadowB.ID: pinShadowB,
			},
		}
		og := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		h := &GatewayHandler{openAIGatewayService: og, maxAccountSwitches: 3}

		rec := httptest.NewRecorder()
		doneHTTP := make(chan struct{})
		go func() {
			defer close(doneHTTP)
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &pinGrp.ID, Group: pinGrp})
			h.Models(c)
		}()
		<-started

		// Force 403 rejection on pinParent while the concurrent pinned request is waiting to validate both sibling shadows.
		_, _, _, _, rejErr := og.DppsFetchCodexModelsManifestWithProvenance(context.Background(), &pinParent, "", "", true)
		require.Error(t, rejErr)

		closeRelease()
		<-doneHTTP
		require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
		require.Equal(t, "false", rec.Header().Get("X-Models-Authoritative"))
		require.NotContains(t, rec.Body.String(), "gpt-6.3-retired-pinned-shadow")
	})

	t.Run("outage_filters_opaque_mapped_credentials_g17_parity_and_lists_valid_underscore_astra", func(t *testing.T) {
		parentOpaque := "parent-opaque-tok-alpha"
		parentAcctID := "acct-alpha-secret"
		directOpaque := "direct-opaque-key-beta"
		directAcctID := "acct-beta-direct-secret"
		parentID := int64(830)
		parentAcc := service.Account{
			ID:          parentID,
			Platform:    service.PlatformOpenAI,
			Type:        service.AccountTypeOAuth,
			Status:      service.StatusActive,
			Schedulable: false,
			Concurrency: 1,
			Credentials: map[string]any{"access_token": parentOpaque, "chatgpt_account_id": parentAcctID},
		}
		shadowAcc := service.Account{
			ID:              831,
			Platform:        service.PlatformOpenAI,
			Type:            service.AccountTypeOAuth,
			Status:          service.StatusActive,
			Schedulable:     true,
			Concurrency:     1,
			ParentAccountID: &parentID,
			Credentials: map[string]any{
				"model_mapping": map[string]any{
					"gpt-6.1-sol": parentOpaque,
					parentOpaque:  parentOpaque,
					parentAcctID:  parentAcctID,
					directOpaque:  directOpaque,
					directAcctID:  directAcctID,
				},
			},
		}
		directAcc := service.Account{
			ID:          832,
			Platform:    service.PlatformOpenAI,
			Type:        service.AccountTypeAPIKey,
			Status:      service.StatusActive,
			Schedulable: true,
			Concurrency: 1,
			Credentials: map[string]any{
				"api_key":  directOpaque,
				"base_url": "https://api.example.invalid/v1",
			},
			Extra: map[string]any{
				"chatgpt_account_id": directAcctID,
			},
		}

		var out503 atomic.Bool
		out503.Store(true)
		srvOut := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if out503.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"outage"}}`))
				return
			}
			_, _ = w.Write([]byte(fmt.Sprintf(`{"models":[{"slug":"gpt-6.3_astra"},{"slug":"openai/gpt-6.3-astra"},{"slug":"gpt-6.3-unseated"},{"slug":"gpt-5.3-codex"},{"slug":"gpt-6.3-openai-preview"},{"slug":"gpt-6.3-liara-preview"},{"slug":"gpt_liara_preview"},{"slug":"gpt_noqte_1"},{"slug":"gpt_upstream_1"},{"slug":"gpt_agy_1"},{"slug":"gpt_1xai_1"},{"slug":"gpt-6.3-chatgpt-plus"},{"slug":"gpt_usdt_preview"},{"slug":"cx/gpt-6.3-astra"},{"slug":%q},{"slug":%q}]}`, parentAcctID, directAcctID)))
		}))
		defer srvOut.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", srvOut.URL)

		grp := &service.Group{ID: 831, Platform: service.PlatformOpenAI}
		grpKey := dppsLiveModelsKeyForGroup(grp)
		t.Cleanup(func() { dppsDeleteCacheEntryForTest(grpKey) })

		repo := &dppsDelegatedTestRepo{
			codexModelsFailoverAccountRepo: codexModelsFailoverAccountRepo{
				accounts: []service.Account{shadowAcc, directAcc},
			},
			byID: map[int64]service.Account{
				parentID:     parentAcc,
				shadowAcc.ID: shadowAcc,
				directAcc.ID: directAcc,
			},
		}
		og := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		gw := service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		h := &GatewayHandler{gatewayService: gw, openAIGatewayService: og, maxAccountSwitches: 3}

		recOut := httptest.NewRecorder()
		cOut, _ := gin.CreateTestContext(recOut)
		cOut.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		cOut.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
		h.Models(cOut)
		require.Equal(t, http.StatusOK, recOut.Code, recOut.Body.String())
		require.Equal(t, "false", recOut.Header().Get("X-Models-Authoritative"))
		require.Contains(t, recOut.Body.String(), `"gpt-6.1-sol"`)
		require.NotContains(t, recOut.Body.String(), parentOpaque)
		require.NotContains(t, recOut.Body.String(), parentAcctID)
		require.NotContains(t, recOut.Body.String(), directOpaque)
		require.NotContains(t, recOut.Body.String(), directAcctID)

		// Shadow parent lookup failure must fail closed on custom mapped IDs while keeping known defaults non-authoritative.
		delete(repo.byID, parentID)
		shadowFail := shadowAcc
		shadowFail.Credentials = map[string]any{
			"model_mapping": map[string]any{
				"gpt-6.1-sol":               "gpt-6.1-sol",
				"custom-unverified-mapped":  "custom-unverified-mapped",
				"parent-opaque-unreachable": "parent-opaque-unreachable",
			},
		}
		repo.accounts = []service.Account{shadowFail}
		gwFail := service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		hFailSec := &GatewayHandler{gatewayService: gwFail, openAIGatewayService: og, maxAccountSwitches: 3}
		recFailSec := httptest.NewRecorder()
		cFailSec, _ := gin.CreateTestContext(recFailSec)
		cFailSec.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		cFailSec.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
		hFailSec.Models(cFailSec)
		require.Equal(t, http.StatusOK, recFailSec.Code)
		require.Equal(t, "false", recFailSec.Header().Get("X-Models-Authoritative"))
		require.Contains(t, recFailSec.Body.String(), `"gpt-6.1-sol"`)
		require.NotContains(t, recFailSec.Body.String(), "custom-unverified-mapped")
		require.NotContains(t, recFailSec.Body.String(), "parent-opaque-unreachable")
		_, errServedFail := hFailSec.DppsServedModelIDs(context.Background(), grp)
		require.Error(t, errServedFail)

		// Restore repo, enable live upstream with full G-17 parity fixture + gpt-6.3_astra, verify unpinned AND pinned HTTP + request validation.
		repo.byID[parentID] = parentAcc
		repo.accounts = []service.Account{shadowAcc, directAcc}
		out503.Store(false)
		dppsDeleteCacheEntryForTest(grpKey)
		hLive := &GatewayHandler{
			gatewayService:       service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil),
			openAIGatewayService: og,
			maxAccountSwitches:   3,
		}
		recUnp := httptest.NewRecorder()
		cUnp, _ := gin.CreateTestContext(recUnp)
		cUnp.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		cUnp.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &grp.ID, Group: grp})
		hLive.Models(cUnp)
		require.Equal(t, http.StatusOK, recUnp.Code, recUnp.Body.String())
		require.Equal(t, "false", recUnp.Header().Get("X-Models-Authoritative"))
		for _, bad := range []string{
			parentOpaque, parentAcctID, directOpaque, directAcctID,
			"gpt-6.3-openai-preview", "gpt-6.3-liara-preview", "gpt_liara_preview", "gpt_noqte_1", "gpt_upstream_1",
			"gpt_agy_1", "gpt_1xai_1", "gpt-6.3-chatgpt-plus", "gpt_usdt_preview", "cx/gpt-6.3-astra",
		} {
			require.NotContains(t, recUnp.Body.String(), bad, "unpinned HTTP leaked %q", bad)
		}

		var unpResp struct {
			Data []struct {
				ID string `json:"id"`
			} `json:"data"`
		}
		require.NoError(t, json.Unmarshal(recUnp.Body.Bytes(), &unpResp))
		unpIDs := make([]string, 0, len(unpResp.Data))
		var listedAstra string
		for _, item := range unpResp.Data {
			unpIDs = append(unpIDs, item.ID)
			if item.ID == "gpt-6.3_astra" {
				listedAstra = item.ID
			}
		}
		require.Equal(t, "gpt-6.3_astra", listedAstra)
		require.Contains(t, unpIDs, "openai/gpt-6.3-astra")
		require.Contains(t, unpIDs, "gpt-6.3-unseated")
		require.Contains(t, unpIDs, "gpt-5.3-codex")
		require.NoError(t, openai.DppsValidateFutureGPT6PlusReasoningEffort(listedAstra, "high"))
		require.NoError(t, openai.DppsValidateFutureGPT6PlusReasoningEffort(listedAstra, "none"))
		require.NoError(t, openai.DppsValidateFutureGPT6PlusReasoningEffort(listedAstra, "minimal"))
		require.Error(t, openai.DppsValidateFutureGPT6PlusReasoningEffort(listedAstra, "ultra"))
		require.NoError(t, openai.DppsValidateFutureGPT6PlusRawEffort(listedAstra, openai.DppsFutureGPT6PlusBaseID(listedAstra), "high"))
		require.NoError(t, openai.DppsValidateFutureGPT6PlusRawEffort(listedAstra, openai.DppsFutureGPT6PlusBaseID(listedAstra), "none"))

		// Pinned HTTP listing must match the exact same G-17 parity and expose gpt-6.3_astra.
		pinAcc := newPinnedCodexAccount(835, service.StatusActive, true, false)
		pinGrp := &service.Group{
			ID:                        835,
			Platform:                  service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{Enabled: true, AccountIDs: []int64{835}},
		}
		pinUp := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{835: `{"object":"list","data":[{"id":"gpt-6.3_astra"},{"id":"openai/gpt-6.3-astra"},{"id":"gpt-6.3-unseated"},{"id":"gpt-5.3-codex"},{"id":"gpt-6.3-openai-preview"},{"id":"gpt-6.3-liara-preview"},{"id":"gpt_liara_preview"},{"id":"gpt_noqte_1"},{"id":"gpt_upstream_1"},{"id":"gpt_agy_1"},{"id":"gpt_1xai_1"},{"id":"gpt-6.3-chatgpt-plus"},{"id":"gpt_usdt_preview"},{"id":"cx/gpt-6.3-astra"}]}`},
		}
		hPin := &GatewayHandler{openAIGatewayService: dppsNewCustomPinnedOpenAISvc([]service.Account{pinAcc}, pinUp), maxAccountSwitches: 3}
		recPin := httptest.NewRecorder()
		cPin, _ := gin.CreateTestContext(recPin)
		cPin.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		cPin.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &pinGrp.ID, Group: pinGrp})
		hPin.Models(cPin)
		require.Equal(t, http.StatusOK, recPin.Code, recPin.Body.String())
		require.Equal(t, "false", recPin.Header().Get("X-Models-Authoritative"))
		for _, bad := range []string{
			"gpt-6.3-openai-preview", "gpt-6.3-liara-preview", "gpt_liara_preview", "gpt_noqte_1", "gpt_upstream_1",
			"gpt_agy_1", "gpt_1xai_1", "gpt-6.3-chatgpt-plus", "gpt_usdt_preview", "cx/gpt-6.3-astra",
		} {
			require.NotContains(t, recPin.Body.String(), bad, "pinned HTTP leaked %q", bad)
		}
		require.Contains(t, recPin.Body.String(), `"gpt-6.3_astra"`)
		require.Contains(t, recPin.Body.String(), `"openai/gpt-6.3-astra"`)
		require.Contains(t, recPin.Body.String(), `"gpt-6.3-unseated"`)
		require.Contains(t, recPin.Body.String(), `"gpt-5.3-codex"`)
	})

	t.Run("pinned_cross_contributor_secrets_and_shadow_owner_lookup_failure_fail_closed", func(t *testing.T) {
		bOpaqueKey := "contrib-b-opaque-api-secret"
		bAcctID := "acct-contrib-b-secret"
		accA := newPinnedCodexAccount(841, service.StatusActive, true, false)
		accA.Credentials["model_mapping"] = map[string]any{
			"gpt-6.3-astra": "gpt-6.3-astra",
			bOpaqueKey:      "gpt-6.3-astra",
			bAcctID:         "gpt-6.3-astra",
		}
		accB := newPinnedCodexAccount(842, service.StatusActive, true, false)
		accB.Credentials["api_key"] = bOpaqueKey
		accB.Extra = map[string]any{"chatgpt_account_id": bAcctID}

		pinGrp := &service.Group{
			ID:       841,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{accA.ID, accB.ID},
			},
		}
		up := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				accA.ID: `{"object":"list","data":[{"id":"gpt-6.3-astra"}]}`,
				accB.ID: `{"object":"list","data":[{"id":"gpt-6.3-astra"}]}`,
			},
		}
		og := dppsNewCustomPinnedOpenAISvc([]service.Account{accA, accB}, up)
		h := &GatewayHandler{openAIGatewayService: og, maxAccountSwitches: 3}

		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &pinGrp.ID, Group: pinGrp})
		h.Models(c)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.Equal(t, "false", rec.Header().Get("X-Models-Authoritative"))
		require.Contains(t, rec.Body.String(), `"gpt-6.3-astra"`)
		require.NotContains(t, rec.Body.String(), bOpaqueKey)
		require.NotContains(t, rec.Body.String(), bAcctID)

		_, servedErr := h.DppsServedModelIDs(context.Background(), pinGrp)
		require.Error(t, servedErr)

		// Missing shadow owner on a pinned or non-contributing group member must fail closed.
		missingParent := int64(849)
		shadowOrphan := service.Account{
			ID:              843,
			Platform:        service.PlatformOpenAI,
			Type:            service.AccountTypeOAuth,
			Status:          service.StatusActive,
			Schedulable:     true,
			Concurrency:     1,
			ParentAccountID: &missingParent,
			Credentials:     map[string]any{},
		}
		repoOrphan := &dppsDelegatedTestRepo{
			codexModelsFailoverAccountRepo: codexModelsFailoverAccountRepo{
				accounts: []service.Account{accA, shadowOrphan},
			},
			byID: map[int64]service.Account{
				accA.ID:         accA,
				shadowOrphan.ID: shadowOrphan,
			},
		}
		ogOrphan := service.NewOpenAIGatewayService(
			repoOrphan,
			nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil,
			up,
			nil, nil, nil, nil, nil, nil, nil, nil,
		)
		hOrphan := &GatewayHandler{openAIGatewayService: ogOrphan, maxAccountSwitches: 3}

		_, _, _, liveErr := ogOrphan.DppsFetchPinnedOpenAIModelsListLive(context.Background(), pinGrp, 3)
		require.Error(t, liveErr)
		_, orphanServedErr := hOrphan.DppsServedModelIDs(context.Background(), pinGrp)
		require.Error(t, orphanServedErr)

		recOrp := httptest.NewRecorder()
		cOrp, _ := gin.CreateTestContext(recOrp)
		cOrp.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		cOrp.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &pinGrp.ID, Group: pinGrp})
		hOrphan.Models(cOrp)
		require.NotEqual(t, http.StatusOK, recOrp.Code)
		require.Equal(t, "false", recOrp.Header().Get("X-Models-Authoritative"))

		// Also when the failing shadow account is directly in CodexModelsManifestConfig.AccountIDs, fetch fails closed too.
		pinGrpWithShadow := &service.Group{
			ID:       843,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{accA.ID, shadowOrphan.ID},
			},
		}
		_, _, _, liveShadowErr := ogOrphan.DppsFetchPinnedOpenAIModelsListLive(context.Background(), pinGrpWithShadow, 3)
		require.Error(t, liveShadowErr)
		_, shadowServedErr := hOrphan.DppsServedModelIDs(context.Background(), pinGrpWithShadow)
		require.Error(t, shadowServedErr)
	})

	t.Run("composite_and_non_openai_dirty_mappings_fail_closed_in_served_ids_and_events", func(t *testing.T) {
		dirtyAnthropic := service.Account{
			ID:          851,
			Platform:    service.PlatformAnthropic,
			Type:        service.AccountTypeAPIKey,
			Status:      service.StatusActive,
			Schedulable: true,
			Concurrency: 1,
			Credentials: map[string]any{
				"api_key": "sk-ant-secret-851",
				"model_mapping": map[string]any{
					"claude-sonnet-4-6": "claude-sonnet-4-6",
					"gpt_liara_preview": "claude-sonnet-4-6",
				},
			},
		}
		dirtyCompositeRepo := &gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{
				851: {dirtyAnthropic},
				852: {dirtyAnthropic},
			},
		}
		gwDirty := service.NewGatewayService(dirtyCompositeRepo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		hDirty := &GatewayHandler{gatewayService: gwDirty, maxAccountSwitches: 3}

		antGrp := &service.Group{ID: 851, Name: "ant-dirty", Platform: service.PlatformAnthropic}
		compGrp := &service.Group{ID: 852, Name: "comp-dirty", Platform: service.PlatformComposite}
		compAllowGrp := &service.Group{
			ID:             852,
			Name:           "comp-allow",
			Platform:       service.PlatformComposite,
			ModelAllowlist: service.GroupModelAllowlist{Enabled: true, Models: []string{"claude-sonnet-4-6", "gpt_liara_preview"}},
		}

		_, antErr := hDirty.DppsServedModelIDs(context.Background(), antGrp)
		require.Error(t, antErr)
		_, compErr := hDirty.DppsServedModelIDs(context.Background(), compGrp)
		require.Error(t, compErr)
		_, compAllowErr := hDirty.DppsServedModelIDs(context.Background(), compAllowGrp)
		require.Error(t, compAllowErr)

		service.SetDppsEventsServedModelsLister(hDirty.DppsServedModelIDs)
		t.Cleanup(func() { service.SetDppsEventsServedModelsLister(nil) })

		ds := service.NewDppsEventsDataSource(
			nil,
			&dppsStaticGroupRepo{groups: []service.Group{*antGrp, *compGrp}},
			gwDirty,
			nil,
			nil,
		)
		lists, lerr := ds.GroupModelLists(context.Background())
		require.NoError(t, lerr)
		require.Len(t, lists, 2)
		require.True(t, lists[0].Unavailable)
		require.True(t, lists[1].Unavailable)

		// Clean composite & non-OpenAI groups succeed cleanly.
		cleanAnt := dirtyAnthropic
		cleanAnt.Credentials = map[string]any{
			"api_key": "sk-ant-secret-851",
			"model_mapping": map[string]any{
				"claude-sonnet-4-6": "claude-sonnet-4-6",
			},
		}
		dirtyCompositeRepo.byGroup[851] = []service.Account{cleanAnt}
		dirtyCompositeRepo.byGroup[852] = []service.Account{cleanAnt}
		gwClean := service.NewGatewayService(dirtyCompositeRepo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		hClean := &GatewayHandler{gatewayService: gwClean, maxAccountSwitches: 3}

		antIDs, err := hClean.DppsServedModelIDs(context.Background(), antGrp)
		require.NoError(t, err)
		require.Equal(t, []string{"claude-sonnet-4-6"}, antIDs)
		compIDs, err := hClean.DppsServedModelIDs(context.Background(), compGrp)
		require.NoError(t, err)
		require.Equal(t, []string{"claude-sonnet-4-6"}, compIDs)
	})

	t.Run("pinned_cross_member_numeric_created_secret_scrubbed_on_list_and_retrieve", func(t *testing.T) {
		numSecret := "1790123456"
		accA := newPinnedCodexAccount(861, service.StatusActive, true, false)
		accB := newPinnedCodexAccount(862, service.StatusActive, true, false)
		accB.Credentials["api_key"] = numSecret

		pinGrp := &service.Group{
			ID:       861,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{accA.ID, accB.ID},
			},
		}
		up := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				accA.ID: `{"object":"list","data":[{"id":"gpt-6.3-astra","created":1790123456}]}`,
				accB.ID: `{"object":"list","data":[{"id":"gpt-5.3-codex","created":1715000000}]}`,
			},
		}
		og := dppsNewCustomPinnedOpenAISvc([]service.Account{accA, accB}, up)
		h := &GatewayHandler{openAIGatewayService: og, maxAccountSwitches: 3}

		recList := requestModelForTest(h, pinGrp, "", "")
		require.Equal(t, http.StatusOK, recList.Code, recList.Body.String())
		require.Equal(t, "false", recList.Header().Get("X-Models-Authoritative"))
		require.NotContains(t, recList.Body.String(), numSecret)

		var listPayload struct {
			Data []map[string]any `json:"data"`
		}
		require.NoError(t, json.Unmarshal(recList.Body.Bytes(), &listPayload))
		byID := make(map[string]map[string]any, len(listPayload.Data))
		for _, item := range listPayload.Data {
			id, _ := item["id"].(string)
			byID[id] = item
		}
		require.Contains(t, byID, "gpt-6.3-astra")
		_, hasScrubbedCreated := byID["gpt-6.3-astra"]["created"]
		require.False(t, hasScrubbedCreated)
		require.Contains(t, byID, "gpt-5.3-codex")
		require.EqualValues(t, 1715000000, byID["gpt-5.3-codex"]["created"])

		recRetrieve := requestModelForTest(h, pinGrp, "gpt-6.3-astra", "")
		require.Equal(t, http.StatusOK, recRetrieve.Code, recRetrieve.Body.String())
		require.Equal(t, "false", recRetrieve.Header().Get("X-Models-Authoritative"))
		require.NotContains(t, recRetrieve.Body.String(), numSecret)

		var retrieveObj map[string]any
		require.NoError(t, json.Unmarshal(recRetrieve.Body.Bytes(), &retrieveObj))
		require.Equal(t, "gpt-6.3-astra", retrieveObj["id"])
		_, hasRetrieveCreated := retrieveObj["created"]
		require.False(t, hasRetrieveCreated)

		recSafe := requestModelForTest(h, pinGrp, "gpt-5.3-codex", "")
		require.Equal(t, http.StatusOK, recSafe.Code, recSafe.Body.String())
		var safeObj map[string]any
		require.NoError(t, json.Unmarshal(recSafe.Body.Bytes(), &safeObj))
		require.EqualValues(t, 1715000000, safeObj["created"])
	})

	t.Run("same_member_numeric_created_secret_scrubbed_on_list_and_retrieve", func(t *testing.T) {
		sameNumSecret := "1790234567"
		accA := newPinnedCodexAccount(865, service.StatusActive, true, false)
		accA.Credentials["api_key"] = sameNumSecret

		pinGrp := &service.Group{
			ID:       865,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{accA.ID},
			},
		}
		up := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				accA.ID: `{"object":"list","data":[{"id":"gpt-6.3-astra","created":1790234567},{"id":"gpt-5.3-codex","created":1715000000}]}`,
			},
		}
		og := dppsNewCustomPinnedOpenAISvc([]service.Account{accA}, up)
		h := &GatewayHandler{openAIGatewayService: og, maxAccountSwitches: 3}

		recList := requestModelForTest(h, pinGrp, "", "")
		require.Equal(t, http.StatusOK, recList.Code, recList.Body.String())
		require.Equal(t, "false", recList.Header().Get("X-Models-Authoritative"))
		require.NotContains(t, recList.Body.String(), sameNumSecret)

		var listPayload struct {
			Data []map[string]any `json:"data"`
		}
		require.NoError(t, json.Unmarshal(recList.Body.Bytes(), &listPayload))
		byID := make(map[string]map[string]any, len(listPayload.Data))
		for _, item := range listPayload.Data {
			id, _ := item["id"].(string)
			byID[id] = item
		}
		require.Contains(t, byID, "gpt-6.3-astra")
		_, hasCreated := byID["gpt-6.3-astra"]["created"]
		require.False(t, hasCreated)
		require.Contains(t, byID, "gpt-5.3-codex")
		require.EqualValues(t, 1715000000, byID["gpt-5.3-codex"]["created"])

		recRetrieve := requestModelForTest(h, pinGrp, "gpt-6.3-astra", "")
		require.Equal(t, http.StatusOK, recRetrieve.Code, recRetrieve.Body.String())
		require.Equal(t, "false", recRetrieve.Header().Get("X-Models-Authoritative"))
		require.NotContains(t, recRetrieve.Body.String(), sameNumSecret)

		var retrieveObj map[string]any
		require.NoError(t, json.Unmarshal(recRetrieve.Body.Bytes(), &retrieveObj))
		require.Equal(t, "gpt-6.3-astra", retrieveObj["id"])
		_, hasRetrieveCreated := retrieveObj["created"]
		require.False(t, hasRetrieveCreated)
	})
}

type dppsDelegatedTestRepo struct {
	codexModelsFailoverAccountRepo
	byID map[int64]service.Account
}

func (r *dppsDelegatedTestRepo) GetByID(_ context.Context, id int64) (*service.Account, error) {
	acc, ok := r.byID[id]
	if !ok {
		return nil, service.ErrNoAvailableAccounts
	}
	return &acc, nil
}

type dppsScriptedUpstream struct {
	service.HTTPUpstream
	fn func(req *http.Request) (*http.Response, error)
}

func (u *dppsScriptedUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	return u.fn(req)
}

type dppsPhasedAccountRepo struct {
	service.AccountRepository
	phase *atomic.Int32
	byPh  map[int32][]service.Account
}

func (r *dppsPhasedAccountRepo) GetByID(_ context.Context, id int64) (*service.Account, error) {
	for _, list := range r.byPh {
		for i := range list {
			if list[i].ID == id {
				acc := list[i]
				return &acc, nil
			}
		}
	}
	return nil, service.ErrNoAvailableAccounts
}

func (r *dppsPhasedAccountRepo) ListSchedulableByPlatform(_ context.Context, platform string) ([]service.Account, error) {
	src := r.byPh[r.phase.Load()]
	out := make([]service.Account, 0, len(src))
	for _, a := range src {
		if a.Platform == platform {
			out = append(out, a)
		}
	}
	return out, nil
}

func (r *dppsPhasedAccountRepo) ListSchedulableByGroupID(_ context.Context, _ int64) ([]service.Account, error) {
	return append([]service.Account(nil), r.byPh[r.phase.Load()]...), nil
}

func (r *dppsPhasedAccountRepo) ListByGroup(ctx context.Context, groupID int64) ([]service.Account, error) {
	return r.ListSchedulableByGroupID(ctx, groupID)
}

func (r *dppsPhasedAccountRepo) ListModelAvailabilityCandidates(_ context.Context, _ *int64, _ []string, _ bool) ([]service.Account, error) {
	return append([]service.Account(nil), r.byPh[r.phase.Load()]...), nil
}

type dppsSplitSchedulableGroupRepo struct {
	codexModelsFailoverAccountRepo
}

func (r dppsSplitSchedulableGroupRepo) onlySchedulable() []service.Account {
	out := make([]service.Account, 0, len(r.accounts))
	for _, a := range r.accounts {
		if a.Status == service.StatusActive && a.Schedulable {
			out = append(out, a)
		}
	}
	return out
}

func (r dppsSplitSchedulableGroupRepo) ListSchedulable(_ context.Context) ([]service.Account, error) {
	return r.onlySchedulable(), nil
}

func (r dppsSplitSchedulableGroupRepo) ListSchedulableByGroupID(_ context.Context, _ int64) ([]service.Account, error) {
	return r.onlySchedulable(), nil
}

func (r dppsSplitSchedulableGroupRepo) ListSchedulableByPlatform(_ context.Context, platform string) ([]service.Account, error) {
	out := make([]service.Account, 0, len(r.accounts))
	for _, a := range r.onlySchedulable() {
		if a.Platform == platform {
			out = append(out, a)
		}
	}
	return out, nil
}

func (r dppsSplitSchedulableGroupRepo) ListSchedulableByGroupIDAndPlatform(_ context.Context, _ int64, platform string) ([]service.Account, error) {
	out := make([]service.Account, 0, len(r.accounts))
	for _, a := range r.onlySchedulable() {
		if a.Platform == platform {
			out = append(out, a)
		}
	}
	return out, nil
}

func (r dppsSplitSchedulableGroupRepo) ListModelAvailabilityCandidates(_ context.Context, _ *int64, _ []string, _ bool) ([]service.Account, error) {
	return r.onlySchedulable(), nil
}

type dppsMutableSplitGroupRepo struct {
	service.AccountRepository
	mu       sync.Mutex
	accounts []service.Account
}

func (r *dppsMutableSplitGroupRepo) setAccounts(accs []service.Account) {
	r.mu.Lock()
	r.accounts = append([]service.Account(nil), accs...)
	r.mu.Unlock()
}

func (r *dppsMutableSplitGroupRepo) snapshot() []service.Account {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]service.Account(nil), r.accounts...)
}

func (r *dppsMutableSplitGroupRepo) onlySchedulable(platform string) []service.Account {
	all := r.snapshot()
	out := make([]service.Account, 0, len(all))
	for _, a := range all {
		if a.Status == service.StatusActive && a.Schedulable && (platform == "" || a.Platform == platform) {
			out = append(out, a)
		}
	}
	return out
}

func (r *dppsMutableSplitGroupRepo) GetByID(_ context.Context, id int64) (*service.Account, error) {
	for _, a := range r.snapshot() {
		if a.ID == id {
			acc := a
			return &acc, nil
		}
	}
	return nil, service.ErrNoAvailableAccounts
}

func (r *dppsMutableSplitGroupRepo) ListByGroup(_ context.Context, _ int64) ([]service.Account, error) {
	return r.snapshot(), nil
}

func (r *dppsMutableSplitGroupRepo) ListSchedulable(_ context.Context) ([]service.Account, error) {
	return r.onlySchedulable(""), nil
}

func (r *dppsMutableSplitGroupRepo) ListSchedulableByGroupID(_ context.Context, _ int64) ([]service.Account, error) {
	return r.onlySchedulable(""), nil
}

func (r *dppsMutableSplitGroupRepo) ListSchedulableByPlatform(_ context.Context, platform string) ([]service.Account, error) {
	return r.onlySchedulable(platform), nil
}

func (r *dppsMutableSplitGroupRepo) ListSchedulableByGroupIDAndPlatform(_ context.Context, _ int64, platform string) ([]service.Account, error) {
	return r.onlySchedulable(platform), nil
}

func (r *dppsMutableSplitGroupRepo) ListModelAvailabilityCandidates(_ context.Context, _ *int64, _ []string, _ bool) ([]service.Account, error) {
	return r.onlySchedulable(""), nil
}

func TestDppsOpenAIModelsHTTP_PausedMemberVendorShortSecretAndSiblingCatalogSecrets(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("unpinned_paused_member_secret_scrubbed_in_mapping_and_live_manifest", func(t *testing.T) {
		disabledSec := "disabled-member-opaque-val"
		var return503 atomic.Bool
		var cleanManifest atomic.Bool
		manifestSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if return503.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"upstream outage"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if cleanManifest.Load() {
				w.Header().Set("ETag", `"unpinned-clean-v2"`)
				_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-astra"}]}`))
				return
			}
			w.Header().Set("ETag", `"unpinned-paused-v1"`)
			_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-6.3-astra"},{"slug":"` + disabledSec + `"}]}`))
		}))
		defer manifestSrv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", manifestSrv.URL)

		activeOAuth := service.Account{
			ID:          871,
			Name:        "active-oauth-871",
			Platform:    service.PlatformOpenAI,
			Type:        service.AccountTypeOAuth,
			Status:      service.StatusActive,
			Schedulable: true,
			Priority:    1,
			Concurrency: 1,
			Credentials: map[string]any{
				"access_token": "tok-active-871",
				"model_mapping": map[string]any{
					"gpt-6.3-astra": "gpt-6.3-astra",
					disabledSec:     "gpt-6.3-astra",
				},
			},
		}
		disabledAcc := service.Account{
			ID:          872,
			Name:        "disabled-member-872",
			Platform:    service.PlatformOpenAI,
			Type:        service.AccountTypeAPIKey,
			Status:      service.StatusDisabled,
			Schedulable: false,
			Priority:    2,
			Concurrency: 1,
			Credentials: map[string]any{
				"api_key":  disabledSec,
				"base_url": "https://disabled-872.example/v1",
			},
		}
		repo := &dppsMutableSplitGroupRepo{accounts: []service.Account{activeOAuth, disabledAcc}}
		grp := &service.Group{ID: 871, Platform: service.PlatformOpenAI}
		dppsDeleteCacheEntryForTest(dppsLiveModelsKeyForGroup(grp))

		var nowNanos atomic.Int64
		t0 := time.Now()
		nowNanos.Store(t0.UnixNano())

		og := service.NewOpenAIGatewayService(
			repo,
			nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil,
			nil,
			nil, nil, nil, nil, nil, nil, nil, nil,
		)
		og.DppsSetCatalogCacheNow(func() time.Time { return time.Unix(0, nowNanos.Load()) })
		gw := service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		h := &GatewayHandler{gatewayService: gw, openAIGatewayService: og, maxAccountSwitches: 3}

		// 1. Initial contaminated observation strips disabledSec and evicts per-account cache.
		recList := requestModelForTest(h, grp, "", "")
		require.Equal(t, http.StatusOK, recList.Code, recList.Body.String())
		require.Equal(t, "false", recList.Header().Get("X-Models-Authoritative"))
		require.NotContains(t, recList.Body.String(), disabledSec)
		require.Contains(t, recList.Body.String(), `"gpt-6.3-astra"`)

		cachedAfterStrip, okAfterStrip := dppsPeekCacheEntryForTest(dppsLiveModelsKeyForGroup(grp))
		if okAfterStrip {
			require.NotContains(t, cachedAfterStrip, disabledSec)
		}

		recSecretRetrieve := requestModelForTest(h, grp, disabledSec, "")
		require.Equal(t, http.StatusNotFound, recSecretRetrieve.Code, recSecretRetrieve.Body.String())
		require.Contains(t, recSecretRetrieve.Body.String(), `"code":"model_not_found"`)
		require.NotContains(t, recSecretRetrieve.Body.String(), `"object":"model"`)
		require.NotContains(t, recSecretRetrieve.Body.String(), "tok-active-871")

		recCleanRetrieve := requestModelForTest(h, grp, "gpt-6.3-astra", "")
		require.Equal(t, http.StatusOK, recCleanRetrieve.Code, recCleanRetrieve.Body.String())

		// 2. Rotate paused member key & clean mapping on the SAME og/gw/h while keeping active
		//    account ID/token/group cache key unchanged; switch upstream to HTTP 503 outage and
		//    test BOTH fresh (t0) and stale (t0+90s) list + retrieve reads.
		return503.Store(true)
		activeClean := activeOAuth
		activeClean.Credentials = map[string]any{
			"access_token": "tok-active-871",
			"model_mapping": map[string]any{
				"gpt-6.3-astra": "gpt-6.3-astra",
			},
		}
		rotatedDisabled := disabledAcc
		rotatedDisabled.Credentials = map[string]any{
			"api_key":  "disabled-rotated-v2",
			"base_url": "https://disabled-872.example/v1",
		}
		repo.setAccounts([]service.Account{activeClean, rotatedDisabled})
		gw.InvalidateAvailableModelsCache(&grp.ID, service.PlatformOpenAI)

		for _, ts := range []time.Time{t0, t0.Add(90 * time.Second)} {
			nowNanos.Store(ts.UnixNano())
			recOutageList := requestModelForTest(h, grp, "", "")
			require.Equal(t, http.StatusOK, recOutageList.Code, recOutageList.Body.String())
			require.Equal(t, "false", recOutageList.Header().Get("X-Models-Authoritative"))
			require.NotContains(t, recOutageList.Body.String(), disabledSec)
			require.Contains(t, recOutageList.Body.String(), `"gpt-6.3-astra"`)

			recOutage404 := requestModelForTest(h, grp, disabledSec, "")
			require.Equal(t, http.StatusNotFound, recOutage404.Code)
			require.Contains(t, recOutage404.Body.String(), `"code":"model_not_found"`)
			require.NotContains(t, recOutage404.Body.String(), `"object":"model"`)
		}

		// 3. Clean recovery on the SAME og/gw/h: succeeds live (no false definitive reject),
		//    caches cleanly, and returns X-Models-Authoritative: true, then warm cache reads stay clean.
		return503.Store(false)
		cleanManifest.Store(true)
		recCleanLive := requestModelForTest(h, grp, "", "")
		require.Equal(t, http.StatusOK, recCleanLive.Code, recCleanLive.Body.String())
		require.Equal(t, "true", recCleanLive.Header().Get("X-Models-Authoritative"))
		cachedClean, okClean := dppsPeekCacheEntryForTest(dppsLiveModelsKeyForGroup(grp))
		require.True(t, okClean)
		require.Equal(t, []string{"gpt-6.3-astra"}, cachedClean)

		recWarmList := requestModelForTest(h, grp, "", "")
		require.Equal(t, http.StatusOK, recWarmList.Code, recWarmList.Body.String())
		require.NotContains(t, recWarmList.Body.String(), disabledSec)
		require.Contains(t, recWarmList.Body.String(), `"gpt-6.3-astra"`)
		recWarmRetrieve := requestModelForTest(h, grp, "gpt-6.3-astra", "")
		require.Equal(t, http.StatusOK, recWarmRetrieve.Code, recWarmRetrieve.Body.String())
	})

	t.Run("pinned_and_unpinned_vendor_qualified_short_secret_k9x", func(t *testing.T) {
		acc := newPinnedCodexAccount(875, service.StatusActive, true, false)
		acc.Credentials["api_key"] = "k9x"
		acc.Credentials["model_mapping"] = map[string]any{
			"openai/k9x":         "gpt-6.3-astra",
			"openai/gpt-6.3-k9x": "gpt-6.3-astra",
			"gpt-6.3-astra":      "gpt-6.3-astra",
		}
		up := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				acc.ID: `{"object":"list","data":[{"id":"openai/k9x"},{"id":"openai/gpt-6.3-k9x"},{"id":"gpt-6.3-astra"}]}`,
			},
		}
		repo := codexModelsFailoverAccountRepo{accounts: []service.Account{acc}}
		og := service.NewOpenAIGatewayService(
			repo,
			nil, nil, nil, nil, nil, nil, &config.Config{RunMode: config.RunModeSimple}, nil, nil, nil, nil, nil,
			up,
			nil, nil, nil, nil, nil, nil, nil, nil,
		)
		gw := service.NewGatewayService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		h := &GatewayHandler{gatewayService: gw, openAIGatewayService: og, maxAccountSwitches: 3}

		assertShortSecret := func(t *testing.T, grp *service.Group) {
			t.Helper()
			recList := requestModelForTest(h, grp, "", "")
			require.Equal(t, http.StatusOK, recList.Code, recList.Body.String())
			require.Equal(t, "false", recList.Header().Get("X-Models-Authoritative"))
			require.NotContains(t, recList.Body.String(), `"openai/k9x"`)
			require.Contains(t, recList.Body.String(), `"openai/gpt-6.3-k9x"`)

			recBad := requestModelForTest(h, grp, "openai/k9x", "")
			require.Equal(t, http.StatusNotFound, recBad.Code, recBad.Body.String())
			require.Contains(t, recBad.Body.String(), `"code":"model_not_found"`)
			require.NotContains(t, recBad.Body.String(), `"object":"model"`)

			recOK := requestModelForTest(h, grp, "openai/gpt-6.3-k9x", "")
			require.Equal(t, http.StatusOK, recOK.Code, recOK.Body.String())
		}

		assertShortSecret(t, &service.Group{
			ID:       875,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{acc.ID},
			},
		})
		assertShortSecret(t, &service.Group{
			ID:       876,
			Platform: service.PlatformOpenAI,
		})
	})

	t.Run("upstream_sibling_access_token_stripped_cold_and_cached", func(t *testing.T) {
		// 1. Standard /v1/models upstream JSON with access_token in envelope and another item.
		apiAcc := newPinnedCodexAccount(877, service.StatusActive, true, false)
		apiUp := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				apiAcc.ID: `{"object":"list","access_token":"sib-env-tok-alpha","data":[{"id":"gpt-6.3-astra","access_token":"sib-item-tok-beta"},{"id":"sib-env-tok-alpha"},{"id":"sib-item-tok-beta"}]}`,
			},
		}
		ogAPI := dppsNewCustomPinnedOpenAISvc([]service.Account{apiAcc}, apiUp)
		hAPI := &GatewayHandler{openAIGatewayService: ogAPI, maxAccountSwitches: 3}
		pinGrpAPI := &service.Group{
			ID:       877,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{apiAcc.ID},
			},
		}
		for pass := 0; pass < 2; pass++ {
			rec := requestModelForTest(hAPI, pinGrpAPI, "", "")
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Equal(t, "false", rec.Header().Get("X-Models-Authoritative"))
			for _, bad := range []string{"access_token", "sib-env-tok-alpha", "sib-item-tok-beta"} {
				require.NotContains(t, rec.Body.String(), bad)
			}
			require.Contains(t, rec.Body.String(), `"gpt-6.3-astra"`)
		}
		recAPI404 := requestModelForTest(hAPI, pinGrpAPI, "sib-env-tok-alpha", "")
		require.Equal(t, http.StatusNotFound, recAPI404.Code)

		// 2. Codex manifest OAuth JSON with access_token in envelope and another entry.
		manifestSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("ETag", `"sib-manifest-v1"`)
			_, _ = w.Write([]byte(`{"access_token":"man-env-tok-alpha","models":[{"slug":"gpt-6.3-astra","access_token":"man-item-tok-beta"},{"slug":"man-env-tok-alpha"},{"slug":"man-item-tok-beta"}]}`))
		}))
		defer manifestSrv.Close()
		t.Setenv("SUB2API_TEST_CHATGPT_BASE_URL", manifestSrv.URL)

		oauthAcc := service.Account{
			ID:          878,
			Name:        "oauth-sib-878",
			Platform:    service.PlatformOpenAI,
			Type:        service.AccountTypeOAuth,
			Status:      service.StatusActive,
			Schedulable: true,
			Priority:    1,
			Concurrency: 1,
			Credentials: map[string]any{"access_token": "tok-local-oauth-878"},
		}
		ogOAuth := dppsNewCustomPinnedOpenAISvc([]service.Account{oauthAcc}, nil)
		hOAuth := &GatewayHandler{openAIGatewayService: ogOAuth, maxAccountSwitches: 3}
		pinGrpOAuth := &service.Group{
			ID:       878,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{oauthAcc.ID},
			},
		}
		for pass := 0; pass < 2; pass++ {
			rec := requestModelForTest(hOAuth, pinGrpOAuth, "", "")
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Equal(t, "false", rec.Header().Get("X-Models-Authoritative"))
			for _, bad := range []string{"access_token", "man-env-tok-alpha", "man-item-tok-beta"} {
				require.NotContains(t, rec.Body.String(), bad)
			}
			require.Contains(t, rec.Body.String(), `"gpt-6.3-astra"`)
		}
		recOAuth404 := requestModelForTest(hOAuth, pinGrpOAuth, "man-item-tok-beta", "")
		require.Equal(t, http.StatusNotFound, recOAuth404.Code)

		// 3. Duplicate-key envelope metadata and duplicate-key model entries must still strip sibling IDs
		//    and mark X-Models-Authoritative: false cold and cached, while over-depth >64 fails closed (502).
		dupAcc := newPinnedCodexAccount(879, service.StatusActive, true, false)
		dupUp := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				dupAcc.ID: `{"object":"list","meta":{"note":"a","note":"b","access_token":"dup-env-http-tok"},"data":[{"id":"gpt-6.3-astra"},{"id":"gpt-6.3-dupentry","nested":{"k":"1","k":"2"},"access_token":"dup-entry-tok-1","access_token":"dup-entry-tok-2"},{"id":"dup-env-http-tok"},{"id":"dup-entry-tok-1"},{"id":"dup-entry-tok-2"}]}`,
			},
		}
		ogDup := dppsNewCustomPinnedOpenAISvc([]service.Account{dupAcc}, dupUp)
		hDup := &GatewayHandler{openAIGatewayService: ogDup, maxAccountSwitches: 3}
		pinGrpDup := &service.Group{
			ID:       879,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{dupAcc.ID},
			},
		}
		for pass := 0; pass < 2; pass++ {
			rec := requestModelForTest(hDup, pinGrpDup, "", "")
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Equal(t, "false", rec.Header().Get("X-Models-Authoritative"))
			for _, bad := range []string{"meta", "access_token", "dup-env-http-tok", "gpt-6.3-dupentry", "dup-entry-tok-1", "dup-entry-tok-2"} {
				require.NotContains(t, rec.Body.String(), bad)
			}
			require.Contains(t, rec.Body.String(), `"gpt-6.3-astra"`)
		}

		// Over-depth >64 entry rejects before caching/projecting (502 Bad Gateway).
		deepObj := strings.Repeat(`{"a":`, 65) + `{"access_token":"deep-http-tok"}` + strings.Repeat(`}`, 65)
		deepAcc := newPinnedCodexAccount(880, service.StatusActive, true, false)
		deepUp := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				deepAcc.ID: `{"object":"list","data":[{"id":"gpt-6.3-astra","deep":` + deepObj + `}]}`,
			},
		}
		ogDeep := dppsNewCustomPinnedOpenAISvc([]service.Account{deepAcc}, deepUp)
		hDeep := &GatewayHandler{openAIGatewayService: ogDeep, maxAccountSwitches: 3}
		pinGrpDeep := &service.Group{
			ID:       880,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{deepAcc.ID},
			},
		}
		recDeep := requestModelForTest(hDeep, pinGrpDeep, "", "")
		require.Equal(t, http.StatusBadGateway, recDeep.Code, recDeep.Body.String())
		require.NotContains(t, recDeep.Body.String(), "deep-http-tok")

		// 4. Polish 2 HTTP: standalone cookie and authorization: Token ... on envelope & entry
		//    are stripped from body and sibling model IDs on cold & warm cache hits.
		hdrFieldAcc := newPinnedCodexAccount(881, service.StatusActive, true, false)
		hdrFieldUp := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				hdrFieldAcc.ID: `{"object":"list","cookie":"sid=http-cookie-sec","authorization":"Token http-env-auth-sec","data":[{"id":"gpt-6.3-astra","set-cookie":"p=http-item-cookie","authorization":"Token http-item-auth"},{"id":"http-cookie-sec"},{"id":"http-env-auth-sec"},{"id":"http-item-cookie"},{"id":"http-item-auth"}]}`,
			},
		}
		ogHdr := dppsNewCustomPinnedOpenAISvc([]service.Account{hdrFieldAcc}, hdrFieldUp)
		hHdr := &GatewayHandler{openAIGatewayService: ogHdr, maxAccountSwitches: 3}
		pinGrpHdr := &service.Group{
			ID:       881,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{hdrFieldAcc.ID},
			},
		}
		for pass := 0; pass < 2; pass++ {
			rec := requestModelForTest(hHdr, pinGrpHdr, "", "")
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Equal(t, "false", rec.Header().Get("X-Models-Authoritative"))
			for _, bad := range []string{"http-cookie-sec", "http-env-auth-sec", "http-item-cookie", "http-item-auth"} {
				require.NotContains(t, rec.Body.String(), bad)
			}
			require.Contains(t, rec.Body.String(), `"gpt-6.3-astra"`)
		}
		require.Equal(t, http.StatusNotFound, requestModelForTest(hHdr, pinGrpHdr, "http-cookie-sec", "").Code)
		require.Equal(t, http.StatusNotFound, requestModelForTest(hHdr, pinGrpHdr, "http-item-auth", "").Code)

		// 5. Polish 3 HTTP: response-derived access_token carried through projectAccountModelsBody
		//    on BOTH cold and warm cache hits strips matching model_mapping aliases on list & retrieve.
		aliasAcc := newPinnedCodexAccount(882, service.StatusActive, true, false)
		aliasAcc.Credentials["model_mapping"] = map[string]any{
			"resp-mapped-alias-sec": "gpt-6.3-astra",
			"clean-mapped-alias":    "gpt-6.3-astra",
		}
		aliasUp := &codexModelsPinnedHTTPUpstream{
			bodies: map[int64]string{
				aliasAcc.ID: `{"object":"list","access_token":"resp-mapped-alias-sec","data":[{"id":"gpt-6.3-astra"}]}`,
			},
		}
		ogAlias := dppsNewCustomPinnedOpenAISvc([]service.Account{aliasAcc}, aliasUp)
		hAlias := &GatewayHandler{openAIGatewayService: ogAlias, maxAccountSwitches: 3}
		pinGrpAlias := &service.Group{
			ID:       882,
			Platform: service.PlatformOpenAI,
			CodexModelsManifestConfig: service.GroupCodexModelsManifestConfig{
				Enabled:    true,
				AccountIDs: []int64{aliasAcc.ID},
			},
		}
		for pass := 0; pass < 2; pass++ {
			rec := requestModelForTest(hAlias, pinGrpAlias, "", "")
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Equal(t, "false", rec.Header().Get("X-Models-Authoritative"))
			require.NotContains(t, rec.Body.String(), "resp-mapped-alias-sec")
			require.Contains(t, rec.Body.String(), `"clean-mapped-alias"`)

			recAlias404 := requestModelForTest(hAlias, pinGrpAlias, "resp-mapped-alias-sec", "")
			require.Equal(t, http.StatusNotFound, recAlias404.Code)
			require.Equal(t, http.StatusOK, requestModelForTest(hAlias, pinGrpAlias, "clean-mapped-alias", "").Code)
		}
	})
}
