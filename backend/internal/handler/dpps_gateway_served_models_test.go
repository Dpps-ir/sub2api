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

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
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
	dppsLiveOpenAIModelsCache.Lock()
	dppsLiveOpenAIModelsCache.entries[key] = &dppsLiveModelsCacheEntry{
		models:      append([]string(nil), models...),
		lastTouched: dppsLiveModelsNow(),
	}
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

		first := h.dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		require.Contains(t, first, "gpt-6.3-astra")
		require.Contains(t, first, "gpt-6.4-cached")

		fail.Store(true)
		// Use a fresh OpenAIGatewayService instance so OpenAIGatewayService's per-instance TTL cache
		// is cold and hits the 503 server while dppsLiveOpenAIModelsCache still holds the group's last list.
		ohOutage := newPinnedCodexTestHandler([]service.Account{seat}, nil, 3)
		hOutage := &GatewayHandler{
			gatewayService:       h.gatewayService,
			openAIGatewayService: ohOutage.gatewayService,
			maxAccountSwitches:   3,
		}
		duringOutage := hOutage.dppsMergeLiveOpenAIModels(context.Background(), key, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		require.Contains(t, duringOutage, "gpt-6.3-astra")
		require.Contains(t, duringOutage, "gpt-6.4-cached")

		// Changing group allowlist config invalidates cached key reuse.
		changedGroup := &service.Group{
			ID:             group.ID,
			Platform:       service.PlatformOpenAI,
			ModelAllowlist: service.GroupModelAllowlist{Enabled: true, Models: []string{"gpt-6.1-sol"}},
		}
		changedKey := &service.APIKey{GroupID: &changedGroup.ID, Group: changedGroup}
		changedConfigRes := hOutage.dppsMergeLiveOpenAIModels(context.Background(), changedKey, service.PlatformOpenAI, []string{"gpt-6.1-sol"})
		require.Equal(t, []string{"gpt-6.1-sol"}, changedConfigRes)

		ids, err := hOutage.DppsServedModelIDs(context.Background(), group)
		require.Error(t, err)
		require.Nil(t, ids)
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
		dppsSetCacheEntryForTest(budgetCacheKey, []string{"gpt-6.4-kept"})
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
		newHTTPHandler := func() *GatewayHandler {
			return &GatewayHandler{
				gatewayService:       gwSvc,
				openAIGatewayService: newPinnedCodexTestHandler([]service.Account{seat}, nil, 3).gatewayService,
				maxAccountSwitches:   3,
			}
		}
		callHTTP := func() (int, string, []string) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{GroupID: &group.ID, Group: group})
			newHTTPHandler().Models(c)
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
		mode.Store(1)
		code, hdr, ids = callHTTP()
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, "false", hdr)
		require.Contains(t, ids, "gpt-6.4-live-test")

		// Definitive 400 marks X-Models-Authoritative: false and retires entry cleanly.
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
}
