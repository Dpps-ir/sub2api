//go:build unit

package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// ---- fakes -------------------------------------------------------------------

type dppsEvtOutbox struct {
	mu   sync.Mutex
	recs map[string]*dppsEvtOutboxRow
	ord  []string
}

type dppsEvtOutboxRow struct {
	DppsEventOutboxRecord
	Status    string
	LastError string
}

func dppsNewEvtOutbox() *dppsEvtOutbox { return &dppsEvtOutbox{recs: map[string]*dppsEvtOutboxRow{}} }

func (o *dppsEvtOutbox) Insert(_ context.Context, rec DppsEventOutboxRecord) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, dup := o.recs[rec.ID]; dup {
		return nil // like the real table: ON CONFLICT (id) DO NOTHING
	}
	o.recs[rec.ID] = &dppsEvtOutboxRow{DppsEventOutboxRecord: rec, Status: "pending"}
	o.ord = append(o.ord, rec.ID)
	return nil
}

func (o *dppsEvtOutbox) ListDue(_ context.Context, now time.Time, limit int) ([]DppsEventOutboxRecord, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []DppsEventOutboxRecord
	for _, id := range o.ord {
		r := o.recs[id]
		if r.Status == "pending" && !r.NextAttemptAt.After(now) && len(out) < limit {
			out = append(out, r.DppsEventOutboxRecord)
		}
	}
	return out, nil
}

func (o *dppsEvtOutbox) MarkSent(_ context.Context, id string, _ time.Time) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.recs[id].Status = "sent"
	o.recs[id].Attempts++
	return nil
}

func (o *dppsEvtOutbox) Reschedule(_ context.Context, id string, attempts int, next time.Time, errClass string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	r := o.recs[id]
	r.Attempts, r.NextAttemptAt, r.LastError = attempts, next, errClass
	return nil
}

func (o *dppsEvtOutbox) MarkFailed(_ context.Context, id string, attempts int, errClass string, _ time.Time) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	r := o.recs[id]
	r.Status, r.Attempts, r.LastError = "failed", attempts, errClass
	return nil
}

func (o *dppsEvtOutbox) Prune(context.Context, time.Time) (int64, error) { return 0, nil }

func (o *dppsEvtOutbox) types() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []string
	for _, id := range o.ord {
		out = append(out, o.recs[id].Type)
	}
	return out
}

func (o *dppsEvtOutbox) bodies(eventType string) []map[string]any {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []map[string]any
	for _, id := range o.ord {
		if o.recs[id].Type != eventType {
			continue
		}
		var m map[string]any
		_ = json.Unmarshal(o.recs[id].Body, &m)
		out = append(out, m)
	}
	return out
}

func (o *dppsEvtOutbox) status(id string) string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.recs[id].Status
}

type dppsEvtEncryptor struct{}

func (dppsEvtEncryptor) Encrypt(p string) (string, error) {
	return "enc:" + base64.StdEncoding.EncodeToString([]byte(p)), nil
}

func (dppsEvtEncryptor) Decrypt(c string) (string, error) {
	b, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(c, "enc:"))
	return string(b), err
}

type dppsEvtLockCache struct {
	mu    sync.Mutex
	owner map[string]string
}

func (l *dppsEvtLockCache) TryAcquireLeaderLock(_ context.Context, key, owner string, _ time.Duration) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.owner == nil {
		l.owner = map[string]string{}
	}
	if _, held := l.owner[key]; held {
		return false, nil
	}
	l.owner[key] = owner
	return true, nil
}

func (l *dppsEvtLockCache) ReleaseLeaderLock(_ context.Context, key, owner string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.owner[key] == owner {
		delete(l.owner, key)
	}
	return nil
}

type dppsEvtData struct {
	mu       sync.Mutex
	groups   []DppsEventGroupModels
	seats    []map[string]any
	balances map[int64]float64
}

func (d *dppsEvtData) AccountBrief(_ context.Context, id int64) (map[string]any, bool) {
	return map[string]any{"account_name": "seat-" + strings.Repeat("x", int(id)), "platform": "openai"}, true
}

func (d *dppsEvtData) GroupModelLists(context.Context) ([]DppsEventGroupModels, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]DppsEventGroupModels(nil), d.groups...), nil
}

func (d *dppsEvtData) SeatSnapshots(context.Context) ([]map[string]any, error) { return d.seats, nil }
func (d *dppsEvtData) UserBalance(_ context.Context, id int64) (float64, bool) {
	b, ok := d.balances[id]
	return b, ok
}
func (d *dppsEvtData) PriceTableHash() string { return "pricehash" }

func (d *dppsEvtData) setGroups(g ...DppsEventGroupModels) {
	d.mu.Lock()
	d.groups = g
	d.mu.Unlock()
}

// dppsEvtSink is a fake DppsEventSink that records everything handed to it.
type dppsEvtSink struct {
	mu      sync.Mutex
	events  []dppsEvtRecorded
	watched map[int64]float64
	models  int
}

type dppsEvtRecorded struct {
	Type string
	Data map[string]any
}

func (s *dppsEvtSink) Wants(string) bool { return true }
func (s *dppsEvtSink) Emit(_ context.Context, t string, d map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, dppsEvtRecorded{t, d})
}
func (s *dppsEvtSink) BalanceWatch(id int64) (float64, bool) { th, ok := s.watched[id]; return th, ok }
func (s *dppsEvtSink) ScheduleModelsCheck()                  { s.mu.Lock(); s.models++; s.mu.Unlock() }
func (s *dppsEvtSink) byType(t string) []dppsEvtRecorded {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []dppsEvtRecorded
	for _, e := range s.events {
		if e.Type == t {
			out = append(out, e)
		}
	}
	return out
}

func dppsInstallEvtSink(t *testing.T, s DppsEventSink) {
	t.Helper()
	SetDppsEventSink(s)
	t.Cleanup(func() { SetDppsEventSink(nil) })
}

// ---- harness -----------------------------------------------------------------

type dppsEvtHarness struct {
	svc    *DppsEventsService
	outbox *dppsEvtOutbox
	repo   *mockSettingRepo
	data    *dppsEvtData
	clockMu *sync.Mutex
	clock   *time.Time
	srv    *httptest.Server
	mu     sync.Mutex
	hits   []dppsEvtHit
	status func(n int) int
}

type dppsEvtHit struct {
	ID, Sig string
	Body    []byte
}

func dppsNewEvtHarness(t *testing.T, lock LeaderLockCache, outbox *dppsEvtOutbox, repo *mockSettingRepo) *dppsEvtHarness {
	t.Helper()
	h := &dppsEvtHarness{outbox: outbox, repo: repo, data: &dppsEvtData{balances: map[int64]float64{}}}
	if h.outbox == nil {
		h.outbox = dppsNewEvtOutbox()
	}
	if h.repo == nil {
		h.repo = newMockSettingRepo()
	}
	var clockMu sync.Mutex
	clock := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	h.clockMu = &clockMu
	h.clock = &clock
	h.status = func(int) int { return 200 }
	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := make([]byte, 1<<20)
		n, _ := r.Body.Read(body)
		h.mu.Lock()
		h.hits = append(h.hits, dppsEvtHit{ID: r.Header.Get(DppsEventIDHeader), Sig: r.Header.Get(DppsEventSignatureHeader), Body: body[:n]})
		n2 := len(h.hits)
		h.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
		w.WriteHeader(h.status(n2))
	}))
	t.Cleanup(h.srv.Close)
	h.svc = NewDppsEventsService(h.repo, h.outbox, dppsEvtEncryptor{}, func() bool { return true }, h.data, lock, nil, "0.2.23")
	h.svc.allowInsecure = true
	h.svc.httpClient = h.srv.Client()
	h.svc.now = func() time.Time {
		h.clockMu.Lock()
		defer h.clockMu.Unlock()
		return *h.clock
	}
	return h
}

func (h *dppsEvtHarness) configure(t *testing.T, mutate func(*DppsEventsWebhookConfig)) {
	t.Helper()
	cfg := DppsEventsWebhookConfig{Enabled: true, URL: h.srv.URL + "/events", Secret: "s3cret-value"}
	if mutate != nil {
		mutate(&cfg)
	}
	_, err := h.svc.Update(context.Background(), cfg)
	require.NoError(t, err)
}

func (h *dppsEvtHarness) hitCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.hits)
}

func dppsOnlySeatStatus(c *DppsEventsWebhookConfig) { c.EventTypes = []string{DppsEventSeatStatus} }

// ---- signature ---------------------------------------------------------------

func TestDppsSignEventBody_FormatAndVerification(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	body := []byte(`{"id":"1"}`)
	sig := DppsSignEventBody("secret", now, body)

	require.Regexp(t, regexp.MustCompile(`^t=1800000000,v1=[0-9a-f]{64}$`), sig)
	require.True(t, DppsVerifyEventSignature("secret", sig, body, now.Add(time.Minute), 5*time.Minute))
	require.False(t, DppsVerifyEventSignature("other", sig, body, now, 5*time.Minute), "wrong secret")
	require.False(t, DppsVerifyEventSignature("secret", sig, []byte(`{"id":"2"}`), now, 5*time.Minute), "tampered body")
	require.False(t, DppsVerifyEventSignature("secret", sig, body, now.Add(6*time.Minute), 5*time.Minute), "older than 5 minutes")
	require.False(t, DppsVerifyEventSignature("secret", "v1=abc", body, now, 5*time.Minute), "no timestamp")
}

// ---- configuration -----------------------------------------------------------

func TestDppsEventsService_OffByDefaultAndSecretEncryptedAtRest(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	require.False(t, h.svc.Wants(DppsEventSeatStatus), "off until an admin enables it")

	h.configure(t, func(c *DppsEventsWebhookConfig) { c.EventTypes = []string{DppsEventSeatStatus} })
	require.True(t, h.svc.Wants(DppsEventSeatStatus))
	require.False(t, h.svc.Wants(DppsEventSeatUsage), "only the chosen types")

	stored := h.repo.data[dppsSettingKeyEventsWebhookConfig]
	require.NotContains(t, stored, "s3cret-value", "plaintext secret must not be stored")
	require.Contains(t, stored, "enc:")

	cfg, configured, err := h.svc.Get(context.Background())
	require.NoError(t, err)
	require.True(t, configured)
	require.Empty(t, cfg.Secret, "Get never returns the secret")

	// An empty secret on save keeps the stored one.
	_, err = h.svc.Update(context.Background(), DppsEventsWebhookConfig{Enabled: true, URL: h.srv.URL + "/events", EventTypes: []string{DppsEventSeatStatus}})
	require.NoError(t, err)
	require.Contains(t, h.repo.data[dppsSettingKeyEventsWebhookConfig], "enc:czNjcmV0LXZhbHVl")
}

func TestDppsEventsService_UpdateValidation(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.svc.allowInsecure = false

	_, err := h.svc.Update(context.Background(), DppsEventsWebhookConfig{Enabled: true, URL: "http://example.com/e", Secret: "x"})
	require.ErrorIs(t, err, ErrDppsEventsWebhookURLInvalid, "https only")
	_, err = h.svc.Update(context.Background(), DppsEventsWebhookConfig{Enabled: true, URL: "https://127.0.0.1/e", Secret: "x"})
	require.ErrorIs(t, err, ErrDppsEventsWebhookURLInvalid, "no loopback")
	_, err = h.svc.Update(context.Background(), DppsEventsWebhookConfig{Enabled: true, URL: "https://10.1.2.3/e", Secret: "x"})
	require.ErrorIs(t, err, ErrDppsEventsWebhookURLInvalid, "no private address")
	_, err = h.svc.Update(context.Background(), DppsEventsWebhookConfig{URL: "https://93.184.216.34/e", Secret: "x", SnapshotTimeUTC: "25:99"})
	require.ErrorIs(t, err, ErrDppsEventsSnapshotTime)
	_, err = h.svc.Update(context.Background(), DppsEventsWebhookConfig{URL: "https://93.184.216.34/e", Secret: "x", EventTypes: []string{"nope.type"}})
	require.ErrorIs(t, err, ErrDppsEventsUnknownType)
	_, err = h.svc.Update(context.Background(), DppsEventsWebhookConfig{Enabled: true, URL: "https://93.184.216.34/e"})
	require.Error(t, err, "enabled needs a secret")
	_, err = h.svc.Update(context.Background(), DppsEventsWebhookConfig{Enabled: true, URL: "https://93.184.216.34/e", Secret: "x", SnapshotTimeUTC: "03:30"})
	require.NoError(t, err)
}

// ---- delivery ----------------------------------------------------------------

func TestDppsEventsService_DeliversSignedAndOutboxSurvivesFailure(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, dppsOnlySeatStatus)
	h.status = func(n int) int {
		if n == 1 {
			return 500
		}
		return 200
	}
	ctx := context.Background()
	h.svc.Emit(ctx, DppsEventSeatStatus, map[string]any{"account_id": int64(2), "status": "error", "reason": "auth"})
	require.Len(t, h.outbox.types(), 1)
	id := h.outbox.ord[0]

	h.svc.RunOnce(ctx)
	require.Equal(t, 1, h.hitCount())
	require.Equal(t, "pending", h.outbox.status(id), "a failure keeps the event")
	require.Equal(t, 1, h.outbox.recs[id].Attempts)
	require.Equal(t, "http_500", h.outbox.recs[id].LastError)
	require.Equal(t, h.clock.Add(10*time.Second), h.outbox.recs[id].NextAttemptAt, "first retry after 10 s")

	h.svc.RunOnce(ctx) // too early: nothing is sent
	require.Equal(t, 1, h.hitCount())

	*h.clock = h.clock.Add(11 * time.Second)
	h.svc.RunOnce(ctx)
	require.Equal(t, 2, h.hitCount())
	require.Equal(t, "sent", h.outbox.status(id))

	for _, hit := range h.hits {
		require.Equal(t, id, hit.ID, "same event id on every retry")
		require.True(t, DppsVerifyEventSignature("s3cret-value", hit.Sig, hit.Body, *h.clock, 5*time.Minute))
	}
	var env map[string]any
	require.NoError(t, json.Unmarshal(h.hits[1].Body, &env))
	require.Equal(t, id, env["id"])
	require.Equal(t, DppsEventSeatStatus, env["type"])
	require.Equal(t, "0.2.23", env["sub2api_version"])
	require.Equal(t, "seat-xx", env["data"].(map[string]any)["account_name"], "name added from the data source")
}

func TestDppsEventBackoffAndDeadline(t *testing.T) {
	want := []time.Duration{10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second}
	for i, w := range want {
		require.Equal(t, w, dppsEventBackoff(i+1))
	}
	require.Equal(t, time.Hour, dppsEventBackoff(12), "capped at one hour")
	require.Equal(t, time.Hour, dppsEventBackoff(40))

	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, dppsOnlySeatStatus)
	h.status = func(int) int { return 503 }
	ctx := context.Background()
	h.svc.Emit(ctx, DppsEventSeatStatus, map[string]any{"account_id": int64(1), "status": "error"})
	id := h.outbox.ord[0]
	// keep failing for 24 hours of retries
	for i := 0; i < 200 && h.outbox.status(id) == "pending"; i++ {
		h.svc.RunOnce(ctx)
		*h.clock = h.outbox.recs[id].NextAttemptAt
		if h.clock.Sub(h.outbox.recs[id].CreatedAt) > 25*time.Hour {
			break
		}
	}
	require.Equal(t, "failed", h.outbox.status(id), "marked failed after 24 h")
	hitsAtFail := h.hitCount()
	h.svc.RunOnce(ctx)
	require.Equal(t, hitsAtFail, h.hitCount(), "a failed event is never sent again")
}

func TestDppsEventsService_LeaderLockMeansNoDoubleSend(t *testing.T) {
	outbox := dppsNewEvtOutbox()
	repo := newMockSettingRepo()
	lock := &dppsEvtLockCache{}
	a := dppsNewEvtHarness(t, lock, outbox, repo)
	b := dppsNewEvtHarness(t, lock, outbox, repo)
	b.srv.Close()
	b.svc.httpClient = a.srv.Client()
	a.configure(t, dppsOnlySeatStatus)
	b.svc.invalidateConfig()
	b.svc.now = a.svc.now
	// b posts to a's server through the shared stored URL
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		a.svc.Emit(ctx, DppsEventSeatStatus, map[string]any{"account_id": int64(i + 1), "status": "error"})
	}

	var wg sync.WaitGroup
	for _, s := range []*DppsEventsService{a.svc, b.svc} {
		wg.Add(1)
		go func(s *DppsEventsService) { defer wg.Done(); s.RunOnce(ctx) }(s)
	}
	wg.Wait()

	seen := map[string]int{}
	a.mu.Lock()
	for _, hit := range a.hits {
		seen[hit.ID]++
	}
	a.mu.Unlock()
	require.Len(t, seen, 3)
	for id, n := range seen {
		require.Equal(t, 1, n, "event %s sent once", id)
	}

	// A lock held by a peer means this replica sends nothing.
	_, _ = lock.TryAcquireLeaderLock(ctx, dppsEventsLeaderLockKey, "peer", time.Minute)
	a.svc.Emit(ctx, DppsEventSeatStatus, map[string]any{"account_id": int64(9), "status": "error"})
	before := a.hitCount()
	a.svc.RunOnce(ctx)
	require.Equal(t, before, a.hitCount())
}

// ---- seat.limited merge ------------------------------------------------------

func TestDppsEventsService_SeatLimitedMergedWithinAMinute(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, nil)
	ctx := context.Background()
	d := func() map[string]any {
		return map[string]any{"account_id": int64(4), "kind": "rate_limit", "until": "2026-11-20T13:00:00Z"}
	}
	h.svc.Emit(ctx, DppsEventSeatLimited, d())
	h.svc.Emit(ctx, DppsEventSeatLimited, d())
	h.clockMu.Lock()
	*h.clock = h.clock.Add(30 * time.Second)
	h.clockMu.Unlock()
	h.svc.Emit(ctx, DppsEventSeatLimited, d())
	require.Len(t, h.outbox.bodies(DppsEventSeatLimited), 1)
	other := d()
	other["kind"] = "overload"
	h.svc.Emit(ctx, DppsEventSeatLimited, other)
	require.Len(t, h.outbox.bodies(DppsEventSeatLimited), 2, "another kind is its own event")
	h.clockMu.Lock()
	*h.clock = h.clock.Add(2 * time.Minute)
	h.clockMu.Unlock()
	h.svc.Emit(ctx, DppsEventSeatLimited, d())
	require.Len(t, h.outbox.bodies(DppsEventSeatLimited), 3)
}

// ---- models.changed -----------------------------------------------------------

func TestDppsEventsService_ModelsChangedOnlyWhenHashChanges(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, nil)
	ctx := context.Background()
	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g1", Models: []string{"b", "a"}})

	h.svc.CheckModels(ctx)
	first := h.outbox.bodies(DppsEventModelsChanged)
	require.Len(t, first, 1, "a first look reports the whole list as added")
	d := first[0]["data"].(map[string]any)
	require.Equal(t, []any{"a", "b"}, d["added"])
	require.Equal(t, []any{}, d["removed"])
	require.Equal(t, []any{"a", "b"}, d["models"])

	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g1", Models: []string{"a", "b", "a"}}) // same set, other order
	h.svc.CheckModels(ctx)
	require.Len(t, h.outbox.bodies(DppsEventModelsChanged), 1, "same set: no event")

	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g1", Models: []string{"a", "c"}})
	h.svc.CheckModels(ctx)
	got := h.outbox.bodies(DppsEventModelsChanged)
	require.Len(t, got, 2)
	d = got[1]["data"].(map[string]any)
	require.Equal(t, []any{"c"}, d["added"])
	require.Equal(t, []any{"b"}, d["removed"])
	require.EqualValues(t, 1, d["group_id"])

	h.svc.CheckModels(ctx)
	require.Len(t, h.outbox.bodies(DppsEventModelsChanged), 2, "no change since: still two")

	// Transient manifest unavailability must keep last-known state instead of emitting a bogus removal.
	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g1", Unavailable: true})
	h.svc.CheckModels(ctx)
	require.Len(t, h.outbox.bodies(DppsEventModelsChanged), 2, "unavailable group must not publish removals")

	// When the manifest recovers with a new slug, only the genuinely new slug is reported.
	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g1", Models: []string{"a", "c", "gpt-6.3-astra"}})
	h.svc.CheckModels(ctx)
	recovered := h.outbox.bodies(DppsEventModelsChanged)
	require.Len(t, recovered, 3)
	rd := recovered[2]["data"].(map[string]any)
	require.Equal(t, []any{"gpt-6.3-astra"}, rd["added"])
	require.Equal(t, []any{}, rd["removed"])
}

// ---- system and snapshot -------------------------------------------------------

func TestDppsEventsService_SystemStartedAndVersionChanged(t *testing.T) {
	repo := newMockSettingRepo()
	h := dppsNewEvtHarness(t, nil, nil, repo)
	h.configure(t, nil)
	ctx := context.Background()
	h.svc.RunOnce(ctx)
	h.svc.RunOnce(ctx)
	require.Len(t, h.outbox.bodies(DppsEventSystemStarted), 1, "once per start")
	require.Empty(t, h.outbox.bodies(DppsEventVersionChanged), "no earlier version known")

	h2 := dppsNewEvtHarness(t, nil, nil, repo) // a restart on a newer version, same stored state
	h2.svc.version = "0.2.24"
	h2.svc.invalidateConfig()
	h2.svc.RunOnce(ctx)
	require.Len(t, h2.outbox.bodies(DppsEventSystemStarted), 1)
	vc := h2.outbox.bodies(DppsEventVersionChanged)
	require.Len(t, vc, 1)
	require.Equal(t, "0.2.23", vc[0]["data"].(map[string]any)["previous_version"])
}

func TestDppsEventsService_DailySnapshotOncePerDayAtSetTime(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, func(c *DppsEventsWebhookConfig) {
		c.SnapshotTimeUTC = "13:00"
		c.BalanceUserIDs = []int64{7}
	})
	h.data.seats = []map[string]any{{"account_id": 1, "status": "active"}}
	h.data.balances[7] = 12.5
	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g", Models: []string{"m"}})
	ctx := context.Background()

	h.svc.RunOnce(ctx) // 12:00, before the set time
	require.Empty(t, h.outbox.bodies(DppsEventSnapshotDaily))
	*h.clock = time.Date(2026, 11, 20, 13, 0, 5, 0, time.UTC)
	h.svc.RunOnce(ctx)
	h.svc.RunOnce(ctx)
	snaps := h.outbox.bodies(DppsEventSnapshotDaily)
	require.Len(t, snaps, 1)
	d := snaps[0]["data"].(map[string]any)
	require.Equal(t, "pricehash", d["price_table_hash"])
	require.Len(t, d["seats"], 1)
	require.Len(t, d["groups"], 1)
	require.Equal(t, 12.5, d["balances"].([]any)[0].(map[string]any)["balance"])
	*h.clock = h.clock.Add(24 * time.Hour)
	h.svc.RunOnce(ctx)
	require.Len(t, h.outbox.bodies(DppsEventSnapshotDaily), 2, "the next day gets its own")
}

// ---- nothing secret in any event ------------------------------------------------

func TestDppsEventPayloads_NeverCarrySecretLookingFields(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, nil)
	ctx := context.Background()

	// Hostile input: a careless emit point must still not leak.
	h.svc.Emit(ctx, DppsEventSeatUpdated, map[string]any{
		"account_id": int64(3), "access_token": "tok", "refresh_token": "r", "Password": "p", "client_secret": "s",
		"credentials": map[string]any{"api_key": "sk-1"}, "api_key": "sk-2", "owner": "someone@example.com",
		"changed_fields": []string{"credentials"}, "note": "login as bob@corp.io now",
		"nested": map[string]any{"authorization": "Bearer x", "ok": "fine"},
	})
	body := h.outbox.bodies(DppsEventSeatUpdated)[0]
	raw, _ := json.Marshal(body)
	text := strings.ToLower(string(raw))
	for _, bad := range []string{"token", "password", "secret", "sk-1", "sk-2", "bearer", "@", "api_key"} {
		require.NotContains(t, text, bad)
	}
	d := body["data"].(map[string]any)
	require.Equal(t, "fine", d["nested"].(map[string]any)["ok"])
	require.Equal(t, "login as [email] now", d["note"])
	require.Equal(t, []any{"credentials"}, d["changed_fields"], "field names are allowed, values are not")

	require.Equal(t, "auth", DppsSeatErrorReasonClass("HTTP 401 Unauthorized: token abc"))
	require.Equal(t, "refresh_failed", DppsSeatErrorReasonClass("token refresh failed: boom"))
	require.Equal(t, "forbidden", DppsSeatErrorReasonClass("403 forbidden"))
	require.Equal(t, "upstream_code", DppsSeatErrorReasonClass("upstream returned 502"))
	require.Equal(t, "other", DppsSeatErrorReasonClass("weird"))
}

// ---- emit points with a fake sink --------------------------------------------------

func TestDppsSeatUsage_OnlyOnCrossingsAndWindowReset(t *testing.T) {
	sink := &dppsEvtSink{}
	dppsInstallEvtSink(t, sink)
	ctx := context.Background()
	id := int64(41)
	upd := func(p5, p7 float64, reset5 string) map[string]any {
		return map[string]any{
			"codex_5h_used_percent": p5, "codex_5h_reset_at": reset5,
			"codex_7d_used_percent": p7, "codex_7d_reset_at": "2026-11-27T00:00:00Z",
		}
	}
	r1 := "2026-11-20T15:00:00Z"
	DppsEmitSeatUsageFromExtra(ctx, id, upd(10, 5, r1)) // first reading seeds only
	DppsEmitSeatUsageFromExtra(ctx, id, upd(30, 5, r1)) // no level crossed
	DppsEmitSeatUsageFromExtra(ctx, id, upd(49.9, 5, r1))
	require.Empty(t, sink.byType(DppsEventSeatUsage), "no crossings yet")

	DppsEmitSeatUsageFromExtra(ctx, id, upd(52, 5, r1)) // crosses 50
	require.Len(t, sink.byType(DppsEventSeatUsage), 1)
	DppsEmitSeatUsageFromExtra(ctx, id, upd(60, 5, r1)) // same level
	require.Len(t, sink.byType(DppsEventSeatUsage), 1)
	DppsEmitSeatUsageFromExtra(ctx, id, upd(71, 5, r1)) // 70
	DppsEmitSeatUsageFromExtra(ctx, id, upd(95, 5, r1)) // 90
	DppsEmitSeatUsageFromExtra(ctx, id, upd(100, 5, r1))
	require.Len(t, sink.byType(DppsEventSeatUsage), 4)

	last := sink.byType(DppsEventSeatUsage)[3].Data
	require.EqualValues(t, id, last["account_id"])
	require.EqualValues(t, 100, last["used_percent_5h"])
	crossed := last["crossed"].([]map[string]any)
	require.Equal(t, "5h", crossed[0]["window"])
	require.Equal(t, 100, crossed[0]["level"])
	require.Equal(t, "crossing", crossed[0]["reason"])

	DppsEmitSeatUsageFromExtra(ctx, id, upd(2, 5, "2026-11-20T20:00:00Z")) // window reset
	ev := sink.byType(DppsEventSeatUsage)
	require.Len(t, ev, 5)
	require.Equal(t, "reset", ev[4].Data["crossed"].([]map[string]any)[0]["reason"])
	DppsEmitSeatUsageFromExtra(ctx, id, upd(2.5, 5, "2026-11-20T20:00:03Z"))
	require.Len(t, sink.byType(DppsEventSeatUsage), 5, "a few seconds of reset_at jitter is not a reset")
}

func TestDppsEmitHelpers_FireTheRightEventOnce(t *testing.T) {
	sink := &dppsEvtSink{watched: map[int64]float64{7: 5}}
	dppsInstallEvtSink(t, sink)
	ctx := context.Background()

	DppsEmitSeatStatus(ctx, 1, StatusError, "auth")
	DppsEmitSeatSchedulable(ctx, 1, false, "admin")
	DppsEmitSeatSchedulable(ctx, 1, true, "expiry")
	DppsEmitSeatLimited(ctx, 1, "rate_limit", time.Date(2026, 11, 20, 13, 0, 0, 0, time.UTC), "5h")
	DppsEmitSeatCleared(ctx, 1, "rate_limit")
	prio := 3
	DppsEmitSeatLifecycle(ctx, DppsEventSeatCreated, 1, "seat-one", "openai", &prio, nil)
	DppsEmitChangedEntity(ctx, DppsEventGroupChanged, 5, "g", "updated", []string{"rate_multiplier"}, nil)
	DppsEmitChangedEntity(ctx, DppsEventChannelChanged, 6, "c", "deleted", nil, nil)
	DppsEmitKeyChanged(ctx, 7, 70, "dpps-key", StatusAPIKeyQuotaExhausted, nil)
	DppsEmitKeyChanged(ctx, 8, 80, "someone-else", StatusAPIKeyQuotaExhausted, nil) // not a watched user
	DppsEmitSettingsChanged(ctx, []string{"smtp_host", "site_name"})
	DppsEmitAlert(ctx, true, 3, "high error rate", "P1", "error_rate", dppsF64(12), dppsF64(5), map[string]any{"group_id": int64(2)})
	DppsEmitAlert(ctx, false, 3, "high error rate", "P1", "error_rate", dppsF64(1), dppsF64(5), nil)

	want := map[string]int{
		DppsEventSeatStatus: 1, DppsEventSeatPaused: 1, DppsEventSeatResumed: 1, DppsEventSeatLimited: 1, DppsEventSeatCleared: 1,
		DppsEventSeatCreated: 1, DppsEventGroupChanged: 1, DppsEventChannelChanged: 1, DppsEventKeyChanged: 1,
		DppsEventSettingsChanged: 1, DppsEventAlertFired: 1, DppsEventAlertResolved: 1,
	}
	for typ, n := range want {
		require.Len(t, sink.byType(typ), n, typ)
	}
	require.Equal(t, 3, sink.models, "seat, group and channel edits schedule a models check")
	require.Equal(t, "expiry", sink.byType(DppsEventSeatResumed)[0].Data["by"])
	require.Equal(t, "2026-11-20T13:00:00Z", sink.byType(DppsEventSeatLimited)[0].Data["until"])
	require.Equal(t, []string{"site_name", "smtp_host"}, sink.byType(DppsEventSettingsChanged)[0].Data["changed_keys"])
	require.EqualValues(t, 2, sink.byType(DppsEventAlertFired)[0].Data["group"])
}

func dppsF64(v float64) *float64 { return &v }

func TestDppsBalanceEvents_LowOnCrossingAndChangedForWatchedUsers(t *testing.T) {
	sink := &dppsEvtSink{watched: map[int64]float64{7: 5}}
	dppsInstallEvtSink(t, sink)
	ctx := context.Background()

	DppsEmitBalanceLowIfCrossed(ctx, 7, 9, 6) // still above
	DppsEmitBalanceLowIfCrossed(ctx, 7, 6, 4) // crosses
	DppsEmitBalanceLowIfCrossed(ctx, 7, 4, 3) // already below
	DppsEmitBalanceLowIfCrossed(ctx, 8, 9, 1) // not watched
	require.Len(t, sink.byType(DppsEventBalanceLow), 1)
	low := sink.byType(DppsEventBalanceLow)[0].Data
	require.EqualValues(t, 7, low["user_id"])
	require.EqualValues(t, 5, low["threshold"])

	DppsEmitBalanceChanged(ctx, 8, 1, 2, "add")
	require.Empty(t, sink.byType(DppsEventBalanceChanged), "only watched users")
	DppsEmitBalanceChanged(ctx, 7, 10, 20, "add")
	require.Len(t, sink.byType(DppsEventBalanceChanged), 1)
	require.Len(t, sink.byType(DppsEventBalanceLow), 1, "20 is above the level")
}

func TestDppsUpdateUserBalance_EmitsBalanceChangedAndLowOnce(t *testing.T) {
	sink := &dppsEvtSink{watched: map[int64]float64{7: 5}}
	dppsInstallEvtSink(t, sink)
	repo := &balanceUserRepoStub{userRepoStub: &userRepoStub{user: &User{ID: 7, Balance: 10}}}
	svc := &adminServiceImpl{userRepo: repo, redeemCodeRepo: &balanceRedeemRepoStub{redeemRepoStub: &redeemRepoStub{}}}

	_, err := svc.UpdateUserBalance(context.Background(), 7, 2, "set", "")
	require.NoError(t, err)
	require.Len(t, sink.byType(DppsEventBalanceChanged), 1)
	require.Equal(t, "set", sink.byType(DppsEventBalanceChanged)[0].Data["op"])
	require.Len(t, sink.byType(DppsEventBalanceLow), 1)

	_, err = svc.UpdateUserBalance(context.Background(), 7, 0, "add", "") // no change: nothing
	require.NoError(t, err)
	require.Len(t, sink.byType(DppsEventBalanceChanged), 1)
}

type dppsEvtAccountRepo struct{ *accountRepoStub }

func (dppsEvtAccountRepo) GetByID(_ context.Context, id int64) (*Account, error) {
	return &Account{ID: id, Name: "seat-twelve", Platform: PlatformOpenAI}, nil
}

type dppsEvtGroupRepo struct{ *groupRepoStub }

func (dppsEvtGroupRepo) GetByIDLite(context.Context, int64) (*Group, error) {
	return &Group{ID: 5, Name: "g5"}, nil
}

func TestDppsDeleteGroupAndAccount_EmitOnceAfterSuccess(t *testing.T) {
	sink := &dppsEvtSink{}
	dppsInstallEvtSink(t, sink)
	repo := &groupRepoStub{}
	svc := &adminServiceImpl{groupRepo: dppsEvtGroupRepo{repo}}
	require.NoError(t, svc.DeleteGroup(context.Background(), 5))
	ev := sink.byType(DppsEventGroupChanged)
	require.Len(t, ev, 1)
	require.Equal(t, "deleted", ev[0].Data["change"])
	require.Equal(t, "g5", ev[0].Data["name"])

	failing := &adminServiceImpl{groupRepo: dppsEvtGroupRepo{&groupRepoStub{deleteErr: ErrGroupNotFound}}}
	require.Error(t, failing.DeleteGroup(context.Background(), 5))
	require.Len(t, sink.byType(DppsEventGroupChanged), 1, "a failed delete emits nothing")

	acc := dppsEvtAccountRepo{&accountRepoStub{}}
	asvc := &adminServiceImpl{accountRepo: acc}
	require.NoError(t, asvc.DeleteAccount(context.Background(), 12))
	del := sink.byType(DppsEventSeatDeleted)
	require.Len(t, del, 1)
	require.EqualValues(t, 12, del[0].Data["account_id"])
	require.Equal(t, "seat-twelve", del[0].Data["account_name"], "the name is read before the row is gone")
}

func TestDppsEventChangedFields_NamesOnly(t *testing.T) {
	prio := 2
	got := dppsEventChangedFields(&UpdateAccountInput{Name: "x", Credentials: map[string]any{"api_key": "sk-secret"}, Priority: &prio})
	require.Equal(t, []string{"credentials", "name", "priority"}, got)
	raw, _ := json.Marshal(got)
	require.NotContains(t, string(raw), "sk-secret")
	require.Empty(t, dppsEventChangedFields(&UpdateAccountInput{}))
}

func TestDppsSettingsSave_EmitsChangedKeyNamesOnly(t *testing.T) {
	sink := &dppsEvtSink{}
	dppsInstallEvtSink(t, sink)
	repo := newMockSettingRepo()
	repo.data["site_name"] = "old"
	repo.data["smtp_password"] = "hunter2"
	svc := &SettingService{settingRepo: repo}

	require.NoError(t, svc.dppsSetMultiple(context.Background(), map[string]string{
		"site_name": "new", "smtp_password": "hunter2", "brand_new": "v", "dpps_events_webhook_config": "{}",
	}))
	ev := sink.byType(DppsEventSettingsChanged)
	require.Len(t, ev, 1)
	require.Equal(t, []string{"brand_new", "site_name"}, ev[0].Data["changed_keys"])
	raw, _ := json.Marshal(ev[0].Data)
	require.NotContains(t, string(raw), "hunter2")

	require.NoError(t, svc.dppsSetMultiple(context.Background(), map[string]string{"site_name": "new"}))
	require.Len(t, sink.byType(DppsEventSettingsChanged), 1, "nothing changed: no event")
}

func TestDppsPricesChanged_OnlyWhenAPriceDiffers(t *testing.T) {
	sink := &dppsEvtSink{}
	dppsInstallEvtSink(t, sink)
	oldT := map[string]*LiteLLMModelPricing{"a": {InputCostPerToken: 1, OutputCostPerToken: 2}, "b": {InputCostPerToken: 3}}
	same := map[string]*LiteLLMModelPricing{"a": {InputCostPerToken: 1, OutputCostPerToken: 2}, "b": {InputCostPerToken: 3}}
	dppsEmitPricesChanged("remote", oldT, same, "h1")
	dppsEmitPricesChanged("remote", nil, same, "h1") // first load
	require.Empty(t, sink.byType(DppsEventPricesChanged))

	next := map[string]*LiteLLMModelPricing{"a": {InputCostPerToken: 1, OutputCostPerToken: 4}, "b": {InputCostPerToken: 3}, "c": {InputCostPerToken: 9}}
	dppsEmitPricesChanged("custom", oldT, next, "h2")
	ev := sink.byType(DppsEventPricesChanged)
	require.Len(t, ev, 1)
	require.Equal(t, "custom", ev[0].Data["source"])
	require.Equal(t, "h2", ev[0].Data["hash"])
	models := ev[0].Data["models"].([]map[string]any)
	names := []string{}
	for _, m := range models {
		names = append(names, m["model"].(string))
	}
	sort.Strings(names)
	require.Equal(t, []string{"a", "c"}, names)
	require.Equal(t, 4.0, models[0]["new_output"])
	require.Equal(t, 2.0, models[0]["old_output"])
}

func TestDppsNoopSinkByDefault(t *testing.T) {
	SetDppsEventSink(nil)
	require.False(t, DppsEventWanted(DppsEventSeatStatus))
	DppsEmitSeatStatus(context.Background(), 1, StatusError, "auth") // must not panic or block
}

func TestDppsEventsService_ModelsCheckWaitsOutTheListCacheAfterAnEdit(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, func(c *DppsEventsWebhookConfig) { c.EventTypes = []string{DppsEventModelsChanged} })
	ctx := context.Background()
	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g", Models: []string{"a"}})
	h.svc.RunOnce(ctx) // the check at start
	require.Len(t, h.outbox.bodies(DppsEventModelsChanged), 1)

	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g", Models: []string{"a", "b"}})
	h.svc.ScheduleModelsCheck() // an admin edit
	*h.clock = h.clock.Add(5 * time.Second)
	h.svc.RunOnce(ctx)
	require.Len(t, h.outbox.bodies(DppsEventModelsChanged), 1, "too soon: the gateway cache may still hold the old list")
	*h.clock = h.clock.Add(20 * time.Second)
	h.svc.RunOnce(ctx)
	require.Len(t, h.outbox.bodies(DppsEventModelsChanged), 2)
	h.svc.RunOnce(ctx)
	require.Len(t, h.outbox.bodies(DppsEventModelsChanged), 2, "one check per edit")
}

// The lock lives leaderTTL; a hung receiver must not keep a replica sending past
// half of it, or a peer could take the lock and send the same rows again.
func TestDppsEventsService_DeliveryStaysInsideHalfTheLockLifetime(t *testing.T) {
	h := dppsNewEvtHarness(t, &dppsEvtLockCache{}, nil, nil)
	h.srv.Close()
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		h.hits = append(h.hits, dppsEvtHit{ID: r.Header.Get(DppsEventIDHeader)})
		h.mu.Unlock()
		select {
		case <-time.After(3 * time.Second):
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(slow.Close)
	h.svc.httpClient = slow.Client()
	h.svc.leaderTTL = 400 * time.Millisecond
	h.configure(t, func(c *DppsEventsWebhookConfig) { c.URL = slow.URL; c.EventTypes = []string{DppsEventSeatStatus} })
	ctx := context.Background()
	for i := 0; i < 20; i++ {
		h.svc.Emit(ctx, DppsEventSeatStatus, map[string]any{"account_id": int64(i + 1), "status": "error"})
	}

	start := time.Now()
	h.svc.RunOnce(ctx)
	elapsed := time.Since(start)

	require.Less(t, elapsed, 400*time.Millisecond, "a cycle ends before its lock could expire")
	require.Equal(t, 1, h.hitCount(), "a dead receiver stops the batch at the first failure")
	pending := 0
	for _, id := range h.outbox.ord {
		if h.outbox.status(id) == "pending" {
			pending++
		}
	}
	require.Equal(t, 20, pending, "nothing is lost: all still pending")
	require.Equal(t, "timeout", h.outbox.recs[h.outbox.ord[0]].LastError)
}

func TestDppsEventsService_SameEventKeyWritesOneRow(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, nil)
	ctx := context.Background()
	d := func() map[string]any {
		return map[string]any{"account_id": int64(4), "kind": "rate_limit", "until": "2026-11-20T13:00:00Z", dppsEventKeyField: "4|rate_limit|2026-11-20T13:00:00Z"}
	}
	h.svc.Emit(ctx, DppsEventSeatUsage, d())
	h.svc.Emit(ctx, DppsEventSeatUsage, d()) // what a second replica would write
	require.Len(t, h.outbox.bodies(DppsEventSeatUsage), 1)
	body := h.outbox.bodies(DppsEventSeatUsage)[0]
	require.NotContains(t, body["data"], dppsEventKeyField, "the key is internal")
	other := d()
	other[dppsEventKeyField] = "4|rate_limit|2026-11-20T14:00:00Z"
	h.svc.Emit(ctx, DppsEventSeatUsage, other)
	require.Len(t, h.outbox.bodies(DppsEventSeatUsage), 2)
}

// Request paths call Wants/BalanceWatch constantly: after the first load they
// must never wait for the database.
func TestDppsEventsService_ConfigReadsNeverBlockOnTheDatabase(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, func(c *DppsEventsWebhookConfig) { c.BalanceUserIDs = []int64{7}; c.BalanceThreshold = 3 })
	require.True(t, h.svc.Wants(DppsEventSeatStatus)) // first load

	h.repo.mu.Lock() // a stuck database: the setting repository now blocks
	done := make(chan struct{})
	go func() {
		*h.clock = h.clock.Add(time.Hour) // the snapshot is stale: a refresh is due
		for i := 0; i < 100; i++ {
			h.svc.Wants(DppsEventSeatStatus)
			_, _ = h.svc.BalanceWatch(7)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("config reads waited for the database")
	}
	h.repo.mu.Unlock()
	th, ok := h.svc.BalanceWatch(7)
	require.True(t, ok)
	require.EqualValues(t, 3, th)
}

func TestDppsEventsService_UnavailableGroupPreservesModelHashAndSkipsSnapshot(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, func(c *DppsEventsWebhookConfig) {
		c.EventTypes = []string{DppsEventModelsChanged, DppsEventSnapshotDaily}
		c.SnapshotTimeUTC = "13:00"
	})
	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g", Models: []string{"m1", "gpt-6.3-astra"}})
	ctx := context.Background()

	h.svc.RunOnce(ctx)
	require.Len(t, h.outbox.bodies(DppsEventModelsChanged), 1)

	// Upstream failure marks the group Unavailable; prior model state must stay intact.
	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g", Unavailable: true})
	*h.clock = time.Date(2026, 11, 20, 13, 0, 5, 0, time.UTC)
	h.svc.RunOnce(ctx)
	require.Len(t, h.outbox.bodies(DppsEventModelsChanged), 1, "unavailable group must not emit model removals")
	snaps := h.outbox.bodies(DppsEventSnapshotDaily)
	require.Len(t, snaps, 1)
	snapData := snaps[0]["data"].(map[string]any)
	if groups, _ := snapData["groups"].([]any); len(groups) != 0 {
		t.Fatalf("expected unavailable group omitted from snapshot, got %v", groups)
	}

	// Recovery with the exact same models must not emit churn; a new model emits only the addition.
	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g", Models: []string{"m1", "gpt-6.3-astra"}})
	*h.clock = h.clock.Add(31 * time.Minute)
	h.svc.RunOnce(ctx)
	require.Len(t, h.outbox.bodies(DppsEventModelsChanged), 1)

	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g", Models: []string{"m1", "gpt-6.3-astra", "gpt-7-nova"}})
	*h.clock = h.clock.Add(31 * time.Minute)
	h.svc.RunOnce(ctx)
	changes := h.outbox.bodies(DppsEventModelsChanged)
	require.Len(t, changes, 2)
	diff := changes[1]["data"].(map[string]any)
	require.Equal(t, []any{"gpt-7-nova"}, diff["added"])
	require.Empty(t, diff["removed"])
	require.Equal(t, float64(2), diff["group_revision"])
}

func TestDppsEventsService_EmitSnapshotPersistsRevisionAndTransientAbsenceAdvances(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, func(c *DppsEventsWebhookConfig) {
		c.EventTypes = []string{DppsEventModelsChanged, DppsEventSnapshotDaily}
		c.SnapshotTimeUTC = "13:00"
	})
	cfg := &DppsEventsWebhookConfig{Enabled: true, EventTypes: []string{DppsEventModelsChanged, DppsEventSnapshotDaily}}
	ctx := context.Background()

	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g", Models: []string{"m1", "gpt-6.3-astra"}})
	h.svc.CheckModels(ctx)
	ch1 := h.outbox.bodies(DppsEventModelsChanged)
	require.Len(t, ch1, 1)
	require.Equal(t, float64(1), ch1[0]["data"].(map[string]any)["group_revision"])

	// Snapshot sees transient removal of gpt-6.3-astra: must emit AND persist rev=2.
	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g", Models: []string{"m1"}})
	h.svc.EmitSnapshot(ctx, cfg)
	snaps := h.outbox.bodies(DppsEventSnapshotDaily)
	require.Len(t, snaps, 1)
	g0 := snaps[0]["data"].(map[string]any)["groups"].([]any)[0].(map[string]any)
	require.Equal(t, float64(2), g0["group_revision"])
	require.Equal(t, []any{"m1"}, g0["models"])

	// When gpt-6.3-astra returns before the next CheckModels run, revision must advance to 3 (>2).
	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "g", Models: []string{"m1", "gpt-6.3-astra"}})
	h.svc.CheckModels(ctx)
	ch2 := h.outbox.bodies(DppsEventModelsChanged)
	require.Len(t, ch2, 2)
	d2 := ch2[1]["data"].(map[string]any)
	require.Equal(t, float64(3), d2["group_revision"])
	require.Equal(t, []any{"gpt-6.3-astra"}, d2["added"])
}

func TestDppsEventsService_RecreatedGroupIDSameNameContinuesRevision(t *testing.T) {
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, func(c *DppsEventsWebhookConfig) {
		c.EventTypes = []string{DppsEventModelsChanged, DppsEventSnapshotDaily}
		c.SnapshotTimeUTC = "13:00"
	})
	cfg := &DppsEventsWebhookConfig{Enabled: true, EventTypes: []string{DppsEventModelsChanged, DppsEventSnapshotDaily}}
	ctx := context.Background()

	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "openai-main", Models: []string{"m1"}})
	h.svc.CheckModels(ctx)
	ch := h.outbox.bodies(DppsEventModelsChanged)
	require.Len(t, ch, 1)
	rev1 := ch[0]["data"].(map[string]any)["group_revision"].(float64)
	require.Equal(t, float64(1), rev1)

	h.data.setGroups(DppsEventGroupModels{GroupID: 2, Name: "openai-main", Models: []string{"m1", "gpt-6.3-astra"}})
	h.svc.CheckModels(ctx)
	ch = h.outbox.bodies(DppsEventModelsChanged)
	var rev2 float64
	for _, body := range ch {
		d := body["data"].(map[string]any)
		if gid, _ := d["group_id"].(float64); gid == 2 {
			rev2 = d["group_revision"].(float64)
		}
	}
	require.Greater(t, rev2, rev1, "recreated GroupID with same Name must advance monotonically")

	h.data.setGroups(DppsEventGroupModels{GroupID: 3, Name: "openai-main", Models: []string{"m1", "gpt-6.3-astra", "gpt-7-nova"}})
	h.svc.EmitSnapshot(ctx, cfg)
	snaps := h.outbox.bodies(DppsEventSnapshotDaily)
	require.Len(t, snaps, 1)
	g0 := snaps[0]["data"].(map[string]any)["groups"].([]any)[0].(map[string]any)
	require.Equal(t, float64(3), g0["group_id"])
	require.Greater(t, g0["group_revision"].(float64), rev2)
	epoch3 := g0["group_epoch"].(float64)

	// Round-15 M1: lower numeric GroupID inheriting the name advances group_epoch monotonically in CheckModels and EmitSnapshot.
	h.data.setGroups(DppsEventGroupModels{GroupID: 1, Name: "openai-main", Models: []string{"m1", "gpt-6.3-astra", "gpt-7-nova"}})
	h.svc.CheckModels(ctx)
	ch = h.outbox.bodies(DppsEventModelsChanged)
	lastData := ch[len(ch)-1]["data"].(map[string]any)
	require.Equal(t, float64(1), lastData["group_id"])
	require.Greater(t, lastData["group_epoch"].(float64), epoch3)
	require.Greater(t, lastData["group_revision"].(float64), g0["group_revision"].(float64))
}

type dppsEvtGroupRepoStub struct {
	GroupRepository
	groups []Group
}

func (r *dppsEvtGroupRepoStub) ListActive(context.Context) ([]Group, error) {
	return append([]Group(nil), r.groups...), nil
}

type dppsEvtAcctRepoStub struct {
	AccountRepository
	accounts []Account
	byID     map[int64]Account
}

func (r *dppsEvtAcctRepoStub) ListByGroup(context.Context, int64) ([]Account, error) {
	return append([]Account(nil), r.accounts...), nil
}

func (r *dppsEvtAcctRepoStub) ListSchedulableByGroupID(context.Context, int64) ([]Account, error) {
	out := make([]Account, 0, len(r.accounts))
	for _, acc := range r.accounts {
		if acc.Status == StatusActive && acc.Schedulable {
			out = append(out, acc)
		}
	}
	return out, nil
}

func (r *dppsEvtAcctRepoStub) GetByID(_ context.Context, id int64) (*Account, error) {
	if acc, ok := r.byID[id]; ok {
		return &acc, nil
	}
	return nil, ErrNoAvailableAccounts
}

func TestDppsEventsService_UpgradeSanitizationAndDataSourceFailClosed(t *testing.T) {
	// 1. GroupModelLists fails closed (Unavailable: true, nil Models) when lister is nil or !secComplete.
	SetDppsEventsServedModelsLister(nil)
	t.Cleanup(func() { SetDppsEventsServedModelsLister(nil) })

	parentID := int64(990)
	shadowAcc := Account{
		ID:              991,
		Platform:        PlatformOpenAI,
		Type:            AccountTypeOAuth,
		Status:          StatusActive,
		Schedulable:     true,
		ParentAccountID: &parentID,
		Credentials: map[string]any{
			"model_mapping": map[string]any{
				"gpt-6.3-astra":     "gpt-6.3-astra",
				"gpt_liara_preview": "gpt-6.3-astra",
			},
		},
	}
	acctRepo := &dppsEvtAcctRepoStub{
		accounts: []Account{shadowAcc},
		byID: map[int64]Account{
			parentID: {
				ID:          parentID,
				Platform:    PlatformOpenAI,
				Type:        AccountTypeOAuth,
				Status:      StatusActive,
				Schedulable: false,
				Credentials: map[string]any{
					"access_token":       "tok-ds-secret",
					"chatgpt_account_id": "acct-ds-990",
				},
			},
		},
	}
	grpRepo := &dppsEvtGroupRepoStub{groups: []Group{{ID: 1, Name: "g-ds", Platform: PlatformOpenAI}}}
	gw := NewGatewayService(acctRepo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	ds := NewDppsEventsDataSource(acctRepo, grpRepo, gw, nil, nil)
	ctx := context.Background()

	listsNil, err := ds.GroupModelLists(ctx)
	require.NoError(t, err)
	require.Len(t, listsNil, 1)
	require.True(t, listsNil[0].Unavailable)
	require.Empty(t, listsNil[0].Models)
	require.Contains(t, listsNil[0].Secrets, "tok-ds-secret")
	require.Contains(t, listsNil[0].Secrets, "acct-ds-990")

	SetDppsEventsServedModelsLister(func(context.Context, *Group) ([]string, error) {
		return []string{"gpt-6.3-astra"}, nil
	})
	delete(acctRepo.byID, parentID)
	listsBadSec, err := ds.GroupModelLists(ctx)
	require.NoError(t, err)
	require.Len(t, listsBadSec, 1)
	require.True(t, listsBadSec[0].Unavailable)
	require.Empty(t, listsBadSec[0].Models)

	// 2. CheckModels + EmitSnapshot upgrade sanitization:
	//    - Dirty current g.Models -> treated as unavailable (no emit, prior state untouched).
	//    - Seeded dirty prev.Models ("gpt_liara_preview", "opaque-acct-secret-99") with unchanged clean list
	//      -> silently scrubs state while preserving Revision and emitting nothing.
	//    - Seeded dirty prev.Models when another clean model changes -> clean added/removed only, zero leaked IDs.
	h := dppsNewEvtHarness(t, nil, nil, nil)
	h.configure(t, func(c *DppsEventsWebhookConfig) {
		c.EventTypes = []string{DppsEventModelsChanged, DppsEventSnapshotDaily}
		c.SnapshotTimeUTC = "13:00"
	})
	g1DirtyModels := []string{"gpt-6.3-astra", "gpt_liara_preview", "opaque-acct-secret-99"}
	g2DirtyModels := []string{"gpt-6.3-astra", "gpt-6.4-old", "gpt_liara_preview", "opaque-acct-secret-99"}
	seedState := dppsStateForTest(map[string]dppsEventsGroupState{
		"1": {Hash: dppsHashModelList(g1DirtyModels), Models: g1DirtyModels, Revision: 5, Name: "g1"},
		"2": {Hash: dppsHashModelList(g2DirtyModels), Models: g2DirtyModels, Revision: 7, Name: "g2", SanitizedV1: true},
	})
	rawSeed, err := json.Marshal(seedState)
	require.NoError(t, err)
	h.repo.data[dppsSettingKeyEventsWebhookState] = string(rawSeed)

	// (a) Unavailable or dirty g.Models must be treated as unavailable in both CheckModels and EmitSnapshot.
	h.data.setGroups(
		DppsEventGroupModels{GroupID: 1, Name: "g1", Unavailable: true},
		DppsEventGroupModels{GroupID: 2, Name: "g2", Unavailable: true},
	)
	h.svc.CheckModels(ctx)
	require.Empty(t, h.outbox.bodies(DppsEventModelsChanged))
	stAfterUnavail := h.svc.loadState(ctx)
	require.Equal(t, int64(5), stAfterUnavail.Groups["1"].Revision)
	require.Equal(t, dppsHashModelList(g1DirtyModels), stAfterUnavail.Groups["1"].Hash)

	h.data.setGroups(
		DppsEventGroupModels{GroupID: 1, Name: "g1", Models: []string{"gpt-6.3-astra", "gpt_liara_preview"}, Secrets: []string{"opaque-acct-secret-99"}},
		DppsEventGroupModels{GroupID: 2, Name: "g2", Models: []string{"gpt-6.3-astra", "opaque-acct-secret-99"}, Secrets: []string{"opaque-acct-secret-99"}},
	)
	h.svc.CheckModels(ctx)
	require.Empty(t, h.outbox.bodies(DppsEventModelsChanged))
	stAfterDirty := h.svc.loadState(ctx)
	require.Equal(t, int64(5), stAfterDirty.Groups["1"].Revision)
	require.Equal(t, dppsHashModelList(g1DirtyModels), stAfterDirty.Groups["1"].Hash)

	h.svc.EmitSnapshot(ctx, &DppsEventsWebhookConfig{Enabled: true, EventTypes: []string{DppsEventSnapshotDaily}})
	snaps := h.outbox.bodies(DppsEventSnapshotDaily)
	require.Len(t, snaps, 1)
	snapGroups, _ := snaps[0]["data"].(map[string]any)["groups"].([]any)
	require.Empty(t, snapGroups)

	// (b) Clean g1 (same clean models) silently scrubs persisted state & preserves rev=5;
	//     clean g2 (gpt-6.4-old -> gpt-6.4-new) emits clean diff without leaking historical unsafe IDs.
	h.data.setGroups(
		DppsEventGroupModels{GroupID: 1, Name: "g1", Models: []string{"gpt-6.3-astra"}, Secrets: []string{"opaque-acct-secret-99"}},
		DppsEventGroupModels{GroupID: 2, Name: "g2", Models: []string{"gpt-6.3-astra", "gpt-6.4-new"}, Secrets: []string{"opaque-acct-secret-99"}},
	)
	h.svc.CheckModels(ctx)
	changes := h.outbox.bodies(DppsEventModelsChanged)
	require.Len(t, changes, 1)
	d2 := changes[0]["data"].(map[string]any)
	require.EqualValues(t, 2, d2["group_id"])
	require.Equal(t, []any{"gpt-6.4-new"}, d2["added"])
	require.Equal(t, []any{"gpt-6.4-old"}, d2["removed"])
	require.Equal(t, []any{"gpt-6.3-astra", "gpt-6.4-new"}, d2["models"])
	require.EqualValues(t, 8, d2["group_revision"])
	for _, ev := range changes {
		rawEv, _ := json.Marshal(ev)
		require.NotContains(t, string(rawEv), "gpt_liara_preview")
		require.NotContains(t, string(rawEv), "opaque-acct-secret-99")
	}

	stClean := h.svc.loadState(ctx)
	require.Equal(t, int64(5), stClean.Groups["1"].Revision)
	require.Equal(t, []string{"gpt-6.3-astra"}, stClean.Groups["1"].Models)
	require.Equal(t, dppsHashModelList([]string{"gpt-6.3-astra"}), stClean.Groups["1"].Hash)
	require.Equal(t, int64(8), stClean.Groups["2"].Revision)
	require.Equal(t, []string{"gpt-6.3-astra", "gpt-6.4-new"}, stClean.Groups["2"].Models)
}

func TestDppsEventsService_PausedMemberSecretsLegacyUnknownRemovedAndSnapshotFirstRevision(t *testing.T) {
	// Paused/unschedulable member credentials are collected by GroupModelLists.
	activeAcc := Account{
		ID:          1001,
		Platform:    PlatformOpenAI,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Credentials: map[string]any{"api_key": "active-member-secret-1001"},
	}
	pausedAcc := Account{
		ID:          1002,
		Platform:    PlatformOpenAI,
		Type:        AccountTypeAPIKey,
		Status:      StatusDisabled,
		Schedulable: false,
		Credentials: map[string]any{"api_key": "paused-member-opaque-secret-99"},
	}
	acctRepo := &dppsEvtAcctRepoStub{
		accounts: []Account{activeAcc, pausedAcc},
		byID:     map[int64]Account{activeAcc.ID: activeAcc, pausedAcc.ID: pausedAcc},
	}
	grpRepo := &dppsEvtGroupRepoStub{groups: []Group{{ID: 1, Name: "g-paused", Platform: PlatformOpenAI}}}
	gw := NewGatewayService(acctRepo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	ds := NewDppsEventsDataSource(acctRepo, grpRepo, gw, nil, nil)
	SetDppsEventsServedModelsLister(func(context.Context, *Group) ([]string, error) {
		return []string{"gpt-6.3-astra"}, nil
	})
	t.Cleanup(func() { SetDppsEventsServedModelsLister(nil) })

	ctx := context.Background()
	lists, err := ds.GroupModelLists(ctx)
	require.NoError(t, err)
	require.Len(t, lists, 1)
	require.False(t, lists[0].Unavailable)
	require.Equal(t, []string{"gpt-6.3-astra"}, lists[0].Models)
	require.Contains(t, lists[0].Secrets, "paused-member-opaque-secret-99")
	require.Contains(t, lists[0].Secrets, "active-member-secret-1001")

	seedGroup := func(t *testing.T, h *dppsEvtHarness, name string, st dppsEventsGroupState) {
		t.Helper()
		h.configure(t, func(c *DppsEventsWebhookConfig) {
			c.EventTypes = []string{DppsEventModelsChanged, DppsEventSnapshotDaily}
			c.SnapshotTimeUTC = "13:00"
		})
		seed := dppsStateForTest(map[string]dppsEventsGroupState{"1": st})
		seed.GroupNameOwners = map[string]int64{name: 1}
		raw, err := json.Marshal(seed)
		require.NoError(t, err)
		h.repo.data[dppsSettingKeyEventsWebhookState] = string(raw)
	}

	// 1. Provable legacy cleanup (SanitizedV1: false, only known-dirty/paused-secret IDs dropped):
	//    preserves Revision == 5, persists SanitizedV1: true, emits NO models.changed.
	t.Run("provable_legacy_cleanup_preserves_revision", func(t *testing.T) {
		h := dppsNewEvtHarness(t, nil, nil, nil)
		prevDirty := []string{"gpt-6.3-astra", "paused-member-opaque-secret-99", "gpt_liara_preview"}
		seedGroup(t, h, "g-paused", dppsEventsGroupState{
			Hash:        dppsHashModelList(prevDirty),
			Models:      prevDirty,
			Revision:    5,
			Name:        "g-paused",
			SanitizedV1: false,
		})
		h.data.setGroups(DppsEventGroupModels{
			GroupID: 1, Name: "g-paused", Models: lists[0].Models, Secrets: lists[0].Secrets,
		})
		h.svc.CheckModels(ctx)
		require.Empty(t, h.outbox.bodies(DppsEventModelsChanged))
		st := h.svc.loadState(ctx)
		require.Equal(t, int64(5), st.Groups["1"].Revision)
		require.True(t, st.Groups["1"].SanitizedV1)
		require.Equal(t, []string{"gpt-6.3-astra"}, st.Groups["1"].Models)
		require.Equal(t, dppsHashModelList([]string{"gpt-6.3-astra"}), st.Groups["1"].Hash)
	})

	// 2. Ambiguous legacy rotated-secret deletion (SanitizedV1: false, unknown ID dropped):
	//    advances Revision == 6, persists SanitizedV1: true, emits models.changed with removed:[] and zero leak.
	t.Run("ambiguous_legacy_rotated_secret_advances_revision_without_leak", func(t *testing.T) {
		h := dppsNewEvtHarness(t, nil, nil, nil)
		prevRot := []string{"gpt-6.3-astra", "rotated-unknown-tok-99"}
		seedGroup(t, h, "g-paused", dppsEventsGroupState{
			Hash:        dppsHashModelList(prevRot),
			Models:      prevRot,
			Revision:    5,
			Name:        "g-paused",
			SanitizedV1: false,
		})
		h.data.setGroups(DppsEventGroupModels{
			GroupID: 1, Name: "g-paused", Models: []string{"gpt-6.3-astra"}, Secrets: lists[0].Secrets,
		})
		h.svc.CheckModels(ctx)
		changes := h.outbox.bodies(DppsEventModelsChanged)
		require.Len(t, changes, 1)
		data := changes[0]["data"].(map[string]any)
		require.EqualValues(t, 6, data["group_revision"])
		require.Equal(t, []any{"gpt-6.3-astra"}, data["models"])
		require.Equal(t, []any{}, data["added"])
		require.Equal(t, []any{}, data["removed"])
		rawEv, err := json.Marshal(changes[0])
		require.NoError(t, err)
		require.NotContains(t, string(rawEv), "rotated-unknown-tok-99")
		st := h.svc.loadState(ctx)
		require.Equal(t, int64(6), st.Groups["1"].Revision)
		require.True(t, st.Groups["1"].SanitizedV1)
		require.Equal(t, []string{"gpt-6.3-astra"}, st.Groups["1"].Models)
	})

	// 3. Genuine legacy removal (SanitizedV1: false, clean model dropped):
	//    BOTH CheckModels and snapshot-first (EmitSnapshot before CheckModels) advance to Revision == 6.
	t.Run("genuine_legacy_removal_advances_revision_check_and_snapshot_first", func(t *testing.T) {
		prevClean := []string{"gpt-6.3-astra", "gpt-6.2-sol"}
		// 3a. CheckModels first.
		hChk := dppsNewEvtHarness(t, nil, nil, nil)
		seedGroup(t, hChk, "g-gen-chk", dppsEventsGroupState{
			Hash:        dppsHashModelList(prevClean),
			Models:      prevClean,
			Revision:    5,
			Name:        "g-gen-chk",
			SanitizedV1: false,
		})
		hChk.data.setGroups(DppsEventGroupModels{
			GroupID: 1, Name: "g-gen-chk", Models: []string{"gpt-6.3-astra"},
		})
		hChk.svc.CheckModels(ctx)
		changes := hChk.outbox.bodies(DppsEventModelsChanged)
		require.Len(t, changes, 1)
		chkData := changes[0]["data"].(map[string]any)
		require.EqualValues(t, 6, chkData["group_revision"])
		require.Equal(t, []any{"gpt-6.3-astra"}, chkData["models"])
		require.Equal(t, []any{}, chkData["added"])
		require.Equal(t, []any{}, chkData["removed"])
		stChk := hChk.svc.loadState(ctx)
		require.Equal(t, int64(6), stChk.Groups["1"].Revision)
		require.True(t, stChk.Groups["1"].SanitizedV1)
		require.Equal(t, []string{"gpt-6.3-astra"}, stChk.Groups["1"].Models)

		// 3b. Snapshot first (EmitSnapshot before CheckModels).
		hSnap := dppsNewEvtHarness(t, nil, nil, nil)
		seedGroup(t, hSnap, "g-gen-snap", dppsEventsGroupState{
			Hash:        dppsHashModelList(prevClean),
			Models:      prevClean,
			Revision:    5,
			Name:        "g-gen-snap",
			SanitizedV1: false,
		})
		hSnap.data.setGroups(DppsEventGroupModels{
			GroupID: 1, Name: "g-gen-snap", Models: []string{"gpt-6.3-astra"},
		})
		hSnap.svc.EmitSnapshot(ctx, &DppsEventsWebhookConfig{Enabled: true, EventTypes: []string{DppsEventSnapshotDaily}})
		snaps := hSnap.outbox.bodies(DppsEventSnapshotDaily)
		require.Len(t, snaps, 1)
		snapGroups := snaps[0]["data"].(map[string]any)["groups"].([]any)
		require.Len(t, snapGroups, 1)
		entry := snapGroups[0].(map[string]any)
		require.EqualValues(t, 6, entry["group_revision"])
		require.Equal(t, []any{"gpt-6.3-astra"}, entry["models"])
		stSnap := hSnap.svc.loadState(ctx)
		require.Equal(t, int64(6), stSnap.Groups["1"].Revision)
		require.True(t, stSnap.Groups["1"].SanitizedV1)
		require.Equal(t, []string{"gpt-6.3-astra"}, stSnap.Groups["1"].Models)
		require.Equal(t, int64(6), stSnap.GroupNameRevs["g-gen-snap"])

		hSnap.svc.CheckModels(ctx)
		require.Empty(t, hSnap.outbox.bodies(DppsEventModelsChanged))
	})

	// 4. Snapshot-first provable cleanup for BOTH SanitizedV1:false and SanitizedV1:true
	//    with known-dirty items preserves Revision == 5, persists SanitizedV1:true,
	//    leaks nothing, and subsequent CheckModels emits nothing.
	t.Run("snapshot_first_provable_cleanup_preserves_revision", func(t *testing.T) {
		hSnap := dppsNewEvtHarness(t, nil, nil, nil)
		hSnap.configure(t, func(c *DppsEventsWebhookConfig) {
			c.EventTypes = []string{DppsEventModelsChanged, DppsEventSnapshotDaily}
			c.SnapshotTimeUTC = "13:00"
		})
		dirty := []string{"gpt-6.3-astra", "gpt_liara_preview", "paused-member-secret-5"}
		snapSeed := dppsStateForTest(map[string]dppsEventsGroupState{
			"1": {Hash: dppsHashModelList(dirty), Models: dirty, Revision: 5, Name: "g-legacy-rev5", SanitizedV1: false},
			"2": {Hash: dppsHashModelList(dirty), Models: dirty, Revision: 5, Name: "g-v1-rev5", SanitizedV1: true},
		})
		snapSeed.GroupNameOwners = map[string]int64{"g-legacy-rev5": 1, "g-v1-rev5": 2}
		rawSnapSeed, err := json.Marshal(snapSeed)
		require.NoError(t, err)
		hSnap.repo.data[dppsSettingKeyEventsWebhookState] = string(rawSnapSeed)

		hSnap.data.setGroups(
			DppsEventGroupModels{GroupID: 1, Name: "g-legacy-rev5", Models: []string{"gpt-6.3-astra"}, Secrets: []string{"paused-member-secret-5"}},
			DppsEventGroupModels{GroupID: 2, Name: "g-v1-rev5", Models: []string{"gpt-6.3-astra"}, Secrets: []string{"paused-member-secret-5"}},
		)
		hSnap.svc.EmitSnapshot(ctx, &DppsEventsWebhookConfig{Enabled: true, EventTypes: []string{DppsEventSnapshotDaily}})
		snaps := hSnap.outbox.bodies(DppsEventSnapshotDaily)
		require.Len(t, snaps, 1)
		rawSnapJSON, err := json.Marshal(snaps[0])
		require.NoError(t, err)
		for _, secret := range []string{"gpt_liara_preview", "paused-member-secret-5"} {
			require.NotContains(t, string(rawSnapJSON), secret)
		}
		snapGroups := snaps[0]["data"].(map[string]any)["groups"].([]any)
		require.Len(t, snapGroups, 2)
		for _, rawEntry := range snapGroups {
			entry := rawEntry.(map[string]any)
			require.EqualValues(t, 5, entry["group_revision"])
			require.Equal(t, []any{"gpt-6.3-astra"}, entry["models"])
		}

		stAfterSnap := hSnap.svc.loadState(ctx)
		for _, k := range []string{"1", "2"} {
			require.Equal(t, int64(5), stAfterSnap.Groups[k].Revision)
			require.True(t, stAfterSnap.Groups[k].SanitizedV1)
			require.Equal(t, []string{"gpt-6.3-astra"}, stAfterSnap.Groups[k].Models)
			require.Equal(t, dppsHashModelList([]string{"gpt-6.3-astra"}), stAfterSnap.Groups[k].Hash)
		}
		require.Equal(t, int64(5), stAfterSnap.GroupNameRevs["g-legacy-rev5"])
		require.Equal(t, int64(5), stAfterSnap.GroupNameRevs["g-v1-rev5"])

		hSnap.svc.CheckModels(ctx)
		require.Empty(t, hSnap.outbox.bodies(DppsEventModelsChanged))
		stAfterCheck := hSnap.svc.loadState(ctx)
		require.Equal(t, int64(5), stAfterCheck.Groups["1"].Revision)
		require.Equal(t, int64(5), stAfterCheck.Groups["2"].Revision)
	})
}

func dppsStateForTest(groups map[string]dppsEventsGroupState) dppsEventsState {
	nameRevs := make(map[string]int64, len(groups))
	nameEpochs := make(map[string]int64, len(groups))
	nameOwners := make(map[string]int64, len(groups))
	for _, g := range groups {
		if g.Name != "" {
			nameRevs[g.Name] = g.Revision
			nameEpochs[g.Name] = 1
		}
	}
	nameOwners["g1"] = 1
	nameOwners["g2"] = 2
	return dppsEventsState{
		Groups:          groups,
		GroupNameRevs:   nameRevs,
		GroupNameEpochs: nameEpochs,
		GroupNameOwners: nameOwners,
	}
}
