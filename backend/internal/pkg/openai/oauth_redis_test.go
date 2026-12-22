//go:build unit

package openai

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestRedisSessionStore_CrossReplicaAndFallback(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	replicaA := NewRedisSessionStore(rdb)
	replicaB := NewRedisSessionStore(rdb)
	t.Cleanup(replicaA.Stop)
	t.Cleanup(replicaB.Stop)

	now := time.Now().Truncate(time.Millisecond)
	want := &OAuthSession{
		State:        "state-1",
		CodeVerifier: "verifier-1",
		ClientID:     ClientID,
		ProxyURL:     "http://proxy.local:8080",
		RedirectURI:  DefaultRedirectURI,
		CreatedAt:    now,
	}
	replicaA.Set("sid-1", want)

	got, ok := replicaB.Get("sid-1")
	require.True(t, ok)
	require.Equal(t, want.State, got.State)
	require.Equal(t, want.CodeVerifier, got.CodeVerifier)
	require.Equal(t, want.ClientID, got.ClientID)
	require.Equal(t, want.ProxyURL, got.ProxyURL)
	require.Equal(t, want.RedirectURI, got.RedirectURI)

	// Replica B deletes; Replica A must NOT replay stale local memory.
	replicaB.Delete("sid-1")
	_, ok = replicaA.Get("sid-1")
	require.False(t, ok)

	// Expired CreatedAt must return false even if present in Redis.
	replicaA.Set("sid-exp", &OAuthSession{
		State:     "state-exp",
		CreatedAt: time.Now().Add(-SessionTTL - time.Minute),
	})
	_, ok = replicaB.Get("sid-exp")
	require.False(t, ok)

	// Redis down during Set falls back to process-local storage on Replica A only.
	mr.Close()
	replicaA.Set("sid-local", &OAuthSession{
		State:        "state-local",
		CodeVerifier: "verifier-local",
		CreatedAt:    time.Now(),
	})
	localGot, ok := replicaA.Get("sid-local")
	require.True(t, ok)
	require.Equal(t, "state-local", localGot.State)
	_, ok = replicaB.Get("sid-local")
	require.False(t, ok)
}
