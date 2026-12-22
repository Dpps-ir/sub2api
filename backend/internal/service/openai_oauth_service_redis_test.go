//go:build unit

package service

import (
	"context"
	"net/url"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type stubOpenAIOAuthExchangeClient struct {
	gotCode     string
	gotVerifier string
}

func (c *stubOpenAIOAuthExchangeClient) ExchangeCode(_ context.Context, code, codeVerifier, _, _, _ string) (*openai.TokenResponse, error) {
	c.gotCode = code
	c.gotVerifier = codeVerifier
	return &openai.TokenResponse{
		AccessToken:  "access-token",
		RefreshToken: "refresh-token",
		ExpiresIn:    3600,
	}, nil
}

func (c *stubOpenAIOAuthExchangeClient) RefreshToken(context.Context, string, string) (*openai.TokenResponse, error) {
	return nil, nil
}

func (c *stubOpenAIOAuthExchangeClient) RefreshTokenWithClientID(context.Context, string, string, string) (*openai.TokenResponse, error) {
	return nil, nil
}

func TestOpenAIOAuthService_CrossReplicaGenerateAndExchange(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	clientA := &stubOpenAIOAuthExchangeClient{}
	clientB := &stubOpenAIOAuthExchangeClient{}
	svcA := NewOpenAIOAuthService(nil, clientA).WithSessionStore(openai.NewRedisSessionStore(rdb))
	svcB := NewOpenAIOAuthService(nil, clientB).WithSessionStore(openai.NewRedisSessionStore(rdb))
	t.Cleanup(svcA.Stop)
	t.Cleanup(svcB.Stop)

	gen, err := svcA.GenerateAuthURL(context.Background(), nil, "", openai.OAuthPlatformOpenAI)
	require.NoError(t, err)
	parsed, err := url.Parse(gen.AuthURL)
	require.NoError(t, err)
	state := parsed.Query().Get("state")
	require.NotEmpty(t, state)

	// Wrong state on Replica B must find the session and reject state (NOT session not found).
	_, err = svcB.ExchangeCode(context.Background(), &OpenAIExchangeCodeInput{
		SessionID: gen.SessionID,
		Code:      "auth-code",
		State:     "wrong-state",
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid oauth state")

	// Valid exchange on Replica B must succeed and delete session across replicas.
	tok, err := svcB.ExchangeCode(context.Background(), &OpenAIExchangeCodeInput{
		SessionID: gen.SessionID,
		Code:      "auth-code",
		State:     state,
	})
	require.NoError(t, err)
	require.Equal(t, "access-token", tok.AccessToken)
	require.Equal(t, "auth-code", clientB.gotCode)
	require.NotEmpty(t, clientB.gotVerifier)

	// Replay on Replica A must fail with session not found.
	_, err = svcA.ExchangeCode(context.Background(), &OpenAIExchangeCodeInput{
		SessionID: gen.SessionID,
		Code:      "auth-code",
		State:     state,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "session not found or expired")
}
