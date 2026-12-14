package routes

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestHealthEndpoint_NormalAndDraining(t *testing.T) {
	gin.SetMode(gin.TestMode)
	SetDraining(false)
	t.Cleanup(func() { SetDraining(false) })

	r := gin.New()
	RegisterCommonRoutes(r)

	t.Run("normal returns 200 ok", func(t *testing.T) {
		SetDraining(false)
		require.False(t, IsDraining())

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/health", nil)
		r.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		require.JSONEq(t, `{"status":"ok"}`, rec.Body.String())
	})

	t.Run("draining returns 503 draining", func(t *testing.T) {
		SetDraining(true)
		require.True(t, IsDraining())

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/health", nil)
		r.ServeHTTP(rec, req)

		require.Equal(t, http.StatusServiceUnavailable, rec.Code)
		require.JSONEq(t, `{"status":"draining"}`, rec.Body.String())
	})

	t.Run("cleared draining returns 200 ok again", func(t *testing.T) {
		SetDraining(false)
		require.False(t, IsDraining())

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/health", nil)
		r.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		require.JSONEq(t, `{"status":"ok"}`, rec.Body.String())
	})
}
