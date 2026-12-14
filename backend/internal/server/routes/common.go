package routes

import (
	"net/http"
	"sync/atomic"

	"github.com/gin-gonic/gin"
)

var serverDraining atomic.Bool

// SetDraining marks whether the server is draining for graceful shutdown.
// When draining is true, GET /health returns 503 {"status":"draining"} so
// ingress/load balancers stop routing new traffic before HTTP shutdown begins.
func SetDraining(draining bool) {
	serverDraining.Store(draining)
}

// IsDraining reports whether the server is currently draining.
func IsDraining() bool {
	return serverDraining.Load()
}

// RegisterCommonRoutes 注册通用路由（健康检查、状态等）
func RegisterCommonRoutes(r *gin.Engine) {
	// 健康检查
	r.GET("/health", func(c *gin.Context) {
		if IsDraining() {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "draining"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	// Claude Code 遥测日志（忽略，直接返回200）
	r.POST("/api/event_logging/batch", func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	// Setup status endpoint (always returns needs_setup: false in normal mode)
	// This is used by the frontend to detect when the service has restarted after setup
	r.GET("/setup/status", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"code": 0,
			"data": gin.H{
				"needs_setup": false,
				"step":        "completed",
			},
		})
	})
}
