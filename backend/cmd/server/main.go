package main

//go:generate go run github.com/google/wire/cmd/wire

import (
	"context"
	_ "embed"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	_ "github.com/Wei-Shaw/sub2api/ent/runtime"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/server/routes"
	"github.com/Wei-Shaw/sub2api/internal/setup"
	"github.com/Wei-Shaw/sub2api/internal/web"

	"github.com/gin-gonic/gin"
)

//go:embed VERSION
var embeddedVersion string

// Build-time variables (can be set by ldflags)
var (
	Version   = ""
	Commit    = "unknown"
	Date      = "unknown"
	BuildType = "source" // "source" for manual builds, "release" for CI builds (set by ldflags)
)

func init() {
	// 如果 Version 已通过 ldflags 注入（例如 -X main.Version=...），则不要覆盖。
	if strings.TrimSpace(Version) != "" {
		return
	}

	// 默认从 embedded VERSION 文件读取版本号（编译期打包进二进制）。
	Version = strings.TrimSpace(embeddedVersion)
	if Version == "" {
		Version = "0.0.0-dev"
	}
}

// initLogger configures the default slog handler based on gin.Mode().
// In non-release mode, Debug level logs are enabled.
func main() {
	logger.InitBootstrap()
	defer logger.Sync()

	// Parse command line flags
	setupMode := flag.Bool("setup", false, "Run setup wizard in CLI mode")
	showVersion := flag.Bool("version", false, "Show version information")
	flag.Parse()

	if *showVersion {
		log.Printf("Sub2API %s (commit: %s, built: %s)\n", Version, Commit, Date)
		return
	}

	// CLI setup mode
	if *setupMode {
		if err := setup.RunCLI(); err != nil {
			log.Fatalf("Setup failed: %v", err)
		}
		return
	}

	// Check if setup is needed
	if setup.NeedsSetup() {
		// Check if auto-setup is enabled (for Docker deployment)
		if setup.AutoSetupEnabled() {
			log.Println("Auto setup mode enabled...")
			if err := setup.AutoSetupFromEnv(); err != nil {
				log.Fatalf("Auto setup failed: %v", err)
			}
			// Continue to main server after auto-setup
		} else {
			log.Println("First run detected, starting setup wizard...")
			runSetupServer()
			return
		}
	}

	// Normal server mode
	runMainServer()
}

func runSetupServer() {
	r := gin.New()
	r.Use(middleware.Recovery())
	r.Use(middleware.CORS(config.CORSConfig{}))
	r.Use(middleware.SecurityHeaders(config.CSPConfig{Enabled: true, Policy: config.DefaultCSPPolicy}, nil))

	// Register setup routes
	setup.RegisterRoutes(r)

	// Serve embedded frontend if available
	if web.HasEmbeddedFrontend() {
		r.Use(web.ServeEmbeddedFrontend())
	}

	// Get server address from config.yaml or environment variables (SERVER_HOST, SERVER_PORT)
	// This allows users to run setup on a different address if needed
	addr := config.GetServerAddress()
	log.Printf("Setup wizard available at http://%s", addr)
	log.Println("Complete the setup wizard to configure Sub2API")

	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	server := &http.Server{
		Addr:              addr,
		Handler:           r,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       3600 * time.Second,
		Protocols:         protocols,
	}

	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("Failed to start setup server: %v", err)
	}
}

func runMainServer() {
	cfg, err := config.LoadForBootstrap()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}
	if err := logger.Init(logger.OptionsFromConfig(cfg.Log)); err != nil {
		log.Fatalf("Failed to initialize logger: %v", err)
	}
	if cfg.RunMode == config.RunModeSimple {
		log.Println("⚠️  WARNING: Running in SIMPLE mode - billing and quota checks are DISABLED")
	}

	buildInfo := handler.BuildInfo{
		Version:   Version,
		BuildType: BuildType,
	}

	app, err := initializeApplication(buildInfo)
	if err != nil {
		log.Fatalf("Failed to initialize application: %v", err)
	}
	defer app.Cleanup()
	if app.PluginManager != nil {
		if err := app.PluginManager.Start(context.Background()); err != nil {
			log.Printf("Plugin manager started in degraded state: %v", err)
		}
	}
	if app.PromptAudit != nil {
		if err := app.PromptAudit.Start(context.Background()); err != nil {
			// Startup continues so unrelated APIs stay up. Fail-closed (unavailable)
			// applies only when a persisted blocking policy was observed; without
			// blocking intent, Prompt Audit stays ModeOff so the gateway remains
			// usable and administrators can still disable the feature (#4560).
			log.Printf("Prompt Audit started in degraded state: %v", err)
		}
	}

	routes.SetDraining(false)

	// 启动服务器
	go func() {
		if err := app.Server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("Failed to start server: %v", err)
		}
	}()

	log.Printf("Server started on %s", app.Server.Addr)

	// 等待中断信号
	quit := make(chan os.Signal, 2)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(quit)
	sig := <-quit

	drainDelay := resolveServerShutdownDrainDelay()
	shutdownTimeout := resolveServerShutdownTimeout()
	log.Printf("Received signal %v; starting graceful shutdown (drain_delay=%s, shutdown_timeout=%s)", sig, drainDelay, shutdownTimeout)

	gracefulShutdownServer(app.Server, drainDelay, shutdownTimeout, quit)

	log.Println("Server exited")
}

const (
	serverShutdownTimeoutEnv     = "SERVER_SHUTDOWN_TIMEOUT"
	defaultServerShutdownTimeout = 90 * time.Second
	minServerShutdownTimeout     = 5 * time.Second
	maxServerShutdownTimeout     = 300 * time.Second

	serverShutdownDrainDelayEnv    = "SERVER_SHUTDOWN_DRAIN_DELAY"
	defaultServerShutdownDrainWait = 2 * time.Second
	minServerShutdownDrainWait     = 0 * time.Second
	maxServerShutdownDrainWait     = 30 * time.Second
)

func resolveServerShutdownTimeout() time.Duration {
	return parseClampedDurationEnv(
		serverShutdownTimeoutEnv,
		os.Getenv(serverShutdownTimeoutEnv),
		defaultServerShutdownTimeout,
		minServerShutdownTimeout,
		maxServerShutdownTimeout,
	)
}

func resolveServerShutdownDrainDelay() time.Duration {
	return parseClampedDurationEnv(
		serverShutdownDrainDelayEnv,
		os.Getenv(serverShutdownDrainDelayEnv),
		defaultServerShutdownDrainWait,
		minServerShutdownDrainWait,
		maxServerShutdownDrainWait,
	)
}

// parseClampedDurationEnv parses either an integer number of seconds (e.g. "90")
// or a Go duration string (e.g. "90s", "2m") and clamps it to [minVal, maxVal].
// Empty or unparseable values fall back to defaultVal.
func parseClampedDurationEnv(envName, raw string, defaultVal, minVal, maxVal time.Duration) time.Duration {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return defaultVal
	}

	var parsed time.Duration
	if secs, err := strconv.Atoi(trimmed); err == nil {
		parsed = time.Duration(secs) * time.Second
	} else if d, err := time.ParseDuration(trimmed); err == nil {
		parsed = d
	} else {
		log.Printf("Invalid %s=%q; falling back to default %s", envName, raw, defaultVal)
		return defaultVal
	}

	if parsed < minVal {
		return minVal
	}
	if parsed > maxVal {
		return maxVal
	}
	return parsed
}

type shutdownServer interface {
	Shutdown(ctx context.Context) error
}

func gracefulShutdownServer(srv shutdownServer, drainDelay, shutdownTimeout time.Duration, quit <-chan os.Signal) {
	routes.SetDraining(true)

	if drainDelay > 0 {
		timer := time.NewTimer(drainDelay)
		select {
		case <-timer.C:
		case sig := <-quit:
			timer.Stop()
			log.Printf("Received second signal %v during drain delay; shutting down immediately", sig)
		}
	}

	log.Println("Shutting down server...")

	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("Server forced to shutdown: %v", err)
	}
}
