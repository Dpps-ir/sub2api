package main

import (
	"context"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/server/routes"
	"github.com/stretchr/testify/require"
)

func TestResolveServerShutdownTimeout(t *testing.T) {
	cases := []struct {
		name string
		val  string
		want time.Duration
	}{
		{name: "empty uses default 90s", val: "", want: 90 * time.Second},
		{name: "whitespace uses default 90s", val: "   ", want: 90 * time.Second},
		{name: "go duration 90s", val: "90s", want: 90 * time.Second},
		{name: "go duration 2m", val: "2m", want: 120 * time.Second},
		{name: "integer seconds", val: "45", want: 45 * time.Second},
		{name: "integer seconds with whitespace", val: " 120 ", want: 120 * time.Second},
		{name: "clamps below min duration", val: "1s", want: 5 * time.Second},
		{name: "clamps zero to min", val: "0", want: 5 * time.Second},
		{name: "clamps negative to min", val: "-10", want: 5 * time.Second},
		{name: "clamps above max duration", val: "10m", want: 300 * time.Second},
		{name: "clamps above max integer", val: "999", want: 300 * time.Second},
		{name: "exact min boundary", val: "5s", want: 5 * time.Second},
		{name: "exact max boundary", val: "300", want: 300 * time.Second},
		{name: "invalid string falls back to default", val: "not-a-duration", want: 90 * time.Second},
		{name: "invalid unit falls back to default", val: "90days", want: 90 * time.Second},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(serverShutdownTimeoutEnv, tc.val)
			require.Equal(t, tc.want, resolveServerShutdownTimeout())
		})
	}
}

func TestResolveServerShutdownDrainDelay(t *testing.T) {
	cases := []struct {
		name string
		val  string
		want time.Duration
	}{
		{name: "empty uses default 2s", val: "", want: 2 * time.Second},
		{name: "go duration 5s", val: "5s", want: 5 * time.Second},
		{name: "go duration 500ms", val: "500ms", want: 500 * time.Millisecond},
		{name: "integer seconds", val: "3", want: 3 * time.Second},
		{name: "zero integer disables delay", val: "0", want: 0},
		{name: "zero duration disables delay", val: "0s", want: 0},
		{name: "negative clamps to zero", val: "-5s", want: 0},
		{name: "clamps above max 30s", val: "60s", want: 30 * time.Second},
		{name: "clamps integer above max 30s", val: "45", want: 30 * time.Second},
		{name: "exact max boundary", val: "30s", want: 30 * time.Second},
		{name: "invalid falls back to default 2s", val: "bogus", want: 2 * time.Second},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(serverShutdownDrainDelayEnv, tc.val)
			require.Equal(t, tc.want, resolveServerShutdownDrainDelay())
		})
	}
}

type stubShutdownServer struct {
	calledAt         time.Time
	drainingAtCall   bool
	deadlineDuration time.Duration
	hasDeadline      bool
}

func (s *stubShutdownServer) Shutdown(ctx context.Context) error {
	s.calledAt = time.Now()
	s.drainingAtCall = routes.IsDraining()
	if dl, ok := ctx.Deadline(); ok {
		s.hasDeadline = true
		s.deadlineDuration = time.Until(dl)
	}
	return nil
}

func TestGracefulShutdownServer_DrainsBeforeShutdownWithDeadline(t *testing.T) {
	routes.SetDraining(false)
	t.Cleanup(func() { routes.SetDraining(false) })

	srv := &stubShutdownServer{}
	quit := make(chan os.Signal, 1)
	start := time.Now()

	gracefulShutdownServer(srv, 30*time.Millisecond, 90*time.Second, quit)

	require.True(t, routes.IsDraining())
	require.True(t, srv.drainingAtCall, "health draining must be enabled before Shutdown() runs")
	require.GreaterOrEqual(t, srv.calledAt.Sub(start), 25*time.Millisecond, "Shutdown() must wait for drain delay")
	require.True(t, srv.hasDeadline)
	require.InDelta(t, (90 * time.Second).Seconds(), srv.deadlineDuration.Seconds(), 2.0)
}

func TestGracefulShutdownServer_SecondSignalSkipsRemainingDrainDelay(t *testing.T) {
	routes.SetDraining(false)
	t.Cleanup(func() { routes.SetDraining(false) })

	srv := &stubShutdownServer{}
	quit := make(chan os.Signal, 1)
	quit <- syscall.SIGTERM

	start := time.Now()
	gracefulShutdownServer(srv, 5*time.Second, 90*time.Second, quit)

	require.True(t, routes.IsDraining())
	require.True(t, srv.drainingAtCall)
	require.Less(t, time.Since(start), 500*time.Millisecond)
}
