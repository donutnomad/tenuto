package testwait

import (
	"context"
	"testing"
	"time"
)

func waitForDone(t *testing.T, timeout time.Duration) {}

type watch struct{}

func (watch) Wait(timeout time.Duration) {}

func lock(ctx context.Context) (int, error) { return 0, ctx.Err() }

func TestShortWaits(t *testing.T) {
	done := make(chan struct{})
	deadline := time.Now().Add(3 * time.Second) // want `只给 3s`
	for time.Now().Before(deadline) {
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second): // want `只给 5s`
		t.Fatal("not done")
	}
	expired := time.After(time.Second) // want `只给 1s`
	select {
	case <-done:
	case <-expired:
		t.Fatal("not done")
	}
	waitForDone(t, 10*time.Second)                                                // want `只给 10s`
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond) // want `只给 50ms`
	defer cancel()
	if _, err := lock(ctx); err != nil {
		t.Fatal(err)
	}
	second, cancelSecond := context.WithTimeout(context.Background(), time.Second) // want `只给 1s`
	defer cancelSecond()
	n, err := lock(second)
	if err != nil || n != 0 {
		t.Fatal(err)
	}
}

type env struct{ ctx context.Context }

func startEnv(t *testing.T) env {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second) // want `整个用例共用的期限只有 45s`
	t.Cleanup(cancel)
	return env{ctx: ctx}
}

func startSlowEnv(t *testing.T) env {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return env{ctx: ctx}
}

func TestAllowedWaits(t *testing.T) {
	done := make(chan struct{})
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
	}
	select {
	case <-done:
		t.Fatal("done too early")
	case <-time.After(20 * time.Millisecond):
	}
	waitForDone(t, time.Minute)
	watch{}.Wait(time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := lock(ctx); err == nil {
		t.Fatal("locked twice")
	}
	due := time.Now().Add(time.Second)
	_ = due
	load := time.Now().Add(time.Second) //lint:allow testwait 持续施压一秒
	for time.Now().Before(load) {
	}
}
