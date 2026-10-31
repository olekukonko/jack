package jack

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestRoutinesBackgroundRestarts verifies auto-restart up to maxRestarts.
func TestRoutinesBackgroundRestarts(t *testing.T) {
	var attempts atomic.Int32
	r := NewRoutines()

	id := r.Background("bg", 5, func(context.Context) error {
		if attempts.Add(1) < 3 {
			return errors.New("flaky dependency")
		}
		return nil
	})

	r.Wait()

	info, ok := r.Info(id)
	if !ok {
		t.Fatal("expected the background routine to be tracked")
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("expected 3 attempts, got %d", got)
	}
	if info.State != RoutineDone {
		t.Fatalf("expected RoutineDone after recovery, got %v", info.State)
	}
	if got := r.Metrics().Spawned.Load(); got < 3 {
		t.Fatalf("expected at least 3 spawned events, got %d", got)
	}
	r.Stop()
}

// TestRoutinesBackgroundStopsAtMaxRestarts checks the restart budget is honoured.
func TestRoutinesBackgroundStopsAtMaxRestarts(t *testing.T) {
	var attempts atomic.Int32
	r := NewRoutines()

	r.Background("always-fails", 2, func(context.Context) error {
		attempts.Add(1)
		return errors.New("permanent failure")
	})
	r.Wait()

	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected exactly 2 attempts with maxRestarts=2, got %d", got)
	}
	r.Stop()
}

func TestRoutinesCallbacksAndIDGenerator(t *testing.T) {
	var done, panicked atomic.Int32
	var panicState atomic.Value

	r := NewRoutines(
		RoutineWithIDGenerator(func(label string) string { return label + "-custom" }),
		RoutineWithOnDone(func(info RoutineInfo) { done.Add(1) }),
		RoutineWithOnPanic(func(info RoutineInfo) {
			panicked.Add(1)
			panicState.Store(info.State)
		}),
	)

	if id := r.Spawn("job", func(context.Context) error { return nil }); !strings.HasPrefix(id, "job-custom#") {
		t.Fatalf("expected an ID built from the custom generator, got %q", id)
	}
	r.Spawn("boom", func(context.Context) error { panic("kaboom") })
	r.Wait()

	if got := done.Load(); got != 2 {
		t.Fatalf("expected OnDone for both routines, got %d", got)
	}
	if got := panicked.Load(); got != 1 {
		t.Fatalf("expected exactly one OnPanic, got %d", got)
	}
	if state, _ := panicState.Load().(RoutineState); state != RoutinePanicked {
		t.Fatalf("expected RoutinePanicked state, got %v", state)
	}
	if got := r.Metrics().Panicked.Load(); got != 1 {
		t.Fatalf("expected Panicked=1, got %d", got)
	}
}

func TestRoutinesInfoListForget(t *testing.T) {
	r := NewRoutines()
	id := r.Spawn("job", func(context.Context) error { return nil })
	r.Wait()

	info, ok := r.Info(id)
	if !ok {
		t.Fatal("expected the routine to be tracked")
	}
	if info.State != RoutineDone || info.EndedAt.IsZero() || info.StartedAt.IsZero() {
		t.Fatalf("unexpected routine info: %+v", info)
	}
	if got := len(r.List()); got != 1 {
		t.Fatalf("expected 1 tracked routine, got %d", got)
	}
	if !r.Forget(id) {
		t.Fatal("expected Forget to remove a completed routine")
	}
	if r.Forget(id) {
		t.Fatal("expected the second Forget to report false")
	}
	if _, ok := r.Info(id); ok {
		t.Fatal("expected the routine to be gone after Forget")
	}
	if got := r.Active(); got != 0 {
		t.Fatalf("expected 0 active routines, got %d", got)
	}
	r.Stop()
}

func TestRoutinesCancelSingle(t *testing.T) {
	r := NewRoutines()
	id := r.Spawn("blocker", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	waitForCondition(t, time.Second, func() bool { return r.Active() == 1 }, "routine did not start")
	if !r.Cancel(id) {
		t.Fatal("expected Cancel to report true")
	}
	if r.Cancel("missing") {
		t.Fatal("expected Cancel to report false for an unknown id")
	}

	r.Wait()
	info, ok := r.Info(id)
	if !ok {
		t.Fatal("expected the routine to remain tracked")
	}
	if info.State != RoutineCancelled {
		t.Fatalf("expected RoutineCancelled, got %v", info.State)
	}
	r.Stop()
}

func TestRoutinesSpawnCtxCancellation(t *testing.T) {
	r := NewRoutines()
	ctx, cancel := context.WithCancel(context.Background())

	id := r.SpawnCtx(ctx, "external", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	waitForCondition(t, time.Second, func() bool { return r.Active() == 1 }, "routine did not start")
	cancel()
	r.Wait()

	info, ok := r.Info(id)
	if !ok || info.State != RoutineCancelled {
		t.Fatalf("expected RoutineCancelled, got %+v (exists=%v)", info, ok)
	}
	r.Stop()
}

func TestRoutinesStopTimeout(t *testing.T) {
	r := NewRoutines()
	release := make(chan struct{})

	r.Spawn("stuck", func(context.Context) error {
		<-release // deliberately ignores context cancellation
		return nil
	})
	waitForCondition(t, time.Second, func() bool { return r.Active() == 1 }, "routine did not start")

	if err := r.StopTimeout(20 * time.Millisecond); err == nil {
		t.Fatal("expected a timeout error from StopTimeout")
	}

	close(release)
	r.Stop()
}

func TestRoutinesMaxEntriesEviction(t *testing.T) {
	r := NewRoutines(RoutineWithMaxEntries(2))
	for i := 0; i < 6; i++ {
		r.Spawn("job", func(context.Context) error { return nil })
	}
	r.Wait()

	if got := len(r.List()); got > 2 {
		t.Fatalf("expected at most 2 retained entries, got %d", got)
	}
	r.Stop()
}

func TestRoutinesSpawnAfterStop(t *testing.T) {
	r := NewRoutines()
	r.Stop()

	if id := r.Spawn("late", func(context.Context) error { return nil }); id != "" {
		t.Fatalf("expected an empty ID when spawning after Stop, got %q", id)
	}
}
