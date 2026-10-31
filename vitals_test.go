package jack

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestVitalsExecuteHooks(t *testing.T) {
	var order []string

	v := NewVitals(
		VitalsWithStart(func(ctx context.Context, id string) error {
			order = append(order, "start:"+id)
			return nil
		}),
		VitalsWithEnd(func(ctx context.Context, id string) {
			order = append(order, "end:"+id)
		}),
	)

	err := v.Execute(context.Background(), "op-1", func() error {
		order = append(order, "run")
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"start:op-1", "run", "end:op-1"}
	if len(order) != len(want) {
		t.Fatalf("expected %v, got %v", want, order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("expected %v, got %v", want, order)
		}
	}
}

func TestVitalsStartErrorAborts(t *testing.T) {
	wantErr := errors.New("start failed")
	ran := false

	v := NewVitals(VitalsWithStart(func(context.Context, string) error { return wantErr }))
	if err := v.Execute(context.Background(), "id", func() error { ran = true; return nil }); !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}
	if ran {
		t.Fatal("operation must not run when Start fails")
	}
}

func TestVitalsOperationErrorSkipsEnd(t *testing.T) {
	wantErr := errors.New("operation failed")
	endCalled := false

	v := NewVitals(VitalsWithEnd(func(context.Context, string) { endCalled = true }))
	if err := v.Execute(context.Background(), "id", func() error { return wantErr }); !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}
	if endCalled {
		t.Fatal("End must not run when the operation fails")
	}
}

func TestVitalsExecuteCtx(t *testing.T) {
	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "v")

	var gotCtxValue any
	v := NewVitals(VitalsWithEnd(func(c context.Context, id string) {
		gotCtxValue = c.Value(ctxKey{})
	}))

	err := v.ExecuteCtx(ctx, "ctx-op", func(c context.Context) error {
		if c.Value(ctxKey{}) != "v" {
			t.Error("operation did not receive the caller context")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotCtxValue != "v" {
		t.Fatalf("End hook did not receive the caller context, got %v", gotCtxValue)
	}

	wantErr := errors.New("nope")
	if err := v.ExecuteCtx(ctx, "ctx-op", func(context.Context) error { return wantErr }); !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}
}

func TestVitalsWithRunHelpers(t *testing.T) {
	var started, ended bool
	opts := []VitalsOption{
		VitalsWithStart(func(context.Context, string) error { started = true; return nil }),
		VitalsWithEnd(func(context.Context, string) { ended = true }),
	}

	if err := VitalsWithRun(context.Background(), "a", func() error { return nil }, opts...); err != nil {
		t.Fatalf("VitalsWithRun: %v", err)
	}
	if !started || !ended {
		t.Fatalf("expected hooks to run, started=%v ended=%v", started, ended)
	}

	started, ended = false, false
	if err := VitalsWithRunCtx(context.Background(), "b", func(context.Context) error { return nil }, opts...); err != nil {
		t.Fatalf("VitalsWithRunCtx: %v", err)
	}
	if !started || !ended {
		t.Fatalf("expected hooks to run, started=%v ended=%v", started, ended)
	}
}

func TestVitalsWithTimed(t *testing.T) {
	var timedID string
	v := NewVitals(VitalsWithTimed(func(_ context.Context, id string) { timedID = id }, 25*time.Millisecond))

	if v.Timed == nil {
		t.Fatal("expected Timed callback to be stored")
	}
	if v.TimedWait != 25*time.Millisecond {
		t.Fatalf("expected 25ms wait, got %v", v.TimedWait)
	}
	v.Timed(context.Background(), "timed")
	if timedID != "timed" {
		t.Fatalf("unexpected timed ID %q", timedID)
	}

	// Execute must not invoke the timed callback itself; that is Lifetime's job.
	if err := v.Execute(context.Background(), "x", func() error { return nil }); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}
