package jack

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestCallerRunInOrder(t *testing.T) {
	var order []int
	c := NewCaller(
		func() error { order = append(order, 1); return nil },
		nil, // nil calls are skipped
		func() error { order = append(order, 2); return nil },
	)

	if err := c.Run(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(order) != 2 || order[0] != 1 || order[1] != 2 {
		t.Fatalf("expected calls in registration order, got %v", order)
	}
}

func TestCallerRunStopsOnFirstError(t *testing.T) {
	wantErr := errors.New("stop here")
	var ran []int

	c := NewCaller(
		func() error { ran = append(ran, 1); return wantErr },
		func() error { ran = append(ran, 2); return nil },
	)

	if err := c.Run(); !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}
	if len(ran) != 1 {
		t.Fatalf("expected execution to stop after the first error, ran=%v", ran)
	}
}

func TestCallerAppend(t *testing.T) {
	var ran int
	c := NewCaller()
	if got := c.Append(func() error { ran++; return nil }, nil); got != c {
		t.Fatal("Append must return the receiver for chaining")
	}
	if err := c.Run(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ran != 1 {
		t.Fatalf("expected 1 call, got %d", ran)
	}
}

func TestCallerExecuteIgnoresErrors(t *testing.T) {
	var ran int
	c := NewCaller(
		func() error { ran++; return errors.New("first") },
		func() error { ran++; return errors.New("second") },
	)

	if err := c.Execute()(); err != nil {
		t.Fatalf("Execute must swallow errors, got %v", err)
	}
	if ran != 2 {
		t.Fatalf("expected every call to run, got %d", ran)
	}
}

func TestCallerFunc(t *testing.T) {
	wantErr := errors.New("boom")
	c := NewCaller(func() error { return wantErr })

	if err := c.Func()(); !errors.Is(err, wantErr) {
		t.Fatalf("expected %v from Caller.Func, got %v", wantErr, err)
	}
}

func TestCaughtPanicMethods(t *testing.T) {
	inner := errors.New("inner cause")
	cp := &CaughtPanic{Value: inner}
	if !strings.Contains(cp.Error(), "panic:") {
		t.Fatalf("unexpected Error(): %q", cp.Error())
	}
	if cp.String() != cp.Error() {
		t.Fatal("String must match Error")
	}
	if !errors.Is(cp, inner) {
		t.Fatal("expected Unwrap to expose an error panic value")
	}

	withStack := &CaughtPanic{Value: "boom", Stack: []byte("goroutine 1")}
	if !strings.Contains(withStack.Error(), "stack:") {
		t.Fatalf("expected stack in message, got %q", withStack.Error())
	}
	if (&CaughtPanic{Value: 42}).Unwrap() != nil {
		t.Fatal("expected nil Unwrap for non-error panic values")
	}
}

func TestTaskAdaptersAndLogger(t *testing.T) {
	var ran int

	if err := Do(func() { ran++ }).Do(); err != nil {
		t.Fatalf("Do().Do(): %v", err)
	}
	if err := DoCtx(func(ctx context.Context) {
		if ctx == nil {
			t.Error("expected a non-nil context")
		}
		ran++
	}).Do(context.Background()); err != nil {
		t.Fatalf("DoCtx().Do(): %v", err)
	}
	if ran != 2 {
		t.Fatalf("expected 2 executions, got %d", ran)
	}
	if Logger() == nil {
		t.Fatal("Logger() must never return nil")
	}
}
