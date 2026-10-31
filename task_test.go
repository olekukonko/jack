package jack

import (
	"context"
	"strings"
	"testing"
)

type taskTestIdentifiable struct{}

func (taskTestIdentifiable) ID() string { return "from-identifiable" }

func TestTaskerContextAndRun(t *testing.T) {
	// A nil stored context falls back to context.Background().
	plain := &tasker{task: Func(func() error { return nil })}
	if plain.Context() == nil {
		t.Fatal("expected a non-nil context")
	}

	// Run dispatches to Task.
	ran := false
	task := &tasker{task: Func(func() error { ran = true; return nil })}
	if err := task.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !ran {
		t.Fatal("expected the Task to run")
	}

	// Run dispatches to TaskCtx with the stored context.
	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "v")
	var got any
	taskCtx := &tasker{ctx: ctx, task: FuncCtx(func(c context.Context) error {
		got = c.Value(ctxKey{})
		return nil
	})}
	if err := taskCtx.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got != "v" {
		t.Fatalf("expected the stored context to be passed, got %v", got)
	}

	// Unsupported payloads report an error instead of panicking.
	bad := &tasker{task: 42}
	if err := bad.Run(context.Background()); err == nil {
		t.Fatal("expected an error for an invalid task type")
	} else if err.Error() != "invalid task type" {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestTaskerIDBehaviours(t *testing.T) {
	// noID short-circuits generation entirely.
	noID := &tasker{task: Func(func() error { return nil }), noID: true}
	if id := noID.ID(); id != "" {
		t.Fatalf("expected an empty ID with noID, got %q", id)
	}
	if id := noID.ID(); id != "" {
		t.Fatalf("expected a stable empty ID, got %q", id)
	}

	// Identifiable tasks supply their own ID and it is cached.
	ident := &tasker{task: taskTestIdentifiable{}}
	first := ident.ID()
	if first != "from-identifiable" {
		t.Fatalf("expected from-identifiable, got %q", first)
	}
	if again := ident.ID(); again != first {
		t.Fatalf("expected the cached ID %q, got %q", first, again)
	}
	if ident.generateID() != first {
		t.Fatal("expected generateID to be deterministic for Identifiable tasks")
	}

	// A custom generator wins over Identifiable.
	gen := &tasker{task: taskTestIdentifiable{}, taskIDGenerator: func(any) string { return "generated" }}
	if got := gen.ID(); got != "generated" {
		t.Fatalf("expected generated, got %q", got)
	}

	// A generator returning "" falls through to Identifiable.
	fallback := &tasker{task: taskTestIdentifiable{}, taskIDGenerator: func(any) string { return "" }}
	if got := fallback.ID(); got != "from-identifiable" {
		t.Fatalf("expected the Identifiable fallback, got %q", got)
	}

	// Generic tasks get a prefixed ULID, and a nil task is labelled.
	generic := &tasker{task: Func(func() error { return nil }), defaultIDPrefix: "task"}
	if got := generic.ID(); len(got) < 6 || got[:5] != "task." {
		t.Fatalf("expected a task-prefixed ULID, got %q", got)
	}
	nilTask := &tasker{defaultIDPrefix: "task"}
	if got := nilTask.ID(); !strings.HasPrefix(got, "task.nil_task.") {
		t.Fatalf("expected a nil_task ULID, got %q", got)
	}
}
