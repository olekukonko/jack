package jack

import (
	"strings"
	"testing"
	"time"
)

type fnTestWidget struct{}

// fnTestIdentifiable implements Identifiable for defaultID tests.
type fnTestIdentifiable struct{}

func (fnTestIdentifiable) ID() string { return "stable-id" }

func TestTypeName(t *testing.T) {
	cases := []struct {
		name string
		in   any
		want string
	}{
		{"nil", nil, "nil"},
		{"value", fnTestWidget{}, "fnTestWidget"},
		{"pointer", &fnTestWidget{}, "fnTestWidget"},
		{"double pointer", func() any { w := &fnTestWidget{}; return &w }(), "fnTestWidget"},
		// Collections report their element/argument type.
		{"map", map[string]int{}, "string"},
		{"slice", []fnTestWidget{}, "fnTestWidget"},
		{"string", "hello", "string"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := typeName(tc.in); got != tc.want {
				t.Fatalf("typeName(%T) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestDefaultID(t *testing.T) {
	if got := defaultID("task", fnTestIdentifiable{}); got != "stable-id" {
		t.Fatalf("expected the Identifiable ID, got %q", got)
	}
	if got := defaultID("task", nil); got != "nil_task" {
		t.Fatalf("expected nil_task, got %q", got)
	}
	got := defaultID("runner", fnTestWidget{})
	if !strings.HasPrefix(got, "runner.") {
		t.Fatalf("expected a runner-prefixed ULID, got %q", got)
	}
	if again := defaultID("runner", fnTestWidget{}); again == got {
		t.Fatalf("expected unique IDs, got %q twice", got)
	}

	for _, fn := range []func(interface{}) string{defaultIDRunner, defaultIDTask, defaultIDScheduler} {
		if id := fn(fnTestWidget{}); id == "" {
			t.Fatal("expected a non-empty generated ID")
		}
	}
}

func TestNewULIDIsUniqueAndSortable(t *testing.T) {
	first := newULID()
	second := newULID()
	if first == second {
		t.Fatalf("expected unique ULIDs, got %q twice", first)
	}
	if first > second {
		t.Fatalf("expected monotonic ULIDs within a millisecond, got %q then %q", first, second)
	}
}

func TestStopAndDrainTimer(t *testing.T) {
	// A timer that has not fired can be stopped.
	pending := time.NewTimer(time.Hour)
	stopAndDrainTimer(pending)
	select {
	case <-pending.C:
		t.Fatal("expected the stopped timer channel to be empty")
	default:
	}

	// An already-fired timer must be drained without blocking.
	fired := time.NewTimer(time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	stopAndDrainTimer(fired)
}
