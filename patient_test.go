package jack

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewPatientDefaultsAndClamps(t *testing.T) {
	p := NewPatient(PatientConfig{ID: "p1"})
	if p.cfg.Interval != 10*time.Second {
		t.Fatalf("expected default interval 10s, got %v", p.cfg.Interval)
	}
	if p.cfg.Timeout != 30*time.Second {
		t.Fatalf("expected default timeout 30s, got %v", p.cfg.Timeout)
	}
	if !p.immediateStart {
		t.Fatal("expected immediateStart for a non-positive interval")
	}
	if p.Metrics() == nil {
		t.Fatal("expected metrics to be initialised")
	}

	p2 := NewPatient(PatientConfig{ID: "p2", Interval: time.Second, Timeout: time.Second, Jitter: 5})
	if p2.immediateStart {
		t.Fatal("expected immediateStart=false for a positive interval")
	}
	if p2.cfg.Jitter != 0 {
		t.Fatalf("expected out-of-range jitter to be clamped to 0, got %v", p2.cfg.Jitter)
	}

	p3 := NewPatient(PatientConfig{ID: "p3", Interval: time.Second, Jitter: 0.5})
	if p3.cfg.Jitter != 0.5 {
		t.Fatalf("expected jitter to be preserved, got %v", p3.cfg.Jitter)
	}
}

func TestPatientRemoveOnlyOnce(t *testing.T) {
	var calls atomic.Int32
	p := NewPatient(PatientConfig{ID: "once", OnRemove: func() { calls.Add(1) }})

	p.Remove()
	p.Remove()

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected OnRemove exactly once, got %d", got)
	}
}

func TestPatientManualDegradedViaDoctor(t *testing.T) {
	pool := NewPool(1)
	d := NewDoctor(DoctorWithPool(pool))
	defer d.StopAll(time.Second)

	var stateChanges atomic.Int32
	p := NewPatient(PatientConfig{
		ID:            "svc",
		Interval:      time.Hour,
		Check:         func(context.Context) error { return nil },
		OnStateChange: func(PatientEvent) { stateChanges.Add(1) },
	})

	if err := d.Add(p); err != nil {
		t.Fatalf("add patient: %v", err)
	}

	d.SetDegraded("svc", true)
	if state, ok := d.GetState("svc"); !ok || state != PatientDegraded {
		t.Fatalf("expected PatientDegraded, got %v (exists=%v)", state, ok)
	}

	d.SetDegraded("svc", false)
	if state, _ := d.GetState("svc"); state != PatientHealthy {
		t.Fatalf("expected PatientHealthy after clearing degradation, got %v", state)
	}

	if d.Metrics() == nil {
		t.Fatal("expected doctor metrics")
	}
	if stateChanges.Load() == 0 {
		t.Fatal("expected OnStateChange callbacks")
	}

	if !d.Stop("svc") {
		t.Fatal("expected Stop to report true for a known patient")
	}
	if d.Stop("svc") {
		t.Fatal("expected the second Stop to report false")
	}
	if state, ok := d.GetState("svc"); ok || state != PatientUnknown {
		t.Fatalf("expected the patient to be gone, got %v (exists=%v)", state, ok)
	}
}

func TestPatientEffectiveInterval(t *testing.T) {
	d := NewDoctor(DoctorWithPool(NewPool(1)))
	defer d.StopAll(time.Second)

	p := NewPatient(PatientConfig{ID: "iv", Interval: time.Second, Accelerated: 100 * time.Millisecond})
	p.doctor = d
	p.state.Store(PatientHealthy)

	if got := p.effectiveInterval(); got != time.Second {
		t.Fatalf("expected the normal interval while healthy, got %v", got)
	}

	p.state.Store(PatientDegraded)
	if got := p.effectiveInterval(); got != 100*time.Millisecond {
		t.Fatalf("expected the accelerated interval while degraded, got %v", got)
	}
	if got := d.Metrics().AcceleratedChecks.Load(); got != 1 {
		t.Fatalf("expected AcceleratedChecks=1, got %d", got)
	}

	// Jitter must stay within ±Jitter of the base interval.
	jp := NewPatient(PatientConfig{ID: "jitter", Interval: time.Second, Jitter: 0.5})
	jp.doctor = d
	jp.state.Store(PatientHealthy)
	for i := 0; i < 50; i++ {
		got := jp.effectiveInterval()
		if got < 500*time.Millisecond || got > 1500*time.Millisecond {
			t.Fatalf("jittered interval out of bounds: %v", got)
		}
	}
}
