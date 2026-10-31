package jack

import (
	"testing"
	"time"
)

func BenchmarkBackoffDelay(b *testing.B) {
	bo := NewBackoff(
		BackoffWithBase(50*time.Millisecond),
		BackoffWithMax(2*time.Second),
	)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bo.Delay(i & 7)
	}
}

func BenchmarkBackoffDelayCapped(b *testing.B) {
	bo := NewBackoff(
		BackoffWithBase(50*time.Millisecond),
		BackoffWithMax(2*time.Second),
	)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bo.Delay(64)
	}
}

func BenchmarkBackoffDelayJitter(b *testing.B) {
	bo := NewBackoff(
		BackoffWithBase(50*time.Millisecond),
		BackoffWithMax(2*time.Second),
		BackoffWithJitter(0.2),
	)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bo.Delay(i & 7)
	}
}
