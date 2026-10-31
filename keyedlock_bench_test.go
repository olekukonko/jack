package jack

import (
	"strconv"
	"sync/atomic"
	"testing"
)

// Benchmarks for the per-key mutex. The lock stripes are independent by design,
// so these show how much the shared metric counters cost when many keys are
// locked in parallel.

func BenchmarkKeyedLockerDoSameKey(b *testing.B) {
	l := NewKeyedLocker()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.Do("account:42", func() {})
	}
}

func BenchmarkKeyedLockerDoParallel(b *testing.B) {
	l := NewKeyedLocker()
	var next atomic.Uint64

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		// Each goroutine works on its own key so the striped locks do not
		// serialise; only the shared metric counters are common.
		key := "account:" + strconv.FormatUint(next.Add(1), 10)
		for pb.Next() {
			l.Do(key, func() {})
		}
	})
}
