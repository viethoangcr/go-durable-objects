package alarmspike

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"testing"
	"time"
)

// BenchmarkTimerStoreMemoryAndInsert compares Go's map[string]*time.Timer (baseline)
// against SingleTimerWheel (MinMaxHeap + 1 Go time.Timer) at 1k, 10k, and 100k timers.
func BenchmarkTimerStoreInsertDrop(b *testing.B) {
	for _, n := range []int{1_000, 10_000, 100_000} {
		hints := make([]string, n)
		dues := make([]int64, n)
		base := time.Now().Add(time.Hour).UnixMilli()
		rng := rand.New(rand.NewPCG(uint64(n), 7))
		for i := range n {
			dues[i] = base + rng.Int64N(300_000)
			hints[i] = FormatHint(i%AlarmShards, dues[i], "ns0123456789abcdef", fmt.Sprintf("actor-%06d", i), 1, int64(i))
		}

		b.Run(fmt.Sprintf("BaselineMapAfterFunc/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				m := make(map[string]*time.Timer, n)
				for i := range n {
					h := hints[i]
					m[h] = time.AfterFunc(time.Hour, func() { _ = h })
				}
				for _, t := range m {
					t.Stop()
				}
			}
		})

		b.Run(fmt.Sprintf("SingleTimerMinMaxHeap/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				w := NewSingleTimerWheel(n, 0, nil)
				for i := range n {
					w.Set(TimerEntry{Hint: hints[i], Namespace: "ns0123456789abcdef", Shard: i % AlarmShards, DueMs: dues[i]})
				}
				w.Stop()
			}
		})
	}
}

// BenchmarkSaturatedInsert compares baseline reject-on-full vs MinMaxHeap EDF max-eviction
// when capacity is 100k and urgent alarms continuously arrive.
func BenchmarkSaturatedEDFInsert(b *testing.B) {
	const capN = 100_000
	base := time.Now().Add(5 * time.Minute).UnixMilli()
	h := NewMinMaxHeap(capN)
	for i := range capN {
		due := base + int64(i)
		h.Push(TimerEntry{
			Hint:  FormatHint(i%AlarmShards, due, "ns", fmt.Sprintf("a-%d", i), 1, int64(i)),
			DueMs: due,
			Shard: i % AlarmShards,
		})
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		urgentDue := base - int64(i+1)
		h.PushBounded(TimerEntry{
			Hint:  FormatHint(i%AlarmShards, urgentDue, "ns", fmt.Sprintf("u-%d", i), 1, int64(capN+i)),
			DueMs: urgentDue,
			Shard: i % AlarmShards,
		}, capN, 0)
	}
}

// BenchmarkDeliveryQueue compares baseline slice reslicing (`due = due[1:]`) vs
// RingQueue vs FairEDFQueue under sustained backlog (10k steady depth).
func BenchmarkDeliveryQueue(b *testing.B) {
	const backlog = 4096
	hints := make([]TimerEntry, 65536)
	for i := range hints {
		hints[i] = TimerEntry{
			Hint:      fmt.Sprintf("meta/alarms/00/0b1a/%d", i),
			Namespace: fmt.Sprintf("ns-%d", i%8),
			DueMs:     BaseTimeMs + int64(i),
		}
	}

	b.Run("BaselineSlicePop_LeaksBacking", func(b *testing.B) {
		b.ReportAllocs()
		var q []string
		for i := range backlog {
			q = append(q, hints[i].Hint)
		}
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			q = append(q, hints[i&65535].Hint)
			_ = q[0]
			q = q[1:]
		}
		b.ReportMetric(float64(cap(q)), "final_cap")
	})

	b.Run("RingQueue_ZeroLeak", func(b *testing.B) {
		b.ReportAllocs()
		var q RingQueue[TimerEntry]
		for i := range backlog {
			q.Push(hints[i])
		}
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			q.Push(hints[i&65535])
			_, _ = q.Pop()
		}
		b.ReportMetric(float64(q.Cap()), "final_cap")
	})

	b.Run("FairEDFQueue_8Namespaces", func(b *testing.B) {
		b.ReportAllocs()
		q := NewFairEDFQueue()
		for i := range backlog {
			q.Push(hints[i])
		}
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			q.Push(hints[i&65535])
			_, _ = q.Pop()
		}
	})
}

// TestLiveHeapFootprint100kTimers measures actual Go runtime HeapAlloc for 100,000 live timers:
// Baseline map[string]*time.Timer vs SingleTimerWheel (MinMaxHeap).
func TestLiveHeapFootprint100kTimers(t *testing.T) {
	const n = 100_000
	hints := make([]string, n)
	dues := make([]int64, n)
	base := time.Now().Add(time.Hour).UnixMilli()
	for i := range n {
		dues[i] = base + int64(i*3)
		hints[i] = FormatHint(i%AlarmShards, dues[i], "ns0123456789abcdef", fmt.Sprintf("actor-%06d", i), 1, int64(i))
	}

	measure := func(fn func() (any, func())) (allocBytes uint64, dur time.Duration) {
		runtime.GC()
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		start := time.Now()
		holder, cleanup := fn()
		dur = time.Since(start)
		runtime.GC()
		runtime.ReadMemStats(&after)
		runtime.KeepAlive(holder)
		cleanup()
		holder = nil
		runtime.GC()
		runtime.GC()
		if after.HeapAlloc > before.HeapAlloc {
			allocBytes = after.HeapAlloc - before.HeapAlloc
		}
		return allocBytes, dur
	}

	baseBytes, baseDur := measure(func() (any, func()) {
		m := make(map[string]*time.Timer, n)
		for i := range n {
			h := hints[i]
			m[h] = time.AfterFunc(time.Hour, func() { _ = h })
		}
		return m, func() {
			for _, tm := range m {
				tm.Stop()
			}
		}
	})

	heapBytes, heapDur := measure(func() (any, func()) {
		w := NewSingleTimerWheel(n, 0, nil)
		for i := range n {
			w.Set(TimerEntry{Hint: hints[i], Namespace: "ns0123456789abcdef", Shard: i % AlarmShards, DueMs: dues[i]})
		}
		return w, func() { w.Stop() }
	})

	t.Logf("100k live timers — Baseline map[*time.Timer]: %.2f MiB (%.0f B/timer) in %v | SingleTimerMinMaxHeap: %.2f MiB (%.0f B/timer) in %v (%.2fx smaller, %.2fx faster)",
		float64(baseBytes)/(1<<20), float64(baseBytes)/n, baseDur,
		float64(heapBytes)/(1<<20), float64(heapBytes)/n, heapDur,
		float64(baseBytes)/float64(max(heapBytes, 1)),
		float64(baseDur)/float64(max(heapDur, 1)))
}
