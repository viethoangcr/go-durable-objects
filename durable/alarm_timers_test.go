package durable

import (
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func TestAlarmTimerLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k, err := store.NewActorKey("v1/", "test", "a")
		if err != nil {
			t.Fatal(err)
		}
		hint := func(wait time.Duration) string {
			return k.Hint(uint64(time.Now().Add(wait).UnixMilli()), store.NewID(), store.NewID())
		}
		var delivered, parallel, most atomic.Int64
		failing := hint(time.Minute)
		failures := 0
		var a alarmTimers
		a.start(map[string]string{k.NamespaceHash(): "test"}, func(h string) error {
			if h == failing && failures < 2 {
				failures++
				return errors.New("try again")
			}
			now := parallel.Add(1)
			defer parallel.Add(-1)
			for top := most.Load(); now > top && !most.CompareAndSwap(top, now); top = most.Load() {
			}
			time.Sleep(time.Millisecond)
			delivered.Add(1)
			return nil
		})
		replaced := hint(time.Minute)
		a.set(replaced)
		a.drop(replaced)
		a.set(failing)
		a.set(hint(alarmHorizon + time.Second)) // left to a later list read
		for range maxAlarmTimers - 1 {
			if !a.set(hint(time.Minute)) {
				t.Fatal("no room")
			}
		}
		extra := hint(time.Minute)
		if a.set(extra) {
			t.Fatal("exceeded the limit")
		}
		time.Sleep(time.Minute + 3*time.Second)
		if n := delivered.Load(); n != maxAlarmTimers-1 || most.Load() != maxAlarmDeliveries {
			t.Fatalf("%d deliveries, %d at a time", n, most.Load())
		}
		time.Sleep(2 * alarmRetryDelay)
		if delivered.Load() != maxAlarmTimers {
			t.Fatal("no retry")
		}
		if !a.set(extra) {
			t.Fatal("no room after the deliveries")
		}
		time.Sleep(time.Second)
		a.set(hint(time.Minute))
		a.stop()
		time.Sleep(time.Hour)
		if delivered.Load() != maxAlarmTimers+1 {
			t.Fatal("delivered after the stop")
		}
	})
}
