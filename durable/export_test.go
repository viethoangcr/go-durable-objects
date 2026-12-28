package durable

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

func journalNode(t *testing.T, st store.Store, clockError time.Duration) *Publisher {
	t.Helper()
	p := node(t, st, 20*time.Second)
	p.enableJournal, p.enableInline, p.shareCompactionCAS = true, true, true
	p.minCompactBytes, p.minCompactObjects = 1<<20, 32
	p.ratio, p.clockError = 1, clockError
	return p
}

// A value written before the window is still current at the window start.
// A TXID names one batch, so the window applies to the batch itself.
func TestExportTimeBeforeWindow(t *testing.T) {
	for name, inline := range map[string]bool{"inline": true, "external": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := journalNode(t, storetest.New(time.Now), r2ClockError)
				p.enableInline = inline
				m := manager(t, p, 1)
				expect(t, m, "one", "1")
				time.Sleep(3 * time.Second)
				expect(t, m, "two", "2")
				two, _ := current(t, p)
				if err := compact(t.Context(), resident(t, p)); err != nil {
					t.Fatal(err)
				}
				time.Sleep(3 * time.Second)
				expect(t, m, "three", "3") // installs the snapshot of "two"
				three, _ := current(t, p)
				m.Close()

				at := Point{Time: time.Unix(0, three.Latest.Started-1)}
				now := at.Time.Add(retention + r2ClockError) // the window starts exactly at "at"
				check := func() {
					t.Helper()
					checkExport(t, p, at, now, 2)
					checkExport(t, p, Point{Time: now}, now, 3)
					rejectExport(t, p, at, now.Add(1))
					rejectExport(t, p, Point{TXID: two.Latest.Head.Pos.TXID}, now)
				}
				check()
				if err := p.collect(t.Context(), now); err != nil {
					t.Fatal(err)
				}
				check()
			})
		})
	}
}

type timedWrite struct {
	ref      reference
	observed int64
}

// Until the newest batch has a stored time, a time before it started must give
// the answer it gives afterwards, and any later time must fail.
func TestExportTimeBeforeUnprovenHead(t *testing.T) {
	type history struct {
		*testing.T
		p      *Publisher
		m      *actor.Manager
		writes []timedWrite
	}
	write := func(h *history, n int, gap time.Duration) {
		h.Helper()
		for range n {
			time.Sleep(gap)
			v := strconv.Itoa(len(h.writes) + 1)
			expect(h.T, h.m, v, v)
			s := resident(h.T, h.p)
			s.mu.Lock()
			h.writes = append(h.writes, timedWrite{s.m.Latest, s.confirmed})
			s.mu.Unlock()
		}
	}
	snapshot := func(h *history) {
		h.Helper()
		if err := compact(h.Context(), resident(h.T, h.p)); err != nil {
			h.Fatal(err)
		}
	}
	for name, build := range map[string]func(*history){
		"journal": func(h *history) { write(h, 4, 3*time.Second) },
		// Every batch starts 1 ns after the one before it was observed.
		"same instant": func(h *history) { write(h, 4, 0) },
		"external": func(h *history) {
			h.p.enableInline = false
			write(h, 4, 3*time.Second)
		},
		"segment": func(h *history) {
			write(h, 34, 400*time.Millisecond)
			if m, _ := current(h.T, h.p); m.PrevSeg == nil {
				h.Fatal("journal was not sealed")
			}
		},
		"snapshot": func(h *history) {
			write(h, 2, 3*time.Second)
			snapshot(h)
			write(h, 2, 3*time.Second)
			if m, _ := current(h.T, h.p); m.Snapshot.Batch != 3 {
				h.Fatal("snapshot was not installed")
			}
		},
		"snapshot of the head": func(h *history) {
			h.p.shareCompactionCAS = false
			write(h, 3, 3*time.Second)
			snapshot(h)
			m, k := current(h.T, h.p)
			if m.Snapshot.Batch != m.Latest.Batch {
				h.Fatal("snapshot was not installed")
			}
			// The link carries the time that the journal does not have yet.
			if link, err := h.p.previous(h.Context(), k, m.Generation, m.Snapshot); err != nil || link.Observed != h.writes[2].observed {
				h.Fatal(link, err)
			}
		},
		// The first host is 2 s ahead of the second, the most two hosts may differ.
		"takeover from a fast host": func(h *history) {
			write(h, 2, 3*time.Second)
			s := resident(h.T, h.p)
			s.mu.Lock()
			s.confirmed += int64(2 * r2ClockError)
			h.writes[1].observed = s.confirmed
			s.mu.Unlock()
			h.m.Close()
			h.m = manager(h.T, h.p, 1)
			write(h, 1, 0)
			if w := h.writes[2]; w.ref.Started != h.writes[1].observed+1 || w.observed != w.ref.Started {
				h.Fatal("successor went back in time", w)
			}
		},
	} {
		for _, clockError := range []time.Duration{0, r2ClockError} {
			t.Run(name+"/"+clockError.String(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					p := journalNode(t, storetest.New(time.Now), clockError)
					h := &history{T: t, p: p, m: manager(t, p, 1)}
					build(h)
					head := h.writes[len(h.writes)-1]
					if m, _ := current(t, p); m.Latest != head.ref || m.Journal[len(m.Journal)-1].Observed != 0 {
						t.Fatal("head already has a stored time")
					}
					now := time.Unix(0, head.observed).Add(time.Minute)
					check := func(proven bool) {
						t.Helper()
						for i, w := range h.writes {
							if i > 2 && i < len(h.writes)-4 {
								continue
							}
							confirmed := time.Unix(0, w.observed).Add(clockError)
							for _, at := range []time.Time{
								time.Unix(0, w.ref.Started-1), time.Unix(0, w.ref.Started), confirmed.Add(-1), confirmed,
							} {
								want := 0
								for j, w := range h.writes {
									if !at.Before(time.Unix(0, w.observed).Add(clockError)) {
										want = j + 1
									}
								}
								if !proven && at.UnixNano() >= head.ref.Started {
									rejectExport(t, p, Point{Time: at}, now)
								} else if want > 0 {
									checkExport(t, p, Point{Time: at}, now, want)
								}
							}
						}
					}
					check(false)
					h.m.Close() // stores the time of the head
					check(true)
				})
			})
		}
	}
}

// lostReply applies one slow manifest CAS and loses both its reply and the
// first readback, so the session cannot record when it was confirmed.
type lostReply struct {
	*storetest.Memory
	armed, unreadable bool
	applied, resume   chan struct{}
}

func (s *lostReply) Get(ctx context.Context, key string) ([]byte, string, error) {
	if s.unreadable && strings.HasSuffix(key, "/leader.json") {
		s.unreadable = false
		return nil, "", store.ErrThrottled
	}
	return s.Memory.Get(ctx, key)
}

func (s *lostReply) PutIfMatch(ctx context.Context, key string, body []byte, v string) (string, bool, error) {
	if !s.armed || !strings.HasSuffix(key, "/leader.json") {
		return s.Memory.PutIfMatch(ctx, key, body, v)
	}
	s.armed = false
	time.Sleep(time.Second)
	if _, ok, err := s.Memory.PutIfMatch(ctx, key, body, v); !ok || err != nil {
		return "", ok, err
	}
	close(s.applied)
	<-s.resume
	s.unreadable = true
	return "", false, store.ErrOutcomeUnknown
}

func TestExportTimeAcrossLostReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &lostReply{Memory: storetest.New(time.Now), applied: make(chan struct{}), resume: make(chan struct{})}
		p := journalNode(t, st, 0)
		m := manager(t, p, 1)
		expect(t, m, "one", "1")
		time.Sleep(time.Second)
		st.armed = true
		resume := sync.OnceFunc(func() { close(st.resume) })
		defer resume()
		done := make(chan error, 1)
		go func() { _, err := invoke(t, m, "two"); done <- err }()
		<-st.applied
		two, _ := current(t, p)
		started := time.Unix(0, two.Latest.Started)
		unproven := func() {
			t.Helper()
			checkExport(t, p, Point{Time: started.Add(-1)}, time.Now(), 1)
			rejectExport(t, p, Point{Time: started}, time.Now())
			rejectExport(t, p, Point{Time: time.Now()}, time.Now())
		}
		unproven()
		resume()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		m.Close()
		if after, _ := current(t, p); after.Owner != (store.ID{}) || after.Latest != two.Latest {
			t.Fatal("head was not released", after)
		}
		unproven()

		// The next owner proves the head as of now. It never backdates it.
		time.Sleep(time.Second)
		claimed := time.Now()
		expect(t, manager(t, p, 1), "", "2")
		checkExport(t, p, Point{Time: started}, time.Now(), 1)
		checkExport(t, p, Point{Time: claimed.Add(-1)}, time.Now(), 1)
		checkExport(t, p, Point{Time: claimed}, time.Now(), 2)
	})
}

// Skipping every batch of a new generation must not reach the old one.
func TestExportTimeBeforeGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := journalNode(t, storetest.New(time.Now), 0)
		m := manager(t, p, 1)
		expect(t, m, "old", "1")
		m.Close()
		time.Sleep(time.Second)
		at := Point{Time: time.Now()}
		checkExport(t, p, at, time.Now(), 1)
		time.Sleep(time.Second)
		old, _ := current(t, p)
		if err := p.DeleteAll(t.Context(), testKey, old.Generation.String()); err != nil {
			t.Fatal(err)
		}
		expect(t, manager(t, p, 1), "new", "1")
		if m, _ := current(t, p); m.Generation == old.Generation {
			t.Fatal("generation was not replaced")
		}
		rejectExport(t, p, at, time.Now())
	})
}
