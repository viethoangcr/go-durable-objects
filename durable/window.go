package durable

import (
	"strconv"
	"time"
)

// historyRule is what one actor promises, in its leader.json: a save stays restorable
// as long as any setting promised that covered it. Times are in Unix seconds. The zero
// value keeps only the newest version.
type historyRule struct {
	Keep  int64 `json:"keep_s"`               // the setting of the last owner
	From  int64 `json:"from_s,omitzero"`      // what is older may already be deleted
	Old   int64 `json:"old_keep_s,omitzero"`  // a longer setting that was replaced...
	Until int64 `json:"old_until_s,omitzero"` // ...and when its last promise ends
}

// window is how far back saves are promised at t.
func (h historyRule) window(t int64) int64 {
	if t <= h.Until {
		return max(h.Keep, h.Old)
	}
	return h.Keep
}

// apply changes the setting at now. Everything promised before stays promised.
func (h historyRule) apply(keep, now int64) historyRule {
	w := h.window(now)
	if now > h.Until {
		h.Old, h.Until = 0, 0
	}
	if keep > w { // what is older than w could have been deleted
		h.From = max(h.From, now-w)
	}
	if keep < h.Keep {
		h.Old, h.Until = max(h.Old, h.Keep), max(h.Until, now+h.Keep)
	}
	if h.Keep = keep; h.Old <= keep {
		h.Old, h.Until = 0, 0
	}
	return h
}

func (h historyRule) valid() bool {
	return h.Keep >= 0 && h.From >= 0 && (h.Old == 0 && h.Until == 0 || h.Old > h.Keep && h.Until > 0)
}

func appendJSONHistoryRule(out []byte, h historyRule) []byte {
	out = strconv.AppendInt(append(out, `{"keep_s":`...), h.Keep, 10)
	if h.From != 0 {
		out = strconv.AppendInt(append(out, `,"from_s":`...), h.From, 10)
	}
	if h.Old != 0 {
		out = strconv.AppendInt(append(out, `,"old_keep_s":`...), h.Old, 10)
	}
	if h.Until != 0 {
		out = strconv.AppendInt(append(out, `,"old_until_s":`...), h.Until, 10)
	}
	return append(out, '}')
}

// hasHistory reports whether any setting still on record kept history, even if its last
// promise has ended by now.
func (m manifest) hasHistory() bool { return m.History.Keep != 0 || m.History.Old != 0 }

// promise gives m the setting of this node. Only the claim calls it: every save of an
// earlier owner came before that CAS, and every save of this one comes after it. It must
// look at the clock after m was read: an earlier owner may have deleted until then.
func (p *Publisher) promise(m *manifest) {
	keep := int64(p.window / time.Second)
	if m.Latest.Batch == 0 {
		m.History = historyRule{Keep: keep}
		return
	}
	now := max(time.Now().UnixNano(), m.Latest.Started)
	m.History = m.History.apply(keep, (now+int64(time.Second)-1)/int64(time.Second))
}

// keeps is the window of this actor at now: the longest that leader.json or this
// node's own setting asks for. Zero keeps only the newest version.
func (p *Publisher) keeps(m manifest, now time.Time) time.Duration {
	promised := m.History.window(now.Add(-p.clockError).Unix())
	return max(p.window, time.Duration(promised)*time.Second)
}

// cutoff is the time before which the window of this actor needs nothing. Neither a
// fast reader nor a fast collector may shorten the window.
func (p *Publisher) cutoff(m manifest, now time.Time) time.Time {
	return now.Add(-p.keeps(m, now) - p.clockError)
}

// starts is the time from which the history of this actor is promised.
func (p *Publisher) starts(m manifest, now time.Time) time.Time {
	starts, from := now.Add(-p.keeps(m, now)), time.Unix(m.History.From, 0)
	if from.After(starts) {
		return from
	}
	return starts
}
