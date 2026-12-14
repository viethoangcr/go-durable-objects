package editor

import (
	"context"
	"encoding/json/v2"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Half-open Unicode code point offsets in the document before one revision.
type span struct {
	Start, End, Added int
}

// shift carries an untouched range across one edit. Insertions at the same
// point are ambiguous; insertions at either edge of a passage stay outside.
func (s span) shift(start *int, size int) bool {
	switch {
	case size == 0 && *start == s.Start && s.Start == s.End:
		return false
	case s.End <= *start:
		*start += s.Added - (s.End - s.Start)
	case s.Start < *start+size:
		return false
	}
	return true
}

func (p patch) rebase(ctx context.Context, tx actor.SQL, head int) (bool, error) {
	if *p.Base == head {
		return true, nil
	}
	if head-*p.Base > history {
		return false, nil
	}
	rows, err := tx.QueryContext(ctx, "SELECT spans FROM changes WHERE revision>? ORDER BY revision", *p.Base)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return false, err
		}
		var spans []span
		if err := json.Unmarshal(data, &spans); err != nil {
			return false, err
		}
		// Apply rightmost first so earlier coordinates are still valid.
		for _, s := range slices.Backward(spans) {
			for _, e := range p.Edits {
				if !s.shift(e.Start, utf8.RuneCountInString(*e.Before)) {
					return false, nil
				}
			}
			if c := p.Comment; c != nil && !s.shift(c.Start, utf8.RuneCountInString(c.Quote)) {
				return false, nil
			}
		}
		count++
	}
	return count == head-*p.Base && p.valid(), rows.Err()
}

func (d *document) merge(p patch) ([]span, bool) {
	text := []rune(d.Markdown)
	next := d.Revision + 1
	if c := p.Comment; c != nil {
		if *c.Start > len(text) || !strings.HasPrefix(string(text[*c.Start:]), c.Quote) {
			return nil, false
		}
		d.Threads = append(d.Threads, thread{ID: next, Updated: next, Start: *c.Start, Quote: c.Quote,
			Messages: []message{{Author: p.Author, Body: c.Body}}})
		return nil, true
	}
	for _, a := range p.Actions {
		var target *thread
		for i := range d.Threads {
			if d.Threads[i].ID == a.ID {
				target = &d.Threads[i]
				break
			}
		}
		if target == nil || target.Resolved || target.Updated > *p.Base {
			return nil, false
		}
		if a.Reply != "" {
			target.Messages = append(target.Messages, message{Author: p.Author, Body: a.Reply})
		}
		target.Resolved, target.Updated = a.Resolve, next
	}
	spans := make([]span, len(p.Edits))
	for i, e := range slices.Backward(p.Edits) {
		s := span{*e.Start, *e.Start + utf8.RuneCountInString(*e.Before), utf8.RuneCountInString(*e.Text)}
		if s.End > len(text) || string(text[s.Start:s.End]) != *e.Before {
			return nil, false
		}
		spans[i] = s
		text = slices.Replace(text, s.Start, s.End, []rune(*e.Text)...)
		for j := range d.Threads {
			d.Threads[j].move(s, text, next)
		}
	}
	d.Markdown = string(text)
	return spans, true
}

func (t *thread) move(s span, text []rune, revision int) {
	size := utf8.RuneCountInString(t.Quote)
	if t.Start < 0 || s.shift(&t.Start, size) {
		return
	}
	t.Updated = revision
	end := t.Start + size
	if s.Start < t.Start || s.End > end || s.End-s.Start == size && s.Added == 0 {
		// Keep the old quote as context; don't attach to a different occurrence.
		t.Start = -1
		return
	}
	t.Quote = string(text[t.Start : end+s.Added-(s.End-s.Start)])
}
