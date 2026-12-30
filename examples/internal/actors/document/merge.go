package document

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
	// Count code points once per target, not once per intervening span.
	type target struct {
		start *int
		size  int
	}
	targets := make([]target, 0, len(p.Edits)+1)
	for _, e := range p.Edits {
		targets = append(targets, target{e.Start, utf8.RuneCountInString(*e.Before)})
	}
	if c := p.Comment; c != nil {
		targets = append(targets, target{c.Start, utf8.RuneCountInString(c.Quote)})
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
			for _, t := range targets {
				if !s.shift(t.start, t.size) {
					return false, nil
				}
			}
		}
		count++
	}
	return count == head-*p.Base && p.valid(), rows.Err()
}

func (d *document) merge(p patch) ([]span, string) {
	const changed = "The selected text or thread changed."
	text := []rune(d.Markdown)
	next := d.Revision + 1
	if c := p.Comment; c != nil {
		if *c.Start > len(text) || !strings.HasPrefix(string(text[*c.Start:]), c.Quote) {
			return nil, changed
		}
		d.Threads = append(d.Threads, thread{ID: next, Updated: next, Start: *c.Start, Quote: c.Quote,
			Messages: []message{{Author: p.Author, Body: c.Body}}})
		return nil, ""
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
			return nil, changed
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
			return nil, changed
		}
		spans[i] = s
		text = slices.Replace(text, s.Start, s.End, []rune(*e.Text)...)
	}
	d.Markdown = string(text)
	// Many threads can cover the same insertion. Move coordinates first and
	// materialize each final quote once, within the remaining snapshot budget.
	budget := maxSnapshot - len(d.Markdown)
	if budget < 0 {
		return nil, tooLarge
	}
	for i := range d.Threads {
		t := &d.Threads[i]
		size := t.move(spans, next)
		if size > budget {
			return nil, tooLarge
		}
		if t.Start >= 0 && t.Updated == next {
			t.Quote = string(text[t.Start : t.Start+size])
		}
		budget -= len(t.Quote)
		if budget < 0 {
			return nil, tooLarge
		}
	}
	return spans, ""
}

func (t *thread) move(spans []span, revision int) int {
	size := utf8.RuneCountInString(t.Quote)
	if t.Start < 0 {
		return size
	}
	for _, s := range slices.Backward(spans) {
		if s.shift(&t.Start, size) {
			continue
		}
		t.Updated = revision
		if s.Start < t.Start || s.End > t.Start+size || s.End-s.Start == size && s.Added == 0 {
			// Keep the original quote; never guess at another occurrence.
			t.Start = -1
			return 0
		}
		size += s.Added - (s.End - s.Start)
	}
	return size
}
