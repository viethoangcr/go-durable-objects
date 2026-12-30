// Package document provides one revisioned Markdown document per actor.
package document

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json/v2"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Namespace identifies these actors in URLs and in storage.
const Namespace = "document"

// migration001 keeps its deployed text, without a final newline: servers from
// before migration digests compare it byte for byte.
//
//go:embed migrations/001_init.sql
var migration001 string

const (
	maxSnapshot = 16 << 10 // one complete state per durable stream frame
	history     = 256
	tooLarge    = "Document and feedback exceed 16 KiB."
)

// Definition returns the Markdown document actor definition.
func Definition() actor.Definition {
	return actor.Definition{
		Migrations: []string{migration001},
		Methods: map[string]actor.Method{
			"read":  {ReadOnly: true, Retryable: true, Handle: read},
			"apply": {Retryable: true, Handle: apply},
		},
		Streams: &actor.StreamConfig{},
	}
}

type document struct {
	Revision int      `json:"revision"`
	Markdown string   `json:"markdown"`
	Threads  []thread `json:"threads"`
	Author   string   `json:"author"`
	Spans    [][3]int `json:"spans,omitempty"` // [start, end, added] in the previous revision
}

type thread struct {
	ID       int       `json:"id"` // creation revision
	Updated  int       `json:"updated"`
	Start    int       `json:"start"` // -1 if the passage was removed
	Quote    string    `json:"quote"`
	Messages []message `json:"messages"`
	Resolved bool      `json:"resolved"`
}

type message struct {
	Author string `json:"author"`
	Body   string `json:"body"`
}

type patch struct {
	Base    *int     `json:"base"`
	Author  string   `json:"author"`
	Edits   []edit   `json:"edits"`
	Comment *comment `json:"comment"`
	Actions []action `json:"actions"`
}

type edit struct {
	Start  *int    `json:"start"`
	Before *string `json:"before"`
	Text   *string `json:"text"`
}

type comment struct {
	Start *int   `json:"start"`
	Quote string `json:"quote"`
	Body  string `json:"body"`
}

type action struct {
	ID      int    `json:"id"`
	Reply   string `json:"reply"`
	Resolve bool   `json:"resolve"`
}

type receipt struct {
	Revision int    `json:"revision"`
	Conflict string `json:"conflict,omitempty"`
	Start    *int   `json:"start,omitzero"` // rebased caret origin for a single edit
}

func response(value any) (*actor.Response, error) {
	data, err := json.Marshal(value)
	return &actor.Response{Payload: data}, err
}

func read(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
	var data []byte
	err := t.SQL.QueryRowContext(ctx, "SELECT snapshot FROM document WHERE id=1").Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		var d document
		if req.ActorId == "harbor" {
			d.Markdown = "# Harbor field notes\n\nMeet at the old pier just before sunrise. Bring a notebook and a warm coat.\n\n## Things to watch for\n\n- Herons on the breakwater\n- The first ferry out\n- Tracks in the wet sand\n\n> Leave the shore as you found it."
		}
		return response(d)
	}
	return &actor.Response{Payload: data}, err
}

func apply(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
	var p patch
	if len(req.Payload) > 4*maxSnapshot || json.Unmarshal(req.Payload, &p, json.RejectUnknownMembers(true)) != nil || !p.valid() {
		return nil, actor.ErrInvalid
	}
	current, err := read(ctx, t, req)
	if err != nil {
		return nil, err
	}
	var d document
	if err := json.Unmarshal(current.Payload, &d); err != nil {
		return nil, err
	}
	if *p.Base > d.Revision {
		return nil, actor.ErrInvalid
	}
	// A refusal is a stable receipt too. Do all checks on this private copy
	// before writing any application state or appending an event.
	head := d.Revision
	refuse := func(reason string) (*actor.Response, error) {
		return response(receipt{Revision: head, Conflict: reason})
	}
	ok, err := p.rebase(ctx, t.SQL, d.Revision)
	if err != nil {
		return nil, err
	}
	if !ok {
		return refuse("Overlapping edits or expired base.")
	}
	spans, conflict := d.merge(p)
	if conflict != "" {
		return refuse(conflict)
	}
	d.Revision++
	d.Author = p.Author
	d.Spans = make([][3]int, len(spans))
	for i, s := range spans {
		d.Spans[i] = [3]int{s.Start, s.End, s.Added}
	}
	data, err := json.Marshal(d)
	if err != nil {
		return nil, err
	}
	if len(data) > maxSnapshot {
		return refuse(tooLarge)
	}
	changes, err := json.Marshal(spans)
	if err != nil {
		return nil, err
	}
	if _, err := t.SQL.ExecContext(ctx, "REPLACE INTO document VALUES(1, ?)", data); err != nil {
		return nil, err
	}
	if _, err := t.SQL.ExecContext(ctx, "INSERT INTO changes VALUES(?,?)", d.Revision, changes); err != nil {
		return nil, err
	}
	if _, err := t.SQL.ExecContext(ctx, "DELETE FROM changes WHERE revision<=?", d.Revision-history); err != nil {
		return nil, err
	}
	seq, err := t.EmitBroadcast(ctx, "", "document.changed", data)
	if err != nil {
		return nil, err
	}
	if seq != uint64(d.Revision) {
		return nil, actor.ErrUnavailable
	}
	r := receipt{Revision: d.Revision}
	if len(p.Edits) == 1 {
		r.Start = p.Edits[0].Start
	}
	return response(r)
}

func (p patch) valid() bool {
	if p.Base == nil || *p.Base < 0 || strings.TrimSpace(p.Author) == "" || len(p.Author) > 128 ||
		len(p.Edits) > 64 || len(p.Actions) > 64 {
		return false
	}
	if c := p.Comment; c != nil {
		return len(p.Actions)+len(p.Edits) == 0 && c.Start != nil && *c.Start >= 0 && *c.Start <= maxSnapshot &&
			strings.TrimSpace(c.Quote) != "" && strings.TrimSpace(c.Body) != ""
	}
	last, end := -1, 0
	for _, e := range p.Edits {
		if e.Start == nil || *e.Start <= last || *e.Start < end || *e.Start > maxSnapshot ||
			e.Before == nil || e.Text == nil || *e.Before == *e.Text || strings.ContainsAny(*e.Text, "\r\x00") {
			return false
		}
		last = *e.Start
		end = last + utf8.RuneCountInString(*e.Before)
	}
	seen := make(map[int]bool)
	for _, a := range p.Actions {
		if a.ID <= 0 || seen[a.ID] || (!a.Resolve && a.Reply == "") || (a.Reply != "" && strings.TrimSpace(a.Reply) == "") {
			return false
		}
		seen[a.ID] = true
	}
	return len(p.Edits)+len(p.Actions) > 0
}
