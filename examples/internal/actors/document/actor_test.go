package document

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"strings"
	"testing"

	"github.com/viethoangcr/go-durable-objects/actor"
)

func TestAgentTurn(t *testing.T) {
	m, err := actor.NewManager(actor.Registry{"document": Definition()}, actor.NewVolatile(16<<20), actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	invoke := func(key, body string, want error) []byte {
		t.Helper()
		method := "apply"
		if key == "" {
			method = "read"
		}
		r, err := m.Invoke(t.Context(), &actor.Request{
			Namespace: "document", ActorId: "one", Method: method, IdempotencyKey: key, Payload: []byte(body),
		})
		if !errors.Is(err, want) {
			t.Fatalf("%s: %v, want %v", key, err, want)
		}
		return r.GetPayload()
	}
	read := func() document {
		t.Helper()
		var d document
		if err := json.Unmarshal(invoke("", "", nil), &d); err != nil {
			t.Fatal(err)
		}
		return d
	}
	apply := func(key, body string, revision int, conflict bool) {
		t.Helper()
		var r receipt
		if err := json.Unmarshal(invoke(key, body, nil), &r); err != nil || r.Revision != revision || (r.Conflict != "") != conflict {
			t.Fatalf("%s: %+v, %v", key, r, err)
		}
	}
	apply("start", `{"base":0,"author":"A","edits":[{"start":0,"before":"","text":"🌊 é red red!"}]}`, 1, false)
	apply("thread", `{"base":1,"author":"B","comment":{"start":9,"quote":"red","body":"Blue?"}}`, 2, false)
	apply("human", `{"base":2,"author":"A","edits":[{"start":0,"before":"🌊","text":"⚓⚓"},{"start":5,"before":"red","text":"green"}]}`, 3, false)
	if d := read(); d.Threads[0].Start != 12 {
		t.Fatalf("anchor: %+v", d)
	}
	before := invoke("", "", nil)
	const rejected = `{"base":2,"author":"Bot","edits":[{"start":5,"before":"red","text":"tan"},{"start":9,"before":"red","text":"blue"}],"actions":[{"id":2,"reply":"Done","resolve":true}]}`
	apply("overlap", rejected, 3, true)
	apply("bad-action", `{"base":3,"author":"Bot","edits":[{"start":12,"before":"red","text":"blue"}],"actions":[{"id":2,"resolve":true},{"id":99,"resolve":true}]}`, 3, true)
	apply("large", `{"base":3,"author":"A","edits":[{"start":0,"before":"","text":"`+strings.Repeat("x", maxSnapshot)+`"}]}`, 3, true)
	if !bytes.Equal(before, invoke("", "", nil)) {
		t.Fatal("a refusal changed the document")
	}
	const accepted = `{"base":2,"author":"Bot","edits":[{"start":9,"before":"red","text":"blue"},{"start":12,"before":"!","text":"."}],"actions":[{"id":2,"reply":"Done","resolve":true}]}`
	apply("ok", accepted, 4, false)
	apply("later", `{"base":4,"author":"A","edits":[{"start":0,"before":"","text":"Hi "}]}`, 5, false)
	apply("overlap", rejected, 3, true)
	apply("ok", accepted, 4, false)
	invoke("ok", accepted+" ", actor.ErrConflict)
	d := read()
	th := d.Threads[0]
	if d.Revision != 5 || d.Markdown != "Hi ⚓⚓ é green blue." || th.Start != 15 || th.Quote != "blue" || !th.Resolved ||
		len(th.Messages) != 2 || th.Messages[1] != (message{"Bot", "Done"}) {
		t.Fatalf("after retries: %+v", d)
	}
}

func TestStaleFeedback(t *testing.T) {
	d := document{Revision: 2, Markdown: "abc", Threads: []thread{{ID: 1, Updated: 1, Quote: "abc"}}}
	_, conflict := d.merge(patch{Base: new(2), Edits: []edit{{new(0), new("abc"), new("")}}})
	if conflict != "" || d.Threads[0].Start != -1 || d.Threads[0].Quote != "abc" {
		t.Fatalf("missing detached quote: %+v", d)
	}
	if _, conflict := d.merge(patch{Base: new(2), Actions: []action{{ID: 1, Resolve: true}}}); conflict == "" {
		t.Fatal("resolved a stale thread")
	}
}

func TestOverlappingQuotes(t *testing.T) {
	const passage = "☀ dawn"
	d := document{Revision: 1, Markdown: passage}
	for range 80 {
		d.Threads = append(d.Threads, thread{Quote: passage})
	}
	p := patch{Edits: []edit{{new(0), new("☀"), new("🌊🌊")}, {new(2), new("dawn"), new("dusk")}}}
	if _, conflict := d.merge(p); conflict != "" || d.Threads[79].Quote != "🌊🌊 dusk" {
		t.Fatalf("unexpected quote %q or conflict %q", d.Threads[79].Quote, conflict)
	}
	// The Markdown fits, but even a small insertion expands every quote.
	p = patch{Edits: []edit{{new(3), new(""), new(strings.Repeat("x", 256))}}}
	if _, conflict := d.merge(p); conflict != tooLarge {
		t.Fatalf("oversized feedback was not rejected before serialization: %q", conflict)
	}
}
