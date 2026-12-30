// Package agent runs one ACP session per actor. Only committed transcript
// entries cross the stdio bridge; the actor never starts a process.
package agent

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json/v2"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/coder/acp-go-sdk"
	"github.com/viethoangcr/go-durable-objects/actor"
)

// Session lifecycle states and size limits.
const (
	Namespace   = "agent"
	Running     = "running"
	Waiting     = "waiting"
	Cancelled   = "cancelled"
	Interrupted = "interrupted"
	Done        = "done"
	MaxText     = 4096
	maxUpdates  = 128
)

// migration001 keeps its deployed text, without a final newline: servers from
// before migration digests compare it byte for byte.
//
//go:embed migrations/001_init.sql
var migration001 string

var validID = regexp.MustCompile(`^[a-zA-Z0-9_-]{16,64}$`)

// ValidID reports whether id is a valid session or command identifier.
func ValidID(id string) bool { return validID.MatchString(id) }

// Command is one session mutation. ID is the prompt ID, independent of a
// JSON-RPC connection's IDs.
type Command struct {
	Token  string             `json:"token"`
	Cwd    string             `json:"cwd"`
	ID     string             `json:"id"`
	Status string             `json:"status"`
	Text   string             `json:"text"`
	Prompt []acp.ContentBlock `json:"prompt"`
}

// Entry is one transcript update identified by its prompt ID.
type Entry struct {
	ID     string
	Update acp.SessionUpdate
}

// Message is one inter-session message in a session outbox.
type Message struct {
	ID, From, To, Text string
}

// Session is a bounded snapshot. Outbox holds at most one request because
// this agent accepts one prompt at a time.
type Session struct {
	ID, Cwd, Token   string
	PromptID, Status string
	History          []Entry
	Outbox           *Message
}

// Invoke forwards one actor request to the runtime.
type Invoke func(context.Context, *actor.Request) (*actor.Response, error)

// Definition returns the ACP session actor definition.
func Definition(invoke Invoke, durable bool) actor.Definition {
	d := actor.Definition{
		Migrations: []string{migration001},
		Methods: map[string]actor.Method{
			"read":    {ReadOnly: true, Retryable: true, Handle: read},
			"receive": {Retryable: true, Handle: receive},
		},
	}
	for _, name := range []string{"new", "load", "start", "finish"} {
		d.Methods[name] = actor.Method{Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
			return nil, change(ctx, t, req, invoke, durable)
		}}
	}
	if durable {
		d.Alarm = invoke.alarm
	}
	return d
}

func read(ctx context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
	var body []byte
	err := t.SQL.QueryRowContext(ctx, `SELECT body FROM session WHERE id=1`).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, actor.ErrNotFound
	}
	return &actor.Response{Payload: body}, err
}

func current(ctx context.Context, t *actor.Turn) (Session, error) {
	var s Session
	r, err := read(ctx, t, nil)
	if err == nil {
		err = json.Unmarshal(r.Payload, &s)
	}
	return s, err
}

func (s *Session) save(ctx context.Context, t *actor.Turn) error {
	body, err := json.Marshal(s)
	if err != nil {
		return err
	}
	_, err = t.SQL.ExecContext(ctx, `INSERT OR REPLACE INTO session VALUES(1,?)`, body)
	return err
}

func (s *Session) answer(id, text string) {
	s.History = append(s.History, Entry{id, acp.UpdateAgentMessage(acp.TextBlock(text))})
}

func (s *Session) finish(status, text string) {
	s.answer(s.PromptID, text)
	s.Status, s.Outbox = status, nil
}

func change(ctx context.Context, t *actor.Turn, req *actor.Request, invoke Invoke, durable bool) error {
	var cmd Command
	maxBytes := MaxText + 512
	if req.Method == "finish" {
		// Runner text can expand to six bytes per character in JSON.
		maxBytes = MaxText*6 + 512
	}
	if len(req.Payload) > maxBytes || json.Unmarshal(req.Payload, &cmd) != nil ||
		!validID.MatchString(req.ActorId) || !validID.MatchString(cmd.Token) {
		return actor.ErrInvalid
	}
	s, err := current(ctx, t)
	if req.Method == "new" {
		if err == nil {
			return actor.ErrConflict
		}
		if !errors.Is(err, actor.ErrNotFound) {
			return err
		}
		if cmd.Cwd == "" {
			return actor.ErrInvalid
		}
		s = Session{ID: req.ActorId, Cwd: cmd.Cwd, Token: cmd.Token}
		return s.save(ctx, t)
	}
	if err != nil {
		return err
	}
	if req.Method == "load" {
		if s.Cwd != cmd.Cwd {
			return actor.ErrInvalid
		}
		// Take over an abandoned runner, fencing late results. Only an
		// idempotent handoff (not a model prompt) may resume on its own.
		s.Token = cmd.Token
		if s.Status == Running {
			s.finish(Interrupted, "[Interrupted. Submit a new prompt to continue.]")
		}
		if s.Status == Waiting {
			// Volatile callbacks can be lost. In durable mode the runtime
			// also clears the wake after exhausting failed apply attempts.
			var wake time.Time
			if durable {
				wake, err = t.GetAlarm(ctx)
				if err != nil {
					return err
				}
			}
			if wake.IsZero() {
				s.finish(Interrupted, "[Handoff interrupted. Check the recipient before retrying.]")
			}
		}
		return s.save(ctx, t)
	}
	if s.Token != cmd.Token || !validID.MatchString(cmd.ID) {
		return actor.ErrConflict
	}
	switch req.Method {
	case "start":
		if s.Status == Running || s.Status == Waiting {
			return actor.ErrConflict
		}
		if err := s.start(cmd); err != nil {
			return err
		}
		if s.Outbox != nil {
			if durable {
				if err := t.SetAlarm(ctx, time.Now()); err != nil {
					return err
				}
			} else {
				t.AfterCommit(func(ctx context.Context) error { return invoke.local(ctx, s) })
			}
		}
	case "finish":
		if s.PromptID != cmd.ID || (s.Status != Running && s.Status != Waiting) {
			return actor.ErrConflict
		}
		if cmd.Status != Cancelled && cmd.Status != Interrupted && cmd.Status != Done || cmd.Text == "" || len(cmd.Text) > MaxText+128 {
			return actor.ErrInvalid
		}
		if s.Outbox != nil && durable {
			if cmd.Status != Cancelled {
				return actor.ErrInvalid
			}
			if err := t.DeleteAlarm(ctx); err != nil {
				return err
			}
		}
		s.finish(cmd.Status, cmd.Text)
	}
	return s.save(ctx, t)
}

func (s *Session) start(cmd Command) error {
	if len(cmd.Prompt) == 0 || len(s.History)+len(cmd.Prompt)+2 > maxUpdates {
		return actor.ErrInvalid
	}
	// Bound the prompt itself, not the variable-sized command envelope.
	// Even a worst-case echo (text/URI plus separators and prefix) fits.
	if raw, err := json.Marshal(cmd.Prompt); err != nil || len(raw) > MaxText {
		return actor.ErrInvalid
	}
	s.Status, s.PromptID = Running, cmd.ID
	for _, block := range cmd.Prompt {
		if block.Text == nil && block.ResourceLink == nil {
			return actor.ErrInvalid
		}
		s.History = append(s.History, Entry{cmd.ID, acp.UpdateUserMessage(block)})
	}
	first := cmd.Prompt[0].Text
	if first != nil && strings.HasPrefix(first.Text, "/ask ") {
		to, text, ok := strings.Cut(first.Text[5:], " ")
		if len(cmd.Prompt) != 1 || !ok || !validID.MatchString(to) || to == s.ID || strings.TrimSpace(text) == "" {
			return actor.ErrInvalid
		}
		s.Outbox = &Message{cmd.ID, s.ID, to, text}
		s.Status = Waiting
		s.answer(cmd.ID, "Asking "+to+"…\n")
	} else {
		s.answer(cmd.ID, "Working…\n")
	}
	return nil
}
