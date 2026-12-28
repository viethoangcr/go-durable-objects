package agents

import (
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/coder/acp-go-sdk"
	"github.com/viethoangcr/go-durable-objects/actor"
)

func (m Message) key() string { return "receive:" + m.From + ":" + m.ID }

// The runtime saves this reply in the same SQLite turn as the transcript.
// Requiring the canonical key prevents a retry bypassing the receipt ledger.
func receive(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
	var m Message
	if json.Unmarshal(req.Payload, &m) != nil || !validID.MatchString(m.ID) ||
		!validID.MatchString(m.From) || m.To != req.ActorId || m.From == m.To ||
		req.IdempotencyKey != m.key() || m.Text == "" || len(m.Text) > MaxText {
		return nil, actor.ErrInvalid
	}
	s, err := current(ctx, t)
	if err != nil {
		return nil, err
	}
	if s.Status == Waiting || s.Status == Running {
		return nil, actor.ErrOverloaded
	}
	if len(s.History)+2 > maxUpdates {
		return nil, actor.ErrInvalid
	}
	prompt := acp.TextBlock("From " + m.From + ": " + m.Text)
	s.History = append(s.History, Entry{m.ID, acp.UpdateUserMessage(prompt)})
	reply := "Echo from " + m.To + ": " + m.Text
	s.answer(m.ID, reply)
	return &actor.Response{Payload: []byte(reply)}, s.save(ctx, t)
}

func (invoke Invoke) deliver(ctx context.Context, m Message) (string, error) {
	payload, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	r, err := invoke(ctx, &actor.Request{Namespace: Namespace, ActorId: m.To,
		Method: "receive", Payload: payload, IdempotencyKey: m.key()})
	if err != nil {
		return "", err
	}
	return string(r.Payload), nil
}

// The alarm runs outside SQLite. TriggerAlarm checks the original hint and
// epoch again before applying the reply, including after a concurrent cancel.
func (invoke Invoke) alarm(ctx context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
	r, err := invoke(ctx, &actor.Request{Namespace: Namespace, ActorId: info.Key.ID, Method: "read"})
	var s Session
	if err == nil {
		err = json.Unmarshal(r.Payload, &s)
	}
	if err == nil && s.Outbox == nil {
		return nil, nil
	}
	var reply string
	if err == nil {
		reply, err = invoke.deliver(ctx, *s.Outbox)
	}
	status := Done
	if err != nil {
		if info.RetryCount < 6 && !errors.Is(err, actor.ErrNotFound) && !errors.Is(err, actor.ErrInvalid) {
			return nil, err
		}
		status, reply = Interrupted, "[Handoff interrupted. Check the recipient before retrying.]"
	}
	return func(ctx context.Context, t *actor.Turn) error {
		latest, err := current(ctx, t)
		if err != nil {
			return err
		}
		if latest.Outbox != nil {
			latest.finish(status, reply)
			return latest.save(ctx, t)
		}
		return nil
	}, nil
}

// The volatile publisher has no wake index. Run the same delivery once,
// after publication, and commit its result in a separate turn.
func (invoke Invoke) local(parent context.Context, s Session) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 10*time.Second)
	defer cancel()
	reply, err := invoke.deliver(ctx, *s.Outbox)
	c := Command{Token: s.Token, ID: s.PromptID, Status: Done, Text: reply}
	if err != nil {
		c.Status, c.Text = Interrupted, "[Handoff interrupted.]"
	}
	body, err := json.Marshal(c)
	if err != nil {
		return err
	}
	_, err = invoke(ctx, &actor.Request{Namespace: Namespace, ActorId: s.ID,
		Method: "finish", IdempotencyKey: "reply:" + s.PromptID, Payload: body})
	return err
}
