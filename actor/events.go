package actor

import (
	"bytes"
	"context"
	"math"
	"unicode/utf8"
)

// Cursor is the last contiguous durable event applied for one actor generation
// and tag. Use its value as after_seq on reconnect. Call Apply serially.
type Cursor uint64

// Apply ignores control frames, ephemeral frames and duplicates. On a gap,
// discard this connection and resume from the unchanged cursor. Persist the
// sequence alongside the client update in apply if it must survive a restart.
func (c *Cursor) Apply(f *Frame, apply func(*Frame) error) error {
	seq := Cursor(f.GetSeq())
	if seq <= *c {
		return nil
	}
	if seq != *c+1 {
		return ErrUnavailable
	}
	if err := apply(f); err != nil {
		return err
	}
	*c = seq
	return nil
}

// EmitBroadcast appends to one actor/tag timeline in the mutation's transaction.
// Empty tag is the default timeline. Sequence numbers start at one.
func (t *Turn) EmitBroadcast(ctx context.Context, tag, kind string, payload []byte) (uint64, error) {
	if t.reserveEvent == nil || !validTag(tag) || kind == "" || len(kind) > 128 ||
		!utf8.ValidString(kind) || len(payload) > maxPayload {
		return 0, ErrInvalid
	}
	if !t.reserveEvent(256 + len(tag) + len(kind) + len(payload)) {
		return 0, ErrOverloaded
	}
	// Lazily upgrade existing actors without changing application user_version.
	if len(t.events) == 0 {
		if _, err := t.SQL.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS _do_events (
			tag TEXT NOT NULL, seq INTEGER NOT NULL, kind TEXT NOT NULL, payload BLOB,
			PRIMARY KEY(tag, seq)) WITHOUT ROWID`); err != nil {
			return 0, err
		}
	}
	event := &Frame{Tag: tag, Type: kind, Payload: bytes.Clone(payload)}
	err := t.SQL.QueryRowContext(ctx, `INSERT INTO _do_events
		SELECT ?, coalesce(max(seq),0)+1, ?, ? FROM _do_events WHERE tag=? RETURNING seq`,
		tag, kind, payload, tag).Scan(&event.Seq)
	if err != nil {
		return 0, err
	}
	t.events = append(t.events, event)
	return event.Seq, nil
}

// EmitEphemeral sends a frame without a sequence number to the streams
// connected to this actor that match tag; an empty tag matches all. Nothing is
// stored, so a disconnected or slow client misses it. Frames go out when the
// turn's reply does: after publication, or after the local commit for a
// provisional write-behind reply, which it does not make durable. A failed turn
// sends nothing. Read-only methods may call it.
func (t *Turn) EmitEphemeral(tag, kind string, payload []byte) error {
	if t.reserveEphemeral == nil || !validTag(tag) || kind == "" || len(kind) > 128 ||
		!utf8.ValidString(kind) || len(payload) > maxPayload {
		return ErrInvalid
	}
	if !t.reserveEphemeral(256 + len(tag) + len(kind) + len(payload)) {
		return ErrOverloaded
	}
	t.ephemeral = append(t.ephemeral, &Frame{Tag: tag, Type: kind, Payload: bytes.Clone(payload)})
	return nil
}

// Streams lists the streams connected to this actor that match tag, in no
// particular order; an empty tag matches all. Clients choose their own tags and
// attachments, so treat them as untrusted. A stream whose client vanished stays
// listed until its connection is found dead.
func (t *Turn) Streams(tag string) []StreamInfo {
	if t.hub == nil {
		return nil
	}
	return t.hub.list(tag)
}

// A subscription registers under the admission lock before this first read.
// Each bounded page passes the normal strong-read gate. Never read past the
// first snapshot, even when writes keep arriving during a long replay.
func (s *subscription) readPage(epoch uint64, first bool) error {
	head, after := s.head, s.cursor
	var page []*Frame
	read := Method{ReadOnly: true, storedSchema: true, Handle: func(ctx context.Context, t *Turn, _ *Request) (*Response, error) {
		if first {
			var exists bool
			err := t.SQL.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='_do_events')`).Scan(&exists)
			if err != nil {
				return nil, err
			}
			if exists {
				err = t.SQL.QueryRowContext(ctx, `SELECT coalesce(max(seq),0) FROM _do_events WHERE tag=?`, s.tag).Scan(&head)
				if err != nil {
					return nil, err
				}
			}
			if after > head || head > math.MaxInt64 {
				return nil, ErrInvalid
			}
		}
		if after == head {
			return nil, nil
		}
		rows, err := t.SQL.QueryContext(ctx, `SELECT seq, kind, payload FROM _do_events
			WHERE tag=? AND seq>? AND seq<=? ORDER BY seq LIMIT 16`, s.tag, after, head)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			event := &Frame{Tag: s.tag}
			if err := rows.Scan(&event.Seq, &event.Type, &event.Payload); err != nil {
				return nil, err
			}
			page = append(page, event)
		}
		return nil, rows.Err()
	}}
	req := &Request{Namespace: s.key.Namespace, ActorId: s.key.ID}
	if _, err := s.manager.invoke(s.ctx, s.key, req, read, epoch, s); err != nil {
		return err
	}
	if after < head && len(page) == 0 {
		return ErrUnavailable
	}
	s.page, s.head = page, head
	return nil
}
