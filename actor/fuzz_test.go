package actor

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
)

func FuzzCursorApply(f *testing.F) {
	f.Add(uint64(0), uint64(1), uint64(2), uint64(2))
	f.Add(uint64(5), uint64(5), uint64(6), uint64(8))
	f.Fuzz(func(t *testing.T, start, first, second, third uint64) {
		var cursor Cursor = Cursor(start)
		applied := 0
		for _, seq := range []uint64{first, second, third} {
			before, lastApplied := cursor, applied
			frame := &Frame{Seq: seq}
			err := cursor.Apply(frame, func(*Frame) error {
				applied++
				return nil
			})
			switch {
			case seq <= uint64(before):
				if err != nil || applied != lastApplied || cursor != before {
					t.Fatalf("duplicate seq %d at %d: cursor=%d applied=%d err=%v", seq, before, cursor, applied, err)
				}
			case seq == uint64(before)+1:
				if err != nil || applied != lastApplied+1 || cursor != Cursor(seq) {
					t.Fatalf("contiguous seq %d at %d: cursor=%d applied=%d err=%v", seq, before, cursor, applied, err)
				}
			default:
				if !errors.Is(err, ErrUnavailable) || applied != lastApplied || cursor != before {
					t.Fatalf("gap seq %d at %d: cursor=%d applied=%d err=%v", seq, before, cursor, applied, err)
				}
			}
		}
	})
}

func FuzzStreamFrameJSON(f *testing.F) {
	for _, seed := range []string{
		`{"type":"subscribe","afterSeq":"0"}`,
		`{"type":"ping","payload":"aGk="}`,
		`{"type":"ephemeral.broadcast","tag":"online","payload":"eA=="}`,
		`{"type":"invoke","idempotencyKey":"k","payload":"aGk="}`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		var frame Frame
		if protojson.Unmarshal(raw, &frame) != nil || !validFrame(&frame) {
			return
		}
		if frame.Type == "" || frame.Seq != 0 || len(frame.Payload) > maxPayload ||
			len(frame.Attachment) > maxAttachment || len(frame.Tags) > 16 {
			t.Fatalf("accepted out-of-bounds frame: %+v", &frame)
		}
	})
}
