package inventory

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"slices"
	"testing"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

func open(t *testing.T, def actor.Definition, opts godotest.Options) *godotest.Harness {
	t.Helper()
	return godotest.New(t, actor.Registry{"inventory": def}, opts)
}

func request(id, method, key, payload string) *actor.Request {
	return &actor.Request{Namespace: "inventory", ActorId: id, Method: method, IdempotencyKey: key, Payload: []byte(payload)}
}

func expect(t *testing.T, h *godotest.Harness, id, method, key, payload string, want stock) {
	t.Helper()
	res := h.MustInvoke(t.Context(), request(id, method, key, payload))
	var got stock
	if err := json.Unmarshal(res.GetPayload(), &got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("%s %s = %+v, want %+v", id, method, got, want)
	}
}

func TestRestock(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, actor.Registry{"inventory": Definition()}, godotest.Options{})
	res := h.MustInvoke(t.Context(), request("widget", "restock", "restock-1", `{"quantity":10}`))
	if got := string(res.GetPayload()); got != `{"available":10}` {
		t.Fatalf("restock = %s", got)
	}
}

func TestRejectedRequests(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		method, key, payload string
		want                 error
	}{
		"zero quantity":  {"reserve", "order-1", `{"quantity":0}`, actor.ErrInvalid},
		"malformed":      {"reserve", "order-1", `{`, actor.ErrInvalid},
		"missing key":    {"reserve", "", `{"quantity":1}`, actor.ErrInvalid},
		"unknown method": {"refund", "order-1", `{"quantity":1}`, actor.ErrNotFound},
		"reused key":     {"restock", "restock-1", `{"quantity":11}`, actor.ErrConflict},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := open(t, Definition(), godotest.Options{}) // fails this subtest, not its parent
			expect(t, h, "widget", "restock", "restock-1", `{"quantity":10}`, stock{Available: 10})
			h.WantError(t.Context(), request("widget", test.method, test.key, test.payload), test.want)
			expect(t, h, "widget", "get", "", "", stock{Available: 10})
		})
	}
}

func TestReplayAndConflict(t *testing.T) {
	t.Parallel()
	h := open(t, Definition(), godotest.Options{})
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":10}`, stock{Available: 10})
	first := stock{Outcome: outcomeReserved, Available: 7, ReservationID: 1}
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":3}`, first)
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":3}`, first)
	h.WantError(t.Context(), request("widget", "reserve", "order-1", `{"quantity":4}`), actor.ErrConflict)
	expect(t, h, "widget", "get", "", "", stock{Available: 7})
}

func TestOutOfStockIsReplayed(t *testing.T) {
	t.Parallel()
	h := open(t, Definition(), godotest.Options{})
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":2}`, stock{Available: 2})
	rejected := stock{Outcome: outcomeOutOfStock, Available: 2}
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":5}`, rejected)
	expect(t, h, "widget", "restock", "restock-2", `{"quantity":3}`, stock{Available: 5})
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":5}`, rejected)
	expect(t, h, "widget", "reserve", "order-2", `{"quantity":5}`, stock{Outcome: outcomeReserved, ReservationID: 1})
}

func TestRollbackLeavesKeyUnused(t *testing.T) {
	t.Parallel()
	errFailed := errors.New("failed after writing")
	fail := true
	def := Definition()
	def.Methods["reserve"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
		res, err := reserve(ctx, turn, req)
		if fail {
			return nil, errFailed
		}
		return res, err
	}}
	h := open(t, def, godotest.Options{})
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":5}`, stock{Available: 5})
	h.WantError(t.Context(), request("widget", "reserve", "order-1", `{"quantity":5}`), errFailed)
	expect(t, h, "widget", "get", "", "", stock{Available: 5})
	fail = false
	// ID 1 shows that the failed attempt's reservation row was rolled back.
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":5}`, stock{Outcome: outcomeReserved, ReservationID: 1})
}

func TestActorsAreIsolated(t *testing.T) {
	t.Parallel()
	h := open(t, Definition(), godotest.Options{})
	expect(t, h, "widget", "restock", "same-key", `{"quantity":10}`, stock{Available: 10})
	expect(t, h, "gadget", "restock", "same-key", `{"quantity":4}`, stock{Available: 4})
	expect(t, h, "widget", "get", "", "", stock{Available: 10})
}

func TestMigrationKeepsState(t *testing.T) {
	t.Parallel()
	store := godotest.NewStore()
	previous := Definition()
	previous.Migrations = migrations[:1]
	h := open(t, previous, godotest.Options{Publisher: store})
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":10}`, stock{Available: 10})
	h.Close()

	h = open(t, Definition(), godotest.Options{Publisher: store})
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":4}`, stock{Outcome: outcomeReserved, Available: 6, ReservationID: 1})
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":10}`, stock{Available: 10})
}

// A new operation needs a migration, a handler and an entry in Methods. The
// README shows the matching upstream route.
func TestAddOperation(t *testing.T) {
	t.Parallel()
	store := godotest.NewStore()
	h := open(t, Definition(), godotest.Options{Publisher: store})
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":10}`, stock{Available: 10})
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":4}`, stock{Outcome: outcomeReserved, Available: 6, ReservationID: 1})
	h.Close()

	def := Definition()
	def.Migrations = append(slices.Clone(migrations), `ALTER TABLE reservations ADD COLUMN released INTEGER NOT NULL DEFAULT 0`)
	def.Methods["release"] = actor.Method{RequireDurable: true, Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
		var in struct {
			ReservationID int64 `json:"reservation_id"`
		}
		if err := json.Unmarshal(req.GetPayload(), &in); err != nil || in.ReservationID < 1 {
			return nil, actor.ErrInvalid
		}
		var quantity int64
		err := turn.SQL.QueryRowContext(ctx, "UPDATE reservations SET released=1 WHERE id=? AND released=0 RETURNING quantity", in.ReservationID).Scan(&quantity)
		if errors.Is(err, sql.ErrNoRows) {
			return reply(stock{Outcome: "not_reserved"})
		}
		if err != nil {
			return nil, err
		}
		s := stock{Outcome: "released"}
		if err := turn.SQL.QueryRowContext(ctx, "UPDATE stock SET available=available+? RETURNING available", quantity).Scan(&s.Available); err != nil {
			return nil, err
		}
		if err := emitStock(ctx, turn, stock{Available: s.Available}); err != nil {
			return nil, err
		}
		return reply(s)
	}}
	h = open(t, def, godotest.Options{Publisher: store})
	released := stock{Outcome: "released", Available: 10}
	expect(t, h, "widget", "release", "release-1", `{"reservation_id":1}`, released)
	expect(t, h, "widget", "release", "release-1", `{"reservation_id":1}`, released)
	expect(t, h, "widget", "release", "release-2", `{"reservation_id":1}`, stock{Outcome: "not_reserved"})
}

func TestStockEvents(t *testing.T) {
	t.Parallel()
	h := open(t, Definition(), godotest.Options{})
	stream := h.Subscribe(t.Context(), actor.Key{Namespace: "inventory", ID: "widget"}, stockTag, 0)
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":2}`, stock{Available: 2})
	stream.WantEvent(1, stockChanged, `{"available":2}`)
}
