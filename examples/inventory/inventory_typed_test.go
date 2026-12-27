package main

import (
	"errors"
	"testing"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/actor/typed"
	"github.com/viethoangcr/go-durable-objects/client"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

// The same specs work in process and through the HTTP client.
func TestTypedCalls(t *testing.T) {
	t.Parallel()
	h := open(t, inventory(), godotest.Options{})
	web, _ := serve(t, h.Manager)
	for id, inv := range map[string]typed.Invoker{
		"local":  h,
		"remote": typed.NewClientInvoker(dial(t, client.Config{BaseURL: web})),
	} {
		t.Run(id, func(t *testing.T) {
			if got, err := Restock.Call(t.Context(), inv, id, "restock-1", QuantityChange{Quantity: 10}); err != nil || got != (Stock{Available: 10}) {
				t.Fatalf("restock = %+v, %v", got, err)
			}
			want := Stock{Outcome: outcomeReserved, Available: 7, ReservationID: 1}
			for range 2 { // the second call replays
				if got, err := Reserve.Call(t.Context(), inv, id, "order-1", QuantityChange{Quantity: 3}); err != nil || got != want {
					t.Fatalf("reserve = %+v, %v; want %+v", got, err, want)
				}
			}
			if _, err := Reserve.Call(t.Context(), inv, id, "order-1", QuantityChange{Quantity: 4}); !errors.Is(err, actor.ErrConflict) {
				t.Errorf("reused key = %v, want ErrConflict", err)
			}
			if _, err := Reserve.Call(t.Context(), inv, id, "order-2", QuantityChange{}); !errors.Is(err, actor.ErrInvalid) {
				t.Errorf("zero quantity = %v, want ErrInvalid", err)
			}
			if got, err := Get.Call(t.Context(), inv, id, struct{}{}); err != nil || got != (Stock{Available: 7}) {
				t.Errorf("get = %+v, %v", got, err)
			}
		})
	}
}
