package durable_test

import (
	"reflect"
	"testing"

	godo "github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/durable"
)

// The zero Config must keep meaning what the server uses by default.
func TestServerMatchesZeroConfig(t *testing.T) {
	t.Setenv("BUCKET_URL", "s3://bucket/app")
	cfg, err := godo.ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Storage.Store = nil // per deployment
	if got, want := cfg.Storage.WithDefaults(), (durable.Config{}).WithDefaults(); !reflect.DeepEqual(got, want) {
		t.Fatalf("server defaults differ from the zero Config:\nserver  %+v\nlibrary %+v", got, want)
	}
}
