package actor_test

import (
	"reflect"
	"testing"

	godo "github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/actor"
)

// The zero Options must keep meaning what the server uses by default.
func TestServerMatchesZeroOptions(t *testing.T) {
	t.Setenv("BUCKET_URL", "s3://bucket/app")
	cfg, err := godo.ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Actor.BucketPrefix = "" // per deployment
	if got, want := cfg.Actor.WithDefaults(), (actor.Options{}).WithDefaults(); !reflect.DeepEqual(got, want) {
		t.Fatalf("server defaults differ from the zero Options:\nserver  %+v\nlibrary %+v", got, want)
	}
}
