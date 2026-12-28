package durable

import (
	"context"
	"encoding/json/v2"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// R2 deployments require UTC clocks within one second. Add that uncertainty
// to the publication witness, subtract it from the collector's clock. Local
// simulations use one clock for all participants.
const r2ClockError = time.Second

func confirmationKey(key string) string { return strings.TrimSuffix(key, ".ltx") + ".ack" }

type confirmation struct {
	Observed int64  `json:"observed_ns"`
	Hash     string `json:"sha256"`
}

func confirmationHash(r reference, observed int64) string {
	body, _ := json.Marshal(r)
	return digest(strconv.AppendInt(body, observed, 10))
}

// observation reads the .ack of r: a time recorded only AFTER positive proof of
// publication. A timestamp in the CAS body necessarily predates the commit.
func (p *Publisher) observation(ctx context.Context, k store.ActorKey, gen store.ID, r reference) (int64, error) {
	data, _, err := p.data.Get(ctx, confirmationKey(r.key(k, gen)))
	if err != nil {
		return 0, err
	}
	var proof confirmation
	if json.Unmarshal(data, &proof) != nil || proof.Observed < r.Started ||
		proof.Hash != confirmationHash(r, proof.Observed) {
		return 0, errors.New("invalid publication confirmation")
	}
	return proof.Observed, nil
}

func (p *Publisher) confirmedBy(ctx context.Context, k store.ActorKey, gen store.ID, r reference) (time.Time, error) {
	ns, err := p.observation(ctx, k, gen, r)
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(0, ns).Add(p.clockError), nil
}
