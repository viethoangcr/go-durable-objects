package durable

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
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

// A timestamp in the CAS body necessarily predates the commit. Record a
// separate immutable observation only AFTER positive proof of publication.
func (s *session) confirm(ctx context.Context, start time.Time) (err error) {
	ctx, done := telemetry.Start(ctx, "receipt")
	defer func() { done(err) }()
	r := s.m.Latest
	now := time.Now()
	observed := max(r.Started, now.UnixNano(), start.Add(now.Sub(start)).UnixNano())
	proof := confirmation{observed, confirmationHash(r, observed)}
	key := confirmationKey(r.key(s.key, s.m.Generation))
	if _, err := putJSON(ctx, s.p.data, key, proof, ""); err != nil {
		if !errors.Is(err, ErrFenced) {
			return err
		}
		// A successor may have observed the same commit first.
		observed, err = s.p.observation(ctx, s.key, s.m.Generation, r)
		if err != nil {
			return err
		}
	}
	s.confirmed = observed
	return nil
}

func (p *Publisher) observation(ctx context.Context, k store.ActorKey, gen store.ID, r reference) (int64, error) {
	data, _, err := p.data.Get(ctx, confirmationKey(r.key(k, gen)))
	if err != nil {
		return 0, err
	}
	var proof confirmation
	if r.Started == 0 || json.Unmarshal(data, &proof) != nil || proof.Observed < r.Started ||
		proof.Hash != confirmationHash(r, proof.Observed) {
		return 0, errors.New("invalid publication confirmation")
	}
	return proof.Observed, nil
}

// Recover a crash between the CAS and acknowledgement conservatively. The
// new owner's observation is an upper bound, never backdated to the attempt.
func (s *session) observeHead(ctx context.Context) error {
	t, err := s.p.observation(ctx, s.key, s.m.Generation, s.m.Latest)
	if errors.Is(err, store.ErrNotFound) {
		return s.confirm(ctx, time.Now())
	}
	s.confirmed = t
	return err
}

func (p *Publisher) confirmedBy(ctx context.Context, k store.ActorKey, gen store.ID, r reference) (time.Time, error) {
	ns, err := p.observation(ctx, k, gen, r)
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(0, ns).Add(p.clockError), nil
}
