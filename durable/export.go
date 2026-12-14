package durable

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/r2"
)

const retention = 7 * 24 * time.Hour

// Each compacted snapshot authenticates a bounded segment of the original
// publication chain. Crossing a snapshot costs one index GET, not a replay.
type snapshotLink struct {
	Source   reference `json:"source"`
	Previous reference `json:"previous"`
}

func indexKey(key string) string { return strings.TrimSuffix(key, ".ltx") + ".idx" }

func (p *Publisher) previous(ctx context.Context, k store.ActorKey, gen store.ID, r reference) (snapshotLink, error) {
	body, _, err := p.data.Get(ctx, indexKey(r.key(k, gen)))
	if err != nil {
		return snapshotLink{}, err
	}
	var link snapshotLink
	if digest(body) != r.ParentHash || json.Unmarshal(body, &link) != nil || !r.covers(link.Source) ||
		link.Previous.Batch >= r.Batch || !validSegment(link.Previous, link.Source, r.Epoch) {
		return snapshotLink{}, errors.New("invalid snapshot history")
	}
	return link, nil
}

// Point selects the current generation's head (zero value), an exact batch
// end, or the last published boundary at or before a recorded UTC time.
type Point struct {
	Time time.Time
	TXID ltx.TXID
}

func (p *Publisher) boundary(ctx context.Context, k store.ActorKey, at Point, now time.Time) (manifest, error) {
	cutoff := p.recoveryCutoff(now)
	if !at.Time.IsZero() && (at.TXID != 0 || at.Time.Before(cutoff) || at.Time.After(now)) {
		return manifest{}, errors.New("specify one recovery point within the last seven days")
	}
	m, _, err := p.read(ctx, k)
	if err != nil {
		return manifest{}, err
	}
	if m.Deleted || m.Latest.Batch == 0 {
		return manifest{}, actor.ErrNotFound
	}
	if at == (Point{}) {
		return m, nil
	}
	head := m.Latest
	for m.Snapshot.Batch > 1 {
		if at.TXID >= m.Snapshot.Head.Pos.TXID || !at.Time.IsZero() && m.Snapshot.Started == 0 {
			break
		}
		link, err := p.previous(ctx, k, m.Generation, m.Snapshot)
		if err != nil {
			return manifest{}, err
		}
		if !at.Time.IsZero() {
			confirmed, err := p.confirmedBy(ctx, k, m.Generation, link.Source)
			if err != nil {
				return manifest{}, err
			}
			if !at.Time.Before(confirmed) {
				break
			}
		}
		m.Latest, m.Snapshot = link.Source, link.Previous
	}
	for {
		if at.TXID != 0 {
			if at.TXID >= m.Latest.Head.Pos.TXID {
				break
			}
		} else {
			if m.Latest.Started == 0 {
				return manifest{}, errors.New("legacy batch has no publication time")
			}
			confirmed, err := p.confirmedBy(ctx, k, m.Generation, m.Latest)
			if err != nil {
				return manifest{}, err
			}
			if !at.Time.Before(confirmed) {
				break
			}
		}
		if m.Latest.Batch <= m.Snapshot.Batch {
			return manifest{}, errors.New("missing recovery boundary")
		}
		m.Latest, err = p.parent(ctx, k, m.Generation, m.Latest)
		if err != nil {
			return manifest{}, err
		}
	}
	if at.TXID != 0 {
		if m.Latest.Head.Pos.TXID != at.TXID {
			return manifest{}, errors.New("TXID is not a published batch boundary")
		}
		if m.Latest != head && m.Latest.Started != 0 {
			confirmed, err := p.confirmedBy(ctx, k, m.Generation, m.Latest)
			if err != nil {
				return manifest{}, err
			}
			if confirmed.Before(cutoff) {
				return manifest{}, errors.New("TXID precedes retained history")
			}
		}
	}
	if !m.valid() {
		return manifest{}, errors.New("inconsistent recovery segment")
	}
	return m, nil
}

// Export uses only signed reads. It neither opens a publisher lease nor
// invokes any actor code or migrations.
func Export(ctx context.Context, cfg Config, key actor.Key, at Point, path string) (actor.Head, error) {
	data, err := r2.New(cfg.Endpoint, cfg.Bucket, cfg.Prefix, cfg.AccessKeyID, cfg.SecretAccessKey)
	if err != nil {
		return actor.Head{}, err
	}
	p := Publisher{data: data, prefix: cfg.Prefix, restores: make(chan struct{}, 1), clockError: r2ClockError}
	return p.export(ctx, key, at, path, time.Now())
}

func (p *Publisher) export(ctx context.Context, key actor.Key, at Point, path string, now time.Time) (actor.Head, error) {
	k, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return actor.Head{}, err
	}
	m, err := p.boundary(ctx, k, at, now)
	if err != nil {
		return actor.Head{}, err
	}
	dir, err := os.MkdirTemp(filepath.Dir(path), ".export-*")
	if err != nil {
		return actor.Head{}, err
	}
	defer os.RemoveAll(dir)
	tmp := filepath.Join(dir, "db.sqlite")
	s := session{p: p, key: k, m: m, tracker: new(ltxlog.Tracker)}
	if err := s.restore(ctx, tmp); err != nil {
		return actor.Head{}, err
	}
	if err := integrity(ctx, tmp, m.Latest.Head.Schema); err != nil {
		return actor.Head{}, err
	}
	// A concurrent recreation cannot turn a read of a retired generation
	// into an export of the new actor.
	current, _, err := p.read(ctx, k)
	if err != nil {
		return actor.Head{}, err
	}
	if current.Deleted || current.Generation != m.Generation {
		return actor.Head{}, ErrFenced
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(path + suffix); !errors.Is(err, os.ErrNotExist) {
			return actor.Head{}, errors.New("unexpected SQLite sidecar at destination")
		}
	}
	if err := os.Link(tmp, path); err != nil {
		return actor.Head{}, err
	}
	return m.Latest.Head, nil
}

func integrity(ctx context.Context, path string, schema uint32) error {
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	u := url.URL{Scheme: "file", Path: abs, RawQuery: "mode=ro&immutable=1"}
	db, err := sql.Open("sqlite3", u.String())
	if err != nil {
		return err
	}
	defer db.Close()
	var version uint32
	if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version != schema {
		return fmt.Errorf("SQLite schema %d, expected %d", version, schema)
	}
	var result string
	if err := db.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&result); err != nil {
		return err
	}
	if result != "ok" {
		return fmt.Errorf("SQLite integrity check: %s", result)
	}
	return nil
}
