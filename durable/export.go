package durable

import (
	"context"
	"database/sql"
	"encoding/json/v2"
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
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

const retention = 7 * 24 * time.Hour

// Each compacted snapshot authenticates a bounded segment of the original
// publication chain. Crossing a snapshot costs one index GET, not a replay.
type snapshotLink struct {
	Source   reference `json:"source"`
	Previous reference `json:"previous"`
	Observed int64     `json:"observed_ns,omitzero"`
}

func indexKey(key string) string { return strings.TrimSuffix(key, ".ltx") + ".idx" }

func (p *Publisher) previous(ctx context.Context, k store.ActorKey, gen store.ID, r reference) (snapshotLink, error) {
	body, _, err := p.data.Get(ctx, indexKey(r.key(k, gen)))
	if err != nil {
		return snapshotLink{}, err
	}
	var link snapshotLink
	if digest(body) != r.ParentHash || json.Unmarshal(body, &link) != nil || !r.covers(link.Source) ||
		link.Previous.Batch >= r.Batch || !validSegment(link.Previous, link.Source, r.Epoch) ||
		(link.Observed != 0 && link.Observed < link.Source.Started) {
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
			confirmed, err := p.confirmedByLink(ctx, k, m.Generation, m, link)
			if err != nil {
				return manifest{}, err
			}
			if !at.Time.Before(confirmed) {
				break
			}
		}
		m.Latest, m.Snapshot = link.Source, link.Previous
	}
	if m.Format == manifestFormatV2 {
		// Walk v2 open journal + .seg chain to locate the target boundary.
		entries, err := p.collectV2Entries(ctx, k, m)
		if err != nil {
			return manifest{}, err
		}
		var chosen *journalEntry
		for i := len(entries) - 1; i >= 0; i-- {
			e := &entries[i]
			if at.TXID != 0 {
				if at.TXID >= e.Ref.Head.Pos.TXID {
					chosen = e
					break
				}
			} else {
				if e.Ref.Started == 0 {
					return manifest{}, errors.New("legacy batch has no publication time")
				}
				// A stored time is never earlier than Started, whichever host
				// recorded it, so no proof could select this batch. It may not
				// have one yet: the newest batch gets its time later.
				if at.Time.Before(time.Unix(0, e.Ref.Started)) {
					continue
				}
				confirmed, err := p.confirmedByEntry(ctx, k, m.Generation, *e)
				if err != nil {
					return manifest{}, err
				}
				if !at.Time.Before(confirmed) {
					chosen = e
					break
				}
			}
		}
		if chosen == nil {
			return manifest{}, errors.New("missing recovery boundary")
		}
		if at.TXID != 0 && chosen.Ref.Head.Pos.TXID != at.TXID {
			return manifest{}, errors.New("TXID is not a published batch boundary")
		}
		// By time, the batch may predate the window: it was still current then.
		if at.TXID != 0 && chosen.Ref != head && chosen.Ref.Started != 0 {
			confirmed, err := p.confirmedByEntry(ctx, k, m.Generation, *chosen)
			if err != nil {
				return manifest{}, err
			}
			if confirmed.Before(cutoff) {
				return manifest{}, errors.New("TXID precedes retained history")
			}
		}
		m.Latest = chosen.Ref
		// Trim open journal entries after chosen so validJournal() holds.
		if chosen.Ref.Batch <= m.Snapshot.Batch {
			m.Journal = nil
		} else if len(m.Journal) > 0 {
			kept := m.Journal[:0]
			for _, e := range m.Journal {
				if e.Ref.Batch <= chosen.Ref.Batch {
					kept = append(kept, e)
				}
			}
			if len(kept) == 0 {
				m.Journal = nil
			} else {
				m.Journal = kept
			}
		}
		if !m.valid() {
			return manifest{}, errors.New("inconsistent recovery segment")
		}
		return m, nil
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
	if missingStore(cfg.Store) {
		return actor.Head{}, errStoreRequired
	}
	ctx = telemetry.WithPurpose(ctx, "export")
	tel, err := telemetry.New(telemetry.Options(cfg.Observability))
	if err != nil {
		return actor.Head{}, err
	}
	data, err := cfg.Store.openStore()
	if err != nil {
		return actor.Head{}, err
	}
	data.SetTelemetry(tel)
	p := Publisher{data: data, tel: tel, prefix: cfg.Store.storePrefix(), restores: make(chan struct{}, 1), clockError: r2ClockError}
	return p.export(ctx, key, at, path, time.Now())
}

func (p *Publisher) collectV2Entries(ctx context.Context, k store.ActorKey, m manifest) ([]journalEntry, error) {
	needMin := m.Snapshot.Batch + 1
	var segs []decodedSegment
	walkSegs := m.Latest.Batch > m.Snapshot.Batch &&
		(len(m.Journal) == 0 || m.Journal[0].Ref.Batch > needMin)
	if walkSegs {
		for segPtr := m.PrevSeg; segPtr != nil; {
			seg, err := p.readSegment(ctx, k, m.Generation, *segPtr)
			if err != nil {
				return nil, err
			}
			segs = append(segs, seg)
			if seg.Index.MinBatch <= needMin {
				break
			}
			segPtr = seg.Index.PrevSeg
		}
	}
	var out []journalEntry
	for i := len(segs) - 1; i >= 0; i-- {
		for _, e := range segs[i].Index.Entries {
			if e.Ref.Batch >= m.Snapshot.Batch && e.Ref.Batch <= m.Latest.Batch {
				out = append(out, e)
			}
		}
	}
	for _, e := range m.Journal {
		if e.Ref.Batch >= m.Snapshot.Batch && e.Ref.Batch <= m.Latest.Batch {
			out = append(out, e)
		}
	}
	if len(out) == 0 || out[0].Ref.Batch > m.Snapshot.Batch {
		var snapEntry journalEntry
		if m.Snapshot.Batch == 1 {
			snapEntry = journalEntry{Ref: m.Snapshot}
		} else {
			link, err := p.previous(ctx, k, m.Generation, m.Snapshot)
			if err != nil {
				return nil, err
			}
			snapEntry = journalEntry{Ref: link.Source, Observed: link.Observed}
		}
		out = append([]journalEntry{snapEntry}, out...)
	}
	return out, nil
}

func (p *Publisher) confirmedByEntry(ctx context.Context, k store.ActorKey, gen store.ID, e journalEntry) (time.Time, error) {
	if e.Observed != 0 && e.Observed >= e.Ref.Started {
		return time.Unix(0, e.Observed).Add(p.clockError), nil
	}
	return p.confirmedBy(ctx, k, gen, e.Ref)
}

func (p *Publisher) confirmedByLink(ctx context.Context, k store.ActorKey, gen store.ID, m manifest, link snapshotLink) (time.Time, error) {
	if link.Observed != 0 && link.Observed >= link.Source.Started {
		return time.Unix(0, link.Observed).Add(p.clockError), nil
	}
	if m.Format == manifestFormatV2 {
		r := link.Source
		for _, e := range m.Journal {
			if e.Ref == r && e.Observed != 0 && e.Observed >= r.Started {
				return time.Unix(0, e.Observed).Add(p.clockError), nil
			}
		}
		for segPtr := m.PrevSeg; segPtr != nil && segPtr.MaxBatch >= r.Batch; {
			seg, err := p.readSegment(ctx, k, gen, *segPtr)
			if err != nil {
				if errors.Is(err, store.ErrNotFound) {
					break
				}
				return time.Time{}, err
			}
			for _, e := range seg.Index.Entries {
				if e.Ref == r && e.Observed != 0 && e.Observed >= r.Started {
					return time.Unix(0, e.Observed).Add(p.clockError), nil
				}
			}
			if seg.Index.MinBatch <= r.Batch {
				break
			}
			segPtr = seg.Index.PrevSeg
		}
	}
	return p.confirmedBy(ctx, k, gen, link.Source)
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
