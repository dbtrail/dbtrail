// Package mongostreamrun writes a MongoDB change stream into the index. It is
// what `bintrail-mongo stream` runs.
//
// EXPERIMENTAL (#3940).
//
// The changes and the position to resume from are written in ONE index
// transaction. A run that stops at any point, killed or cut off mid-COMMIT,
// leaves both or neither, so the next one neither loses a change nor writes one
// twice, and there is nothing to clean up at start.
package mongostreamrun

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/mongocapture"
	"github.com/dbtrail/dbtrail/internal/parser"
	"github.com/dbtrail/dbtrail/internal/query"
)

// Config is one capture.
type Config struct {
	IndexDSN   string
	SourceURI  string
	ServerID   uint32
	Filters    event.Filters
	BatchSize  int
	Checkpoint time.Duration
	Partitions int
	// Reset drops the saved position, records the loss that means, and starts
	// from now.
	Reset bool
	// OnIndexReady is called once the index tables exist, nil for nothing.
	OnIndexReady func()
	Logger       *slog.Logger
}

// Sizes of what is held in memory and sent at once, in bytes of JSON.
const (
	// flushBytes makes a batch full before it has BatchSize changes.
	flushBytes = 16 << 20
	// holdBytes and holdBatches are when a source transaction still arriving
	// is written in parts: until then its changes appear in the index together.
	holdBytes   = 128 << 20
	holdBatches = 50
	// packetRoom is kept free in an INSERT for all that is not the documents.
	packetRoom = 64 << 10
	// driverPacket is the longest one the MySQL driver sends, by default.
	driverPacket = 64 << 20
	// maxTokenLen is the longest token that fits gtid_set, a TEXT, with room
	// for the rest of the saved position. A token holds the document's _id.
	maxTokenLen = 50_000
)

// position is where a run resumes, as stream_state.gtid_set holds it.
type position struct {
	Token string `json:"resume_token,omitempty"` // Extended JSON
	// Scope is the collections the token was read with. A token is good only
	// for the same ones; with others the run resumes from the cluster time.
	Scope string `json:"scope"`
	// Partial: a source transaction was written up to here and not to its end.
	// Its other changes have the same cluster time, so only the token can
	// resume it.
	Partial bool `json:"partial,omitempty"`
}

type saved struct {
	position
	pos      uint64
	identity string
	events   int64
	skips    string
}

// Run captures until ctx is cancelled (nil) or something fails.
func Run(ctx context.Context, cfg Config) error {
	if indexer.WriteTimeout <= 0 {
		return fmt.Errorf("invalid --write-timeout %s: it must be more than zero", indexer.WriteTimeout)
	}
	if cfg.BatchSize <= 0 {
		return fmt.Errorf("invalid --batch-size %d: it must be more than zero", cfg.BatchSize)
	}
	if cfg.Checkpoint <= 0 {
		return fmt.Errorf("invalid --checkpoint %s: it must be more than zero", cfg.Checkpoint)
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	// A stop asked for while capture is still starting is a stop like any other
	// (#3977): nothing has been read yet. Only the canceled context is taken as
	// one, so a failure of its own is still reported.
	failed := func(err error) error {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			log.Info("stopped while starting")
			return nil
		}
		return err
	}

	db, err := config.Connect(cfg.IndexDSN)
	if err != nil {
		return fmt.Errorf("connect to the index: %w", err)
	}
	defer db.Close()
	if err := indexer.CreateIndexTables(ctx, db, cfg.Partitions, false, nil); err != nil {
		return failed(fmt.Errorf("create the index tables: %w", err))
	}
	if err := indexer.EnsureSchema(db); err != nil {
		return fmt.Errorf("update the index tables: %w", err)
	}
	if cfg.OnIndexReady != nil {
		cfg.OnIndexReady()
	}
	indexer.StartTypeIndexBuild(cfg.IndexDSN, func() (*sql.DB, error) { return config.Connect(cfg.IndexDSN) }, log, nil)

	src, err := mongocapture.Connect(ctx, mongocapture.Config{URI: cfg.SourceURI, Filters: cfg.Filters, Logger: log})
	if err != nil {
		return failed(err)
	}
	defer src.Close()

	r := &run{cfg: cfg, db: db, idx: indexer.New(db, cfg.BatchSize), log: log, identity: src.Identity}
	if err := db.QueryRowContext(ctx, "SELECT @@max_allowed_packet").Scan(&r.maxPacket); err != nil {
		return failed(fmt.Errorf("read the index's max_allowed_packet: %w", err))
	}
	r.maxPacket = min(r.maxPacket, driverPacket) - packetRoom
	// Claimed before the position is read: a write an earlier run still has on
	// its way either lands before this and is seen, or is refused.
	if err := r.claim(ctx); err != nil {
		return failed(err)
	}
	r.moves.ask = time.Now().Add(moveWait)
	start, err := r.resume(ctx)
	if err != nil {
		return failed(err)
	}
	if err := r.describe(ctx, src); err != nil {
		return failed(err)
	}

	st, err := src.Open(ctx, start)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return r.sourceFailed(err)
	}
	defer st.Close()
	r.at(st)
	// Saved before the first change arrives: a run stopped before it would
	// otherwise start the next one from that moment, and lose what came between.
	if err := r.flush(!r.whole); err != nil {
		return err
	}
	log.Info("reading the MongoDB change stream (experimental)", "source", src.Identity, "from", mongocapture.PositionText(r.pos))
	return r.loop(ctx, st)
}

type run struct {
	cfg       Config
	db        *sql.DB
	idx       *indexer.Indexer
	log       *slog.Logger
	identity  string
	owner     string
	maxPacket int
	skips     *parser.SkipCounters
	events    int64 // indexed since the index was created

	pending   []event.Event
	moves     moves
	ddl       []event.Event
	bytes     int
	token     bson.Raw // the position after everything in pending
	pos       uint64
	caughtUp  bool
	whole     bool // nothing after pos shares its cluster time
	lastFlush time.Time
}

func (r *run) loop(ctx context.Context, st *mongocapture.Stream) error {
	for {
		c, ok, err := st.Next(ctx)
		if err != nil {
			// What was read is whole changes up to r.token: worth keeping
			// whatever the reason for stopping. The transaction they belong to
			// may not have ended.
			if ferr := r.flush(!r.whole); ferr != nil {
				return errors.Join(ferr, err)
			}
			if ctx.Err() != nil {
				r.log.Info("stopped", "events_indexed", r.events, "position", mongocapture.PositionText(r.pos))
				return nil
			}
			if err := r.reopen(ctx, st, err); err != nil {
				return r.sourceFailed(err)
			}
			continue
		}
		if !ok {
			// MongoDB has nothing newer.
			r.at(st)
			r.caughtUp = true
			r.whole = r.whole || st.Whole()
			if len(r.pending)+len(r.moves.fixes)+len(r.ddl) > 0 || r.due() {
				if err := r.flush(!r.whole); err != nil {
					return err
				}
			}
			continue
		}
		// Before the change is added: a batch ends between two cluster times,
		// so a source transaction appears in the index at once.
		if c.Pos != r.pos && (r.full() || r.due()) {
			if err := r.flush(false); err != nil {
				return err
			}
		}
		if c.Event != nil && c.Parts != nil {
			keep, err := r.join(ctx, &c)
			if err != nil {
				return err
			}
			if !keep {
				c.Event = nil
			}
		}
		r.add(c)
		r.at(st)
		r.whole = false
		if r.bytes >= holdBytes || len(r.pending) >= holdBatches*r.cfg.BatchSize {
			if err := r.flush(true); err != nil {
				return err
			}
		}
	}
}

// The wait between two attempts to read again a MongoDB that does not answer.
const (
	firstWait = time.Second
	maxWait   = 15 * time.Second
)

// reopen waits for a MongoDB that went away and goes on where it was, however
// long that takes: a restart or an election needs nobody to start capture
// again. It returns nil when it is reading again or ctx is cancelled, and the
// error when waiting does not help.
func (r *run) reopen(ctx context.Context, st *mongocapture.Stream, err error) error {
	since := time.Now()
	for wait := firstWait; errors.Is(err, mongocapture.ErrAway); wait = min(2*wait, maxWait) {
		r.log.Warn("MongoDB is not answering; capture tries again and goes on where it was",
			"position", mongocapture.PositionText(r.pos), "retry_in", wait, "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		if err = st.Reopen(ctx); err == nil {
			r.log.Info("reading the MongoDB change stream again", "from", mongocapture.PositionText(r.pos),
				"after", time.Since(since).Round(time.Second))
			return nil
		}
		if ctx.Err() != nil {
			return nil
		}
	}
	return err
}

func (r *run) at(st *mongocapture.Stream) { r.token, r.pos = st.Position() }
func (r *run) full() bool                 { return len(r.pending) >= r.cfg.BatchSize || r.bytes >= flushBytes }
func (r *run) due() bool                  { return time.Since(r.lastFlush) >= r.cfg.Checkpoint }

func (r *run) add(c mongocapture.Change) {
	switch {
	case c.Skip != nil:
		r.skip(*c.Skip)
	case c.Event == nil:
	case c.Event.EventType == event.EventDDL:
		r.ddl = append(r.ddl, *c.Event)
	case c.Size > r.maxPacket: // it would stop capture for every collection
		r.skip(mongocapture.Skip{Reason: mongocapture.SkipNotStorable, Schema: c.Event.Schema, Table: c.Event.Table, Position: c.Pos})
	default:
		r.pending = append(r.pending, *c.Event)
		r.bytes += c.Size
		r.skips.RecordCaptured()
	}
}

func (r *run) skip(s mongocapture.Skip) {
	r.skips.RecordSkipAttributed(s.Reason, parser.SkipAttribution{
		File: mongocapture.PositionText(s.Position), Pos: s.Position, Schema: s.Schema, Table: s.Table,
	})
	args := []any{"reason", s.Reason, "collection", s.Schema + "." + s.Table, "position", mongocapture.PositionText(s.Position)}
	if s.Reason == mongocapture.SkipNoImages {
		args = append(args, "turn_on_with", mongocapture.EnableImages(s.Schema, s.Table))
	}
	r.log.Warn("change not captured", args...)
}

// errTakenOver: another run started on this index after this one.
var errTakenOver = errors.New("another capture started on this index, so this one stops; the other one continues from the last position saved")

func (r *run) claim(ctx context.Context) error {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Errorf("make a capture token: %w", err)
	}
	r.owner = hex.EncodeToString(b[:])
	ctx, cancel := context.WithTimeout(ctx, indexer.WriteTimeout)
	defer cancel()
	if _, err := r.db.ExecContext(ctx, `INSERT INTO capture_owner (id, owner, claimed_at) VALUES (1, ?, UTC_TIMESTAMP(6))
		ON DUPLICATE KEY UPDATE owner = VALUES(owner), claimed_at = VALUES(claimed_at)`, r.owner); err != nil {
		return fmt.Errorf("claim the capture: %w", err)
	}
	return nil
}

// flush writes everything pending and the position after it, or nothing.
func (r *run) flush(partial bool) (err error) {
	txn, err := r.idx.Begin()
	if err != nil {
		return err
	}
	defer func() {
		if rerr := txn.Rollback(); rerr != nil && err == nil { // no-op once committed
			err = rerr
		}
	}()
	if err := r.checkOwner(txn); err != nil {
		return err
	}
	for rest := r.pending; len(rest) > 0; {
		n, size := 1, eventSize(&rest[0])
		for limit := min(flushBytes, r.maxPacket/2); n < len(rest) && n < r.cfg.BatchSize; n++ {
			if size += eventSize(&rest[n]); size > limit {
				break
			}
		}
		if _, err := txn.InsertBatch(rest[:n]); err != nil {
			return err
		}
		rest = rest[n:]
	}
	for _, f := range r.moves.fixes {
		if err := f.write(txn); err != nil {
			return err
		}
	}
	for _, ev := range r.ddl {
		if err := txn.InsertSchemaChange(ev, nil); err != nil {
			return err
		}
	}
	if err := r.savePosition(txn, partial); err != nil {
		return err
	}
	if err := txn.Commit(); err != nil {
		return err
	}
	r.events += int64(len(r.pending))
	r.pending, r.ddl, r.bytes, r.caughtUp = r.pending[:0], nil, 0, false
	r.moves.fixes = nil
	r.lastFlush = time.Now()
	return nil
}

func eventSize(ev *event.Event) int {
	n := 0
	for _, row := range []map[string]any{ev.RowBefore, ev.RowAfter} {
		for k, v := range row {
			b, _ := v.(json.RawMessage)
			n += len(k) + len(b)
		}
	}
	return n
}

// checkOwner holds the owner row to the COMMIT, so a run that claims it waits
// and then reads the position this one wrote.
func (r *run) checkOwner(txn *indexer.Txn) error {
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	var owner string
	err := txn.QueryRowContext(ctx, `SELECT owner FROM capture_owner WHERE id = 1 FOR UPDATE`).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) || err == nil && owner != r.owner {
		return errTakenOver
	}
	if err != nil {
		return fmt.Errorf("read which capture holds the index: %w", err)
	}
	return nil
}

func (r *run) savePosition(txn *indexer.Txn, partial bool) error {
	p := position{Scope: r.scope(), Partial: partial}
	if r.token != nil {
		b, err := bson.MarshalExtJSON(r.token, true, false)
		if err != nil {
			return fmt.Errorf("write the resume token: %w", err)
		}
		if len(b) <= maxTokenLen {
			p.Token = string(b)
		} else if partial {
			return fmt.Errorf("a transaction too large to write at once has an _id of over %d bytes, and capture cannot save its position inside it", maxTokenLen)
		}
	}
	text, err := json.Marshal(p)
	if err != nil {
		return err
	}
	skips, err := r.skips.Snapshot()
	if err != nil {
		return fmt.Errorf("write the skipped changes: %w", err)
	}
	var last any
	for _, evs := range [][]event.Event{r.pending, r.ddl} {
		if n := len(evs); n > 0 && (last == nil || evs[n-1].Timestamp.After(last.(time.Time))) {
			last = evs[n-1].Timestamp
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	_, err = txn.ExecContext(ctx, `INSERT INTO stream_state
		(id, mode, flavor, binlog_file, binlog_position, gtid_set, events_indexed, last_event_time,
		 last_checkpoint, server_id, source_identity, capture_skips, caught_up_at)
		VALUES (1, 'gtid', ?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(), ?, ?, ?, IF(?, UTC_TIMESTAMP(6), NULL))
		ON DUPLICATE KEY UPDATE
			flavor = VALUES(flavor), binlog_file = VALUES(binlog_file), binlog_position = VALUES(binlog_position),
			gtid_set = VALUES(gtid_set), events_indexed = VALUES(events_indexed),
			last_event_time = COALESCE(VALUES(last_event_time), last_event_time),
			last_checkpoint = VALUES(last_checkpoint), server_id = VALUES(server_id),
			source_identity = VALUES(source_identity), capture_skips = VALUES(capture_skips),
			caught_up_at = COALESCE(VALUES(caught_up_at), caught_up_at)`,
		query.FlavorMongoDB, mongocapture.PositionText(r.pos), r.pos, string(text), r.events+int64(len(r.pending)), last,
		r.cfg.ServerID, sql.NullString{String: r.identity, Valid: r.identity != ""}, skips, r.caughtUp)
	if err != nil {
		return fmt.Errorf("save the position: %w", err)
	}
	return nil
}

func (r *run) scope() string { return mongocapture.ScopeText(&r.cfg.Filters) }

// resume decides where to start, from what an earlier run saved.
func (r *run) resume(ctx context.Context) (mongocapture.Start, error) {
	r.skips, r.whole = parser.NewSkipCounters(r.log), true
	s, err := r.load(ctx)
	if err != nil || s == nil {
		return mongocapture.Start{}, err
	}
	r.events = s.events
	if err := r.skips.SeedPreserving(s.skips); err != nil {
		r.log.Error("the record of changes skipped by earlier runs cannot be read; status says so", "error", err)
	}
	if s.pos == 0 {
		return mongocapture.Start{}, nil
	}
	r.pos = s.pos
	if r.cfg.Reset {
		r.log.Warn("--reset: the saved position is dropped and capture starts from now", "dropped", mongocapture.PositionText(s.pos))
		return mongocapture.Start{}, r.recordLoss("capture was started with --reset: the changes after " + mongocapture.PositionText(s.pos) + " and up to that start were not read")
	}
	if s.identity != "" && r.identity != "" && s.identity != r.identity {
		return mongocapture.Start{}, fmt.Errorf("this index holds the changes of %s and --source-uri is %s. "+
			"Use another index database for it, or --reset to start from now in this one", s.identity, r.identity)
	}
	if s.Token != "" && s.Scope == r.scope() {
		var token bson.Raw
		if err := bson.UnmarshalExtJSON([]byte(s.Token), true, &token); err != nil {
			return mongocapture.Start{}, fmt.Errorf("read the saved resume token: %w", err)
		}
		r.whole = !s.Partial
		// pos is only for what is shown and compared until the next change.
		return mongocapture.Start{Token: token, After: s.pos}, nil
	}
	if s.Partial {
		return mongocapture.Start{}, fmt.Errorf("the last run stopped inside a large transaction, and --schemas or --tables changed since. "+
			"Start once with the earlier ones (%s), and change them after", s.Scope)
	}
	r.log.Info("--schemas or --tables changed: resuming from the cluster time", "before", s.Scope, "now", r.scope())
	return mongocapture.Start{After: s.pos}, nil
}

func (r *run) load(ctx context.Context) (*saved, error) {
	var (
		s                   saved
		flavor              string
		text, ident, ledger sql.NullString
	)
	err := r.db.QueryRowContext(ctx, `SELECT flavor, binlog_position, gtid_set, source_identity, events_indexed, capture_skips
		FROM stream_state WHERE id = 1`).Scan(&flavor, &s.pos, &text, &ident, &s.events, &ledger)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the saved position: %w", err)
	}
	if flavor != query.FlavorMongoDB {
		return nil, fmt.Errorf("this index already holds the changes of a %s source; give MongoDB an index database of its own", flavor)
	}
	s.identity, s.skips = ident.String, ledger.String
	if s.pos != 0 {
		if err := json.Unmarshal([]byte(text.String), &s.position); err != nil {
			return nil, fmt.Errorf("read the saved position: %w", err)
		}
	}
	return &s, nil
}

// sourceFailed records a lost position before the error is returned, so status
// shows it after this process is gone.
func (r *run) sourceFailed(err error) error {
	if !errors.Is(err, mongocapture.ErrHistoryLost) {
		return err
	}
	if lerr := r.recordLoss(err.Error()); lerr != nil {
		r.log.Error("the loss could not be recorded, so status will not show it", "error", lerr)
	}
	return fmt.Errorf("%w. The changes since %s are lost. Start again with --reset to capture from now, "+
		"and give the oplog a longer window if capture can be down that long", err, mongocapture.PositionText(r.pos))
}

func (r *run) recordLoss(detail string) (err error) {
	txn, err := r.idx.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = txn.Rollback() }()
	if err := r.checkOwner(txn); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	if _, err := txn.ExecContext(ctx, `UPDATE stream_state SET `+indexer.GapLostFromSQL+`,
		gap_lost_at = UTC_TIMESTAMP(), gap_lost_detail = ?, gap_acked_at = NULL, caught_up_at = NULL WHERE id = 1`, detail); err != nil {
		return fmt.Errorf("record the lost changes: %w", err)
	}
	return txn.Commit()
}

// describe logs what will be captured and what in it cannot be.
func (r *run) describe(ctx context.Context, src *mongocapture.Source) error {
	colls, err := src.Collections(ctx)
	if err != nil {
		return err
	}
	folded := map[string]string{}
	for _, c := range colls {
		name := c.DB + "." + c.Name
		if !c.Images {
			r.log.Warn("this collection's updates and deletes will not be captured until its images are turned on",
				"collection", name, "turn_on_with", mongocapture.EnableImages(c.DB, c.Name))
		}
		if other, ok := folded[strings.ToLower(name)]; ok {
			r.log.Warn("two collections differ only in upper and lower case; the index does not tell them apart, so a query for one returns both",
				"one", other, "other", name)
		}
		folded[strings.ToLower(name)] = name
	}
	if len(colls) == 0 {
		r.log.Warn("no collection matches --schemas and --tables yet; capture waits for one")
	}
	return nil
}
