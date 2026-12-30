// Package pgstreamrun is the PostgreSQL streaming CONSUMER: it drives the
// internal/pgcapture capturer (the producer) into the shared indexer, persisting a
// durable LSN checkpoint to stream_state. It is the PostgreSQL analog of
// internal/streamrun, deliberately a SEPARATE package — the go-mysql GTID/position
// types and binlog gap detection in streamrun do not parameterize. It reuses the
// source-agnostic core: event.Event, indexer.Indexer, and the batch→flush→checkpoint
// loop shape.
//
// #534 (the consumer); closes #530's end-to-end acceptance (a live PG change stream
// indexed into binlog_events via the existing indexer).
package pgstreamrun

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/parser"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
	"github.com/dbtrail/dbtrail/internal/streamrun"
)

// pgFlavor is the stream_state.flavor value for a PostgreSQL source. The checkpoint
// rides the existing gtid-mode columns (the cursor is a single monotonic LSN, like a
// GTID set, advanced only at commit boundaries) — mode='gtid' needs no shared-schema
// change; flavor='postgres' is what actually distinguishes a PG checkpoint.
const pgFlavor = "postgres"

// defaultEventBuffer is the size of the channel between the capturer and the loop.
const defaultEventBuffer = 1000

// healthPollInterval is how often the loop polls the source for a health snapshot
// (slot WAL-retention + REPLICA IDENTITY coverage) to persist for the console (#599).
// Slot health changes slowly, so 30s keeps the catalog read cheap; the console's
// staleness indicator degrades a snapshot older than a few intervals (a dead daemon
// must not read as healthy). healthPollTimeout bounds one probe so a hung source can
// only briefly pause event draining (the poll runs inline in the loop's select).
const healthPollTimeout = 5 * time.Second

// A variable so a test against a real source need not wait half a minute for
// a reading. It is also how often capture can find itself caught up
// (caughtup.go), and the readers of that stamp are sized for 30 s.
var healthPollInterval = 30 * time.Second

// Config binds everything One needs.
type Config struct {
	IndexDSN    string // the index MySQL database (same store as a MySQL source)
	ReplDSN     string // PostgreSQL replication connection (must carry replication=database)
	QueryDSN    string // PostgreSQL normal connection (catalog PK lookup + slot/publication checks)
	SlotName    string
	Publication string
	ServerID    uint32 // identifier recorded in stream_state (server_id is NOT NULL)
	StartLSN    uint64 // explicit start LSN; ignored once a checkpoint exists; 0 = let the slot's ConsistentPoint decide on first run
	Schemas     string // comma-separated schema filter (empty = all)
	Tables      string // comma-separated table filter (empty = all)
	BatchSize   int
	Partitions  int           // binlog_events partitions for the one-time bootstrap (0 → 48)
	Checkpoint  time.Duration // checkpoint interval (0 → 5s)
	Logger      *slog.Logger
	// Hooks, when non-nil, lets a supervisor observe this stream's liveness —
	// a console-started PG stream flips pending→running once rows index or the
	// checkpoint ticker fires. Mirrors streamrun.Hooks MINUS OnGapAutoAdvance: a
	// lost PG slot is fatal (One returns it; the supervisor reconnects), not a
	// continue-after-loss.
	Hooks *Hooks
	// MetricsAddr, when set, serves this process's Prometheus metrics at
	// that address under /metrics, for as long as One runs (#2762). Empty
	// under `bintrail-console watch`, which serves one address for all its
	// captures.
	MetricsAddr string
	// MetricsSource is the "source" label of this capture's metrics: the
	// registry entry's ID under a supervisor. Empty = the slot's name.
	MetricsSource string
}

// Hooks are liveness callbacks a supervisor attaches to one PG stream. All are
// optional and invoked synchronously from the stream loop — keep them fast.
type Hooks struct {
	// OnCheckpoint fires after each successful checkpoint tick, INCLUDING an
	// idle source with nothing committed (the ticker fires regardless) — the
	// "attached and healthy" signal that flips a supervised job pending→running
	// even before the first row.
	OnCheckpoint func()
	// OnIndexed fires after a batch flush that wrote rows.
	OnIndexed func(n int64)
	// OnSourceConnected fires once per run, when replication has started on
	// the slot (#1606). Unlike OnCheckpoint, which the ticker fires even
	// before the capturer connects, it means the source was reached.
	OnSourceConnected func()
	// OnPhase and OnPhaseDetail report a long startup step, as in
	// streamrun.Hooks: the creation of the replication slot, which lasts until
	// the write transactions open on the source have ended (#3178).
	OnPhase       func(string)
	OnPhaseDetail func(string)
}

// phaseHooks are the capturer's OnPhase and OnPhaseDetail; nil when unset.
func phaseHooks(h *Hooks) (phase, detail func(string)) {
	if h == nil {
		return nil, nil
	}
	return h.OnPhase, h.OnPhaseDetail
}

// hooksAfterStart returns the hooks the stream loop uses, whose OnCheckpoint
// stays silent until started is called. The loop's ticker runs from before the
// capturer connects, and a supervisor reads that tick as a capture that is up:
// during a slot creation that lasts minutes it would show the server as
// running, wipe the phase saying what capture waits for, and keep the
// capture_stopped alert from firing (#3178).
func hooksAfterStart(h *Hooks) (loop *Hooks, started func()) {
	if h == nil || h.OnCheckpoint == nil {
		return h, func() {}
	}
	var on atomic.Bool
	gated := *h
	gated.OnCheckpoint = func() {
		if on.Load() {
			h.OnCheckpoint()
		}
	}
	return &gated, func() { on.Store(true) }
}

// sourceConnectedHook adapts Hooks.OnSourceConnected to the capturer's
// OnStarted callback; nil when unset.
func sourceConnectedHook(h *Hooks) func() {
	if h == nil {
		return nil
	}
	return h.OnSourceConnected
}

// startedHook is the capturer's OnStarted: replication has started on the
// slot. It writes the capture's row (saveStartedPG) and calls the hook the
// caller gave, if any. A capture that lost its lock by then does not write the
// row (lostCaptureLock).
func startedHook(ctx context.Context, db *sql.DB, serverID uint32, skips *parser.SkipCounters, h *Hooks, logger *slog.Logger) func() {
	connected := sourceConnectedHook(h)
	return func() {
		if !lostCaptureLock(ctx) {
			saveStartedPG(db, serverID, skips, logger)
		}
		if connected != nil {
			connected()
		}
	}
}

// saveStartedPG writes the capture's stream_state row as soon as replication
// starts, before the first commit: a capture of a quiet source saves no
// checkpoint until a transaction ends (lastCommitLSN 0), and a reader of the
// row (the copy's tails, the PostgreSQL port) cannot tell "no row" from a
// capture that never wrote one. It carries the capture-skip ledger, empty or
// not, and changes nothing about where a run resumes:
//
//   - a new row is the one saveSourceHealth seeds: the NOT NULL columns, no
//     position (binlog_position 0), which loadStreamStatePG reads as a first
//     run, the same as no row;
//   - an existing row keeps everything it holds (position, gtid_set,
//     pg_capture_from_lsn, the ledger), and only gets the ledger where it has
//     none.
//
// Best-effort, as saveSourceHealth: a failed write is logged and the stream
// goes on; the first checkpoint writes the row in any case.
func saveStartedPG(db *sql.DB, serverID uint32, skips *parser.SkipCounters, logger *slog.Logger) {
	ledger, err := skips.Snapshot()
	if err != nil {
		logger.Warn("pgstreamrun: could not serialize the capture-skip counters for the capture's first row; it is written at the first checkpoint", "error", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	_, err = db.ExecContext(ctx, `
		INSERT INTO stream_state (id, mode, flavor, server_id, last_checkpoint, capture_skips)
		VALUES (1, 'gtid', ?, ?, UTC_TIMESTAMP(), ?)
		ON DUPLICATE KEY UPDATE
			capture_skips = COALESCE(capture_skips, VALUES(capture_skips))`,
		pgFlavor, serverID, ledger)
	if err != nil {
		logger.Warn("pgstreamrun: could not write the capture's row when replication started; readers of the copy see no capture state until the first checkpoint",
			"error", err)
	}
}

// pgStreamState mirrors the streamrun checkpoint row, scoped to what a PG source
// needs. The live cursor (last committed LSN) is tracked in the loop, NOT here — this
// holds the loaded resume point and the running counters.
type pgStreamState struct {
	lsn uint64 // resume LSN (loaded from the checkpoint; 0 on first run)
	// owner is this run's capture owner token (claimCaptureOwner); every
	// save names it. Empty only for a loop driven without One (tests).
	owner         string
	eventsIndexed int64
	lastEventTime sql.NullTime
	serverID      uint32
	// slotName names the replication slot in the warnings about the WAL
	// it holds (slotWALWarner).
	slotName string
	// resumed is set when lsn is a checkpoint this index saved, so it is
	// durable and may be saved again before this run commits anything (a
	// flag LSN on a first run is not).
	resumed bool
	// resendLSN is, on a resumed run until the first commit arrives, the
	// saved position this run started from: the commit LSN of the last
	// transaction the index holds whole (a position is saved only after the
	// rows of every transaction up to it are committed to the index).
	// PostgreSQL sends that transaction again: a resumed slot decodes every
	// transaction whose commit record starts at or after the requested
	// start (SnapBuildXactNeedsSkip skips only commits before it), and the
	// position is that commit's own start. Its rows and TRUNCATE markers
	// that the index holds are not indexed a second time; those of a table
	// capture did not take then (the filter widened since) are indexed now
	// (resendHeldRow). 0 otherwise, and 0 when the index records no event
	// for the position (resendFloor): it then gets the duplicate, as before,
	// rather than risk a drop. A slot that is already past the position does
	// not send it again; the first commit then is a later one, and clears
	// this before anything was dropped.
	resendLSN uint64
	// resendFloor is the event the save of resendLSN recorded
	// (pg_checkpoint_event_id), computed with that transaction whole in the
	// index: what the index holds of it is at or below this event, and the
	// rows of it above were written again after (a partial re-delivery, which
	// the start removes: deleteEventsPastCheckpointPG).
	resendFloor uint64
	// sentThrough is the newest walsender position (EventSentThrough, #2746)
	// below which every commit is in the index; saved with each checkpoint
	// in pg_sent_through_lsn. A resumed run starts from the saved one
	// (#3599); 0 until a first run has received one.
	sentThrough uint64
	// firstRunAcked is how far a run with no position to save acknowledged
	// its slot, recorded in pg_slot_acked_lsn (firstRunSave, #3599); 0 until
	// it has.
	firstRunAcked uint64
	// captureFrom is where this capture started reading its source from
	// (pgcapture.Capturer.StartedFrom), on a first run only; 0 on a resume,
	// where the index already holds it, and when it is not known. A first
	// run's checkpoints write it into pg_capture_from_lsn; a resume's leave
	// that column as it is (#2843).
	captureFrom uint64
	// caughtUpAt is the newest moment at which the capture is known to have
	// held everything the source had (caughtup.go), not yet saved; zero when
	// there is none. The next successful checkpoint stamps it into
	// caught_up_at and clears it.
	caughtUpAt time.Time
	// caughtUpSourceAt is the source's own clock for caughtUpAt's moment
	// (pgcapture.QueryFlushed), stamped with it into
	// pg_caught_up_source_at; zero when the source gave none.
	caughtUpSourceAt time.Time
	// checkpointEvent is the newest event at or before the commit LSN the
	// next save writes (newestEventThrough), and stampEvent says that save
	// writes it into pg_checkpoint_event_id (0: none, written as NULL). Set
	// only when a transaction ended since the last save: then everything at
	// or before that LSN is a transaction delivered whole. A save with none
	// ended leaves the column as it is, so rows of a transaction delivered
	// again after a restart stay above it until that delivery is whole.
	checkpointEvent uint64
	stampEvent      bool
	// skips is the capture-skip ledger (the MySQL path's #1034 counters): the
	// capturer records each change it drops (a table whose primary key is
	// DEFERRABLE, or whose replica identity leaves the primary key out; in an
	// index written by an earlier version, every table that was not at REPLICA
	// IDENTITY FULL) and every checkpoint persists it to stream_state.capture_skips, so
	// `status` reports degraded capture and names the table. Seeded from the
	// persisted document at start. nil writes NULL, which the save keeps as
	// whatever is there.
	skips *parser.SkipCounters
	// metrics is where the loop publishes its Prometheus metrics (#2762);
	// nil publishes none (metrics.go).
	metrics *pgMetrics
}

// One runs a complete PostgreSQL replication stream until ctx is cancelled. It
// returns nil on graceful shutdown and a non-nil error on a fatal failure (so a
// supervisor reconnects).
func One(ctx context.Context, cfg Config) error {
	if cfg.IndexDSN == "" || cfg.ReplDSN == "" || cfg.QueryDSN == "" || cfg.SlotName == "" || cfg.Publication == "" {
		return fmt.Errorf("pgstreamrun: One requires IndexDSN, ReplDSN, QueryDSN, SlotName, and Publication")
	}
	// A non-positive --write-timeout would make every index write's
	// context.WithTimeout fire immediately (#959).
	if indexer.WriteTimeout <= 0 {
		return fmt.Errorf("pgstreamrun: invalid --write-timeout %s: must be a positive duration", indexer.WriteTimeout)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	partitions := cfg.Partitions
	if partitions <= 0 {
		partitions = 48
	}
	checkpointInterval := cfg.Checkpoint
	if checkpointInterval <= 0 {
		checkpointInterval = 5 * time.Second
	}

	// Before any connection: an address that cannot be opened fails the
	// command at once, and a capture still starting (or waiting for its
	// index) already answers a scrape.
	if cfg.MetricsAddr != "" {
		_, stopMetrics, err := startMetricsServer(cfg.MetricsAddr, logger)
		if err != nil {
			return fmt.Errorf("pgstreamrun: %w", err)
		}
		defer stopMetrics()
	}
	// Here and not where the loop starts, so the series exist (at zero) for
	// a scrape during everything below.
	metrics := newPGMetrics(metricsSource(cfg))

	indexDB, err := config.Connect(cfg.IndexDSN)
	if err != nil {
		return fmt.Errorf("pgstreamrun: connect index database: %w", err)
	}
	defer indexDB.Close()

	// Bootstrap (idempotent) then migrate: CreateIndexTables handles a fresh index DB
	// (EnsureSchema alone fails on one), EnsureSchema adds any columns on an existing
	// one.
	if err := indexer.CreateIndexTables(ctx, indexDB, partitions, false, nil); err != nil {
		return fmt.Errorf("pgstreamrun: bootstrap index schema: %w", err)
	}
	if err := indexer.EnsureSchema(indexDB); err != nil {
		return fmt.Errorf("pgstreamrun: migrate index schema: %w", err)
	}
	// In the background, online, once per process, on its own pool: see
	// indexer.StartTypeIndexBuild.
	indexer.StartTypeIndexBuild(cfg.IndexDSN, func() (*sql.DB, error) {
		return config.Connect(cfg.IndexDSN)
	}, logger, nil)

	// Claimed before the saved position is read: a save an earlier run sent
	// and that lands after this changes nothing, so what is read next stays
	// the position until this run saves (capture_owner.go). Not by a run that
	// already lost its lock, which would take the capture from the run that
	// holds it.
	if lostCaptureLock(ctx) {
		return streamrun.ErrStopWithoutFlush
	}
	// A start cleanup of another run may hold the claim back for long; the
	// console says so meanwhile (the phase MySQL capture shows for an
	// earlier run's writes), instead of a lock wait error.
	claimPhase, _ := phaseHooks(cfg.Hooks)
	owner, err := claimCaptureOwnerWaiting(ctx, indexDB, func(on bool) {
		if on {
			logger.Info("pgstreamrun: waiting for another capture run's start cleanup on the index to finish before taking over the capture")
		}
		if claimPhase != nil {
			if on {
				claimPhase(streamrun.PhaseResumeCleanupWaiting)
			} else {
				claimPhase("")
			}
		}
	})
	if err != nil {
		return err
	}
	if beforeWrite != nil {
		beforeWrite("claimed")
	}

	saved, err := loadStreamStatePG(indexDB)
	if err != nil {
		return err
	}
	startLSN := resolveStartLSN(saved, cfg.StartLSN, logger)

	state := newRunState(cfg, startLSN, saved, metrics, owner)

	// What the index holds past the position this run starts from is about
	// to arrive again (deleteEventsPastCheckpointPG). Before the capturer
	// exists: nothing new is indexed while this runs. Fenced by the owner: a
	// run that took over meanwhile ends this one here, with
	// errCaptureOwnerChanged as from a refused save, and nothing removed.
	if saved != nil {
		n, floor, err := deleteEventsPastCheckpointPG(ctx, indexDB, owner, startLSN)
		if err != nil {
			return err
		}
		if floor != 0 {
			state.resendLSN, state.resendFloor = startLSN, floor
		} else {
			logger.Info("pgstreamrun: the index records no event for the saved position, so the transaction there, which the source sends again, is indexed again too",
				"resume_lsn", pglogrepl.LSN(startLSN).String())
		}
		if n > 0 {
			logger.Info("pgstreamrun: removed the changes indexed past the saved position; the source sends them again from there",
				"rows_removed", n, "resume_lsn", pglogrepl.LSN(startLSN).String())
		}
	}

	// The capture-skip ledger, as the MySQL capture keeps it (streamrun): seeded
	// from what the previous run persisted, so a restart never zeroes the
	// degraded verdict `status` shows. A document that does not parse is not
	// replaced by fresh counters: SeedPreserving records that fact under
	// unreadable_previous_ledger, so the next checkpoint does not write a clean
	// "{}" over possible evidence of loss. Never a reason not to start.
	skips := parser.NewSkipCounters(logger)
	if raw, err := loadCaptureSkipsPG(indexDB); err != nil {
		logger.Warn("pgstreamrun: could not load the persisted capture-skip counters; starting from zero", "error", err)
	} else if err := skips.SeedPreserving(raw); err != nil {
		logger.Error("pgstreamrun: could not parse the persisted capture-skip counters; the previous ledger may have recorded permanent loss, so that is kept under reason unreadable_previous_ledger", "error", err)
	}
	state.skips = skips

	onPhase, onPhaseDetail := phaseHooks(cfg.Hooks)
	loopHooks, markStarted := hooksAfterStart(cfg.Hooks)
	onStarted := startedHook(ctx, indexDB, state.serverID, skips, cfg.Hooks, logger)
	// A position given on the command line for a first run says where to
	// start on its own: the slot is not compared with an earlier run's.
	var onAttached func(uint64, bool) error
	var savedLSN uint64
	if saved != nil {
		// The slot is acknowledged up to the saved sent position too, once
		// nothing of the capture's own is in flight (checkpoint, #3599). Up
		// to there it is the same slot: no transaction of the publication
		// commits between the saved commit and that position.
		savedLSN = max(saved.lsn, saved.sentThrough)
	}
	if saved != nil || cfg.StartLSN == 0 {
		onAttached = func(from uint64, created bool) error {
			// The row first, as a reader must never see it without its ledger.
			if !lostCaptureLock(ctx) {
				saveStartedPG(indexDB, cfg.ServerID, skips, logger)
			}
			return recordAttached(ctx, indexDB, owner, cfg.ServerID, cfg.SlotName, savedLSN, from, created, logger)
		}
	}
	cap := pgcapture.New(pgcapture.Config{
		ReplDSN:            cfg.ReplDSN,
		QueryDSN:           cfg.QueryDSN,
		SlotName:           cfg.SlotName,
		Publication:        cfg.Publication,
		Filters:            cliutil.BuildIndexFilters(cfg.Schemas, cfg.Tables),
		StartLSN:           pglogrepl.LSN(startLSN),
		ExpectExistingSlot: saved != nil, // resuming → the slot must still exist + be valid
		OnStarted:          func() { onStarted(); markStarted() },
		OnAttached:         onAttached,
		OnPhase:            onPhase,
		OnPhaseDetail:      onPhaseDetail,
		Logger:             logger,
		// The shapes the index holds (#2441), loaded by the capturer once it
		// knows where the slot resends from. If they cannot be read, the
		// capturer captures rows without detecting schema changes for that
		// run and says so at ERROR level; it never stops capture.
		LoadKnownShapes: func(from uint64) (pgcapture.KnownState, error) { return loadKnownState(indexDB, from) },
		LastChange:      lastIndexedChange(indexDB),
		Skips:           skips,
	})
	idx := indexer.New(indexDB, cfg.BatchSize)

	// Bridge loop-exit and capturer-exit (mirrors streamrun.One). The capturer's
	// Run does NOT close the events channel (its contract), so the wrapper goroutine
	// closes it when Run returns: a capturer that dies on its own (slot lost
	// mid-stream, decode desync, network drop) then makes streamLoopPG drain the
	// remaining events and exit on the close, where One reads the real error and
	// returns it for the supervisor to reconnect — instead of hanging forever on a
	// never-closed channel under a never-cancelled parent ctx. The explicit cancel()
	// after the loop covers the other direction: if streamLoopPG returns first, it
	// unblocks the capturer's emit/receive so it can return.
	//
	// lockCtx keeps the caller's context: the cancel below is not a lost lock,
	// and once it has run, ctx no longer reports one that came after it.
	lockCtx := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	events := make(chan event.Event, defaultEventBuffer)
	captureErr := make(chan error, 1)
	go func() {
		defer close(events)
		captureErr <- cap.Run(ctx, events)
	}()

	// The health probe reads slot/RI state on its own short-lived catalog connection
	// (connect-per-poll), independent of the capturer's replication and query conns.
	probe := func(c context.Context) (pgcapture.HealthSnapshot, error) {
		return pgcapture.ProbeHealth(c, cfg.QueryDSN, cfg.SlotName, cfg.Publication, cliutil.BuildIndexFilters(cfg.Schemas, cfg.Tables))
	}
	loopErr := streamLoopPG(ctx, events, idx, indexDB, cap, checkpointInterval, probe, healthPollInterval, state, logger, loopHooks)
	cancel() // loop exited first → unblock the capturer's emit/receive so it returns

	// Run returns nil on ctx-cancel; only a real capture error matters.
	capErr := <-captureErr
	if loopErr != nil {
		reportCaptureFailure(logger, loopErr, capErr)
		return loopErr
	}
	if capErr != nil && !errors.Is(capErr, context.Canceled) {
		// A lost/missing slot on resume means WAL behind the checkpoint is gone for
		// good. Durably record the permanent loss (best-effort, layered on an already
		// fatal error) so index-only `status` shows the loud badge even after we exit —
		// otherwise the only trace is this one log line. Reuses the gap_lost_* columns.
		if errors.Is(capErr, pgcapture.ErrSlotLost) || errors.Is(capErr, pgcapture.ErrSlotMissingOnResume) {
			recordSlotLoss(lockCtx, indexDB, cfg.ServerID, capErr.Error(), logger)
		}
		return capErr
	}
	logger.Info("pgstreamrun: stopped", "events_indexed", state.eventsIndexed,
		"last_lsn", pglogrepl.LSN(state.lsn))
	return nil
}

// newRunState is the state One's loop starts from: the position, and what a
// resumed run keeps of the saved one.
func newRunState(cfg Config, startLSN uint64, saved *pgStreamState, metrics *pgMetrics, owner string) *pgStreamState {
	state := &pgStreamState{lsn: startLSN, serverID: cfg.ServerID, slotName: cfg.SlotName, metrics: metrics, owner: owner}
	if saved != nil {
		state.eventsIndexed = saved.eventsIndexed
		// Kept so a checkpoint saved before this run's first commit (#2746:
		// a quiet database) does not clear the newest change's time.
		state.lastEventTime = saved.lastEventTime
		// Still true after the start's cleanup, which removes only rows of
		// transactions that commit past the saved position, none of them
		// below this one. Kept so this run's first save does not write 0 over
		// the position the slot may already stand at (#3599): a restart
		// before the next keepalive would then read that slot as replaced.
		state.sentThrough = saved.sentThrough
		state.resumed = true
	}
	return state
}

// reportCaptureFailure logs a failure of the capture itself when the loop
// ended with an error of its own, which is what One returns: a slot lost just
// as the lock went would otherwise be written nowhere. The key is the MySQL
// stream's (stream_error, consoleapp.runMainStreamHoldingLock).
func reportCaptureFailure(logger *slog.Logger, loopErr, capErr error) {
	if capErr == nil || errors.Is(capErr, context.Canceled) || errors.Is(capErr, streamrun.ErrStopWithoutFlush) {
		return
	}
	logger.Error("pgstreamrun: the capture failed on its own while the stream was stopping", "error", loopErr, "stream_error", capErr)
}

// lostCaptureLock reports whether ctx was cancelled because this process lost
// its capture lock (streamrun.ErrStopWithoutFlush, the cause the supervisor
// gives every source). From then on another process may be capturing into the
// same index, so this one writes nothing more to it and acknowledges nothing
// to the slot. Nothing is lost: what was not saved is sent again to whoever
// captures next. A batch that was already in flight is removed by that run's
// start when it reached the index first (deleteEventsPastCheckpointPG, with a
// saved position) or recognized on arrival (firstRunResend, with none). One
// that reaches the index after the start cleanup stays a duplicate: the
// position and the start cleanup are fenced, rows are not (capture_owner.go).
func lostCaptureLock(ctx context.Context) bool {
	return errors.Is(context.Cause(ctx), streamrun.ErrStopWithoutFlush)
}

// recordSlotLoss is persistSlotLostPG for a capture that still holds its lock.
func recordSlotLoss(ctx context.Context, db *sql.DB, serverID uint32, detail string, logger *slog.Logger) {
	if lostCaptureLock(ctx) {
		return
	}
	persistSlotLostPG(db, serverID, detail, logger)
}

// beforeWrite, when a test sets it, runs just before the checkpoint commits
// its rows ("commit"), writes its position ("save"; "owned" once the save
// holds the capture owner row; "attached" once recordAttached holds it) and acknowledges it to the slot ("ack"), once
// the start claimed the capture ("claimed", before its cleanup checks the
// owner) and once that cleanup holds the owner row ("cleanup", before its
// DELETE), before a schema record ("ddl"), a record of a table that left
// the publication ("left"), the health reading ("health"), the check of a
// row against the index on a run with no saved position ("recognize") and on
// a resumed one ("resend"), and once a commit was handled ("received"), so a
// test can act at exactly that point.
var beforeWrite func(step string)

// ackCheckpoint tells the capturer the position is durable. A variable so a
// test can see whether it was called.
var ackCheckpoint = (*pgcapture.Capturer).AckCommitted

// ackPosition is what a checkpoint acknowledges to the slot, after it saved
// commit (the position) and sent (pg_sent_through_lsn) in the same write.
//
// The commit alone held a slot still when the publication's tables are quiet
// on a busy source: the walsender skips every other transaction, nothing of
// the publication ever commits, and the source keeps all its WAL until its
// disk fills (#3599). The sent position is past every transaction of the
// publication that committed below it, all in the index by then, so it is
// acknowledged instead once it is ahead, unless rows of a transaction of the
// publication are held waiting for its commit (inTxn). That transaction's
// commit is at or past the sent position (pgcapture.sentMarker), so
// PostgreSQL would send it again; it is held back anyway, so that a slot is
// never moved over a transaction the index holds part of.
//
// A restart then finds the slot past the saved commit, up to the saved sent
// position, and takes it for the same slot (One, recordAttached).
func ackPosition(commit, sent uint64, inTxn bool) uint64 {
	if inTxn || sent <= commit {
		return commit
	}
	return sent
}

// persistSlotLostPG durably records a lost/missing replication slot in the shared
// stream_state.gap_lost_at/gap_lost_detail columns — the same machinery the MySQL path
// uses for an unfillable binlog gap (streamrun.persistGapAutoAdvance), so index-only
// `status` shows the loud permanent-loss banner after the process exits.
//
// It is an UPSERT, not a bare UPDATE: a slot can be detected lost on the very FIRST
// ensureSlot — before any commit has written the stream_state row — so an
// `UPDATE ... WHERE id=1` would match zero rows and silently record nothing (the exact
// false-negative this slice prevents). The INSERT seeds a minimal but complete row
// (mode/flavor/server_id/last_checkpoint are NOT NULL); ON DUPLICATE KEY preserves an
// existing checkpoint and only stamps the loss (it does not touch last_checkpoint or
// the position columns — saveCheckpointPG owns those, so a real checkpoint survives).
// The stamp also sets gap_acked_at = NULL: a new loss is never born acknowledged, even
// in the same second as the acknowledgement of an earlier one. (The supervisor re-runs
// One after a lost slot, so the same loss is re-stamped on every retry and an operator's
// acknowledgement of it lasts only while the source stays stopped; that is the honest
// reading of a capture that cannot resume. One migrates the schema before this runs, so
// the column exists.)
//
// The stamp also records where the first loss started (indexer.GapLostFromSQL):
// the last change saved before the slot was lost. A retry stamps again and moves
// gap_lost_at, never that start.
//
// Best-effort, layered on an ALREADY-fatal lost-slot error (no checkpoint is advanced —
// we are aborting): if the stamp fails we log and let the original fatal error
// propagate, never masking it. The detail is the lost-slot error text, which names the
// slot but carries no DSN/secret.
//
// Mid-stream invalidation is NOT routed here: once streaming, a lost slot surfaces as a
// raw replication-protocol error without the sentinel, so One returns it unstamped; the
// supervisor re-invokes One, and ensureSlot re-detects the lost slot at startup, which
// reaches this stamp on that next run.
func persistSlotLostPG(db *sql.DB, serverID uint32, detail string, logger *slog.Logger) {
	_, err := db.Exec(`
		INSERT INTO stream_state (id, mode, flavor, server_id, last_checkpoint, gap_lost_at, gap_lost_detail, gap_lost_from)
		VALUES (1, 'gtid', ?, ?, UTC_TIMESTAMP(), UTC_TIMESTAMP(), ?, UTC_TIMESTAMP())
		ON DUPLICATE KEY UPDATE
			`+indexer.GapLostFromSQL+`,
			gap_lost_at     = UTC_TIMESTAMP(),
			gap_lost_detail = VALUES(gap_lost_detail),
			gap_acked_at    = NULL,
			caught_up_at    = NULL,
			pg_caught_up_source_at = NULL`,
		pgFlavor, serverID, detail)
	if err != nil {
		logger.Error("pgstreamrun: could not persist lost-slot record; `status` will not show the permanent-loss banner",
			"error", err, "detail", detail)
	}
}

// sourceHealthJSON is the wire/persisted shape written to stream_state.source_health
// (#599) — a clean, frontend-friendly projection of pgcapture.HealthSnapshot.
// SlotHealth's sql.NullInt64 and pglogrepl.LSN do not marshal to a usable JSON shape,
// so this flattens them: SafeWalSize is a *int64 (null = unlimited retention or an
// already-lost slot), LSNs are their "X/Y" strings. CheckedAt is RFC3339 UTC so the
// index-only console can compute staleness unambiguously — a frozen snapshot over a
// dead daemon must read as stale, not healthy.
type sourceHealthJSON struct {
	Exists                 bool     `json:"exists"`
	Active                 bool     `json:"active"`
	WalStatus              string   `json:"wal_status"`
	RetainedBytes          int64    `json:"retained_bytes"`
	SafeWalSize            *int64   `json:"safe_wal_size"`
	RestartLSN             string   `json:"restart_lsn"`
	ConfirmedFlushLSN      string   `json:"confirmed_flush_lsn"`
	ReplicaIdentityNotFull []string `json:"replica_identity_not_full"`
	// NotCaptured lists the tables whose changes capture does not take, each
	// with why (pgcapture.HealthSnapshot.NotCaptured). The page shows them in
	// red, and shows "all FULL" only when both lists are empty.
	NotCaptured []string `json:"not_captured"`
	// TruncateFix is the statement that makes the publication publish
	// TRUNCATE, present only when it does not (#3108): the zero value means
	// no warning, so a snapshot written before this field, or one recording
	// a failed probe, shows none.
	TruncateFix string `json:"truncate_fix,omitempty"`
	// TruncateCheckError is why that could not be read, so the page says it
	// could not check instead of showing nothing, which reads as fine.
	TruncateCheckError string `json:"truncate_check_error,omitempty"`
	CheckedAt          string `json:"checked_at"`
	// ProbeError, when set, means this snapshot records a FAILED probe rather than a
	// reading — the slot fields are absent/zero. Persisted so the console shows an
	// explicit "probe failing" state instead of a blank panel (see buildProbeErrorJSON).
	ProbeError string `json:"probe_error,omitempty"`
	// Published is the publication's tables at the last reading of them, and
	// PublishedAt / PublishedLSN when and where that was: what the next
	// reading is compared with, also by a capture that starts again
	// (publicationWatch). Absent until one was read.
	Published    *[]publishedTableJSON `json:"published,omitempty"`
	PublishedAt  string                `json:"published_at,omitempty"`
	PublishedLSN uint64                `json:"published_lsn,omitempty"`
}

type publishedTableJSON struct {
	OID    uint32 `json:"oid"`
	Schema string `json:"schema"`
	Table  string `json:"table"`
}

// publicationWatch notices a table that leaves the publication, by comparing
// each reading of its tables with the one before: MySQL's capture sees a
// DROP TABLE in the binary log, and PostgreSQL's change stream says nothing
// when a table is taken out of the publication or dropped. Its snapshot file
// would then be carried from update to update as a table with no change,
// and its tail, empty, taken for up to date: answers as of the day it left,
// with nothing to say so.
//
// The reading it compares with is kept in stream_state.source_health, so a
// table that left while capture was down is noticed at the first reading
// after it starts.
type publicationWatch struct {
	known  bool
	tables []pgcapture.PublishedTable
	at     time.Time
	lsn    uint64
}

// loadPublicationWatch reads the last reading a capture of this index saved.
func loadPublicationWatch(db *sql.DB) publicationWatch {
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	var raw sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT source_health FROM stream_state WHERE id = 1`).Scan(&raw); err != nil || !raw.Valid {
		return publicationWatch{}
	}
	var h sourceHealthJSON
	if json.Unmarshal([]byte(raw.String), &h) != nil || h.Published == nil {
		return publicationWatch{}
	}
	at, err := time.Parse(time.RFC3339Nano, h.PublishedAt)
	if err != nil {
		return publicationWatch{}
	}
	w := publicationWatch{known: true, at: at, lsn: h.PublishedLSN}
	for _, t := range *h.Published {
		w.tables = append(w.tables, pgcapture.PublishedTable{OID: t.OID, Schema: t.Schema, Table: t.Table})
	}
	return w
}

// left is the tables of the reading before that now does not hold, by OID: a
// renamed table is still in the publication.
func (w publicationWatch) left(now []pgcapture.PublishedTable) []pgcapture.PublishedTable {
	if !w.known {
		return nil
	}
	in := make(map[uint32]bool, len(now))
	for _, t := range now {
		in[t.OID] = true
	}
	var out []pgcapture.PublishedTable
	for _, t := range w.tables {
		if !in[t.OID] {
			out = append(out, t)
		}
	}
	return out
}

// stamp writes the watch's reading into a source-health document.
func (w publicationWatch) stamp(healthJSON []byte) []byte {
	if !w.known {
		return healthJSON
	}
	var h sourceHealthJSON
	if json.Unmarshal(healthJSON, &h) != nil {
		return healthJSON
	}
	list := make([]publishedTableJSON, 0, len(w.tables))
	for _, t := range w.tables {
		list = append(list, publishedTableJSON{OID: t.OID, Schema: t.Schema, Table: t.Table})
	}
	h.Published, h.PublishedAt, h.PublishedLSN = &list, w.at.UTC().Format(time.RFC3339Nano), w.lsn
	out, err := json.Marshal(h)
	if err != nil {
		return healthJSON
	}
	return out
}

// buildSourceHealthJSON marshals a probe result + the wall-clock it was taken into the
// wire shape. checkedAt is stamped by the caller (not inside, so a test is deterministic).
func buildSourceHealthJSON(snap pgcapture.HealthSnapshot, checkedAt time.Time) ([]byte, error) {
	h := sourceHealthJSON{
		Exists:                 snap.Slot.Exists,
		Active:                 snap.Slot.Active,
		WalStatus:              snap.Slot.WalStatus,
		RetainedBytes:          snap.Slot.RetainedBytes,
		RestartLSN:             snap.Slot.RestartLSN.String(),
		ConfirmedFlushLSN:      snap.Slot.ConfirmedFlushLSN.String(),
		ReplicaIdentityNotFull: snap.ReplicaIdentityNotFull,
		NotCaptured:            snap.NotCaptured,
		TruncateFix:            snap.TruncateFix,
		CheckedAt:              checkedAt.UTC().Format(time.RFC3339),
	}
	if snap.Slot.SafeWalSize.Valid {
		v := snap.Slot.SafeWalSize.Int64
		h.SafeWalSize = &v
	}
	if snap.TruncateErr != nil {
		h.TruncateCheckError = snap.TruncateErr.Error()
	}
	if h.ReplicaIdentityNotFull == nil {
		h.ReplicaIdentityNotFull = []string{} // marshal as [] not null — a cleaner contract for the frontend
	}
	if h.NotCaptured == nil {
		h.NotCaptured = []string{}
	}
	return json.Marshal(h)
}

// buildProbeErrorJSON records a FAILED probe as a source_health snapshot so the console
// renders an explicit "probe failing" state instead of nothing. Without this, a probe
// that never once succeeds — a standby source (the slot-health query runs the
// primary-only pg_current_wal_lsn()), or a query-DSN auth/network failure that begins
// after startup — would leave the panel ABSENT, indistinguishable from "no daemon
// configured", and the staleness indicator cannot age a snapshot that was never written.
// That is a silent failure in the exact visibility path #599 exists to provide. The slot
// fields stay zero; the frontend keys off probe_error.
func buildProbeErrorJSON(probeErr string, checkedAt time.Time) ([]byte, error) {
	return json.Marshal(sourceHealthJSON{
		ReplicaIdentityNotFull: []string{},
		NotCaptured:            []string{},
		CheckedAt:              checkedAt.UTC().Format(time.RFC3339),
		ProbeError:             probeErr,
	})
}

// saveSourceHealth persists the latest source-health snapshot to
// stream_state.source_health (#599). Like persistSlotLostPG it is an UPSERT, not a bare
// UPDATE: the daemon polls health before the first commit writes the row (the slot
// exists from startup), so an `UPDATE ... WHERE id=1` would match zero rows and silently
// drop every snapshot until the first checkpoint — the console would show no health on
// an idle stream. The INSERT seeds the NOT NULL columns; ON DUPLICATE KEY touches ONLY
// source_health, never the checkpoint/position columns (saveCheckpointPG owns those, so
// a real checkpoint survives this write). Best-effort: a failed write is logged, never
// fatal to the stream.
func saveSourceHealth(db *sql.DB, serverID uint32, healthJSON []byte, logger *slog.Logger) {
	// #959: bound the health write so a stalled index link cannot wedge the poll loop.
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	_, err := db.ExecContext(ctx, `
		INSERT INTO stream_state (id, mode, flavor, server_id, last_checkpoint, source_health)
		VALUES (1, 'gtid', ?, ?, UTC_TIMESTAMP(), ?)
		ON DUPLICATE KEY UPDATE
			source_health = VALUES(source_health)`,
		pgFlavor, serverID, healthJSON)
	if err != nil {
		logger.Warn("pgstreamrun: could not persist source-health snapshot; the console health panel will stay stale",
			"error", err)
	}
}

// The caps on one source transaction held in an open index transaction
// (#2391): see indexer.DefaultMaxTxnRows. Variables so a test can shrink them.
var (
	maxTxnRows = indexer.DefaultMaxTxnRows
	maxTxnOpen = indexer.DefaultMaxTxnOpen
)

// commitWithin is how long complete transactions wait for a batch to fill
// before they are committed anyway (#2666): see indexer.DefaultCommitWithin.
// Called when a capture loop starts, never at package initialization: an env
// file's BINTRAIL_COMMIT_WITHIN is applied to the environment after that. A
// variable so a test can change it.
var commitWithin = indexer.CommitWithinFromEnv

// checkpointSoonest is how soon after one save of the position the next may
// be made because the position moved (saveSoon): the MySQL capture's value
// (streamrun.checkpointSoonest, #2645). The interval's save stays. A
// variable so a test can change it.
var checkpointSoonest = 150 * time.Millisecond

// streamLoopPG batches row events into the indexer and checkpoints the durable LSN.
//
// The checkpoint cursor is the last COMPLETE transaction's commit LSN (lastCommitLSN)
// and nothing else — never a per-row LSN. Rows of an in-flight transaction are held
// uncommitted in an index transaction until its commit (#2391), and the checkpoint
// stays at the last commit, so a crash resumes at a transaction boundary and
// PostgreSQL re-delivers the in-flight tail; only a transaction split past the
// caps can leave part of itself in the index to be delivered again. PostgreSQL
// also sends again the transaction AT the saved commit LSN, which the index holds
// whole; its rows are dropped on arrival (pgStreamState.resendLSN). This is the #491 invariant. The order at every checkpoint is
// flush → saveCheckpointPG → AckCommitted: PostgreSQL WAL is released only after the
// rows are durably indexed AND the checkpoint is durably persisted.
func streamLoopPG(
	ctx context.Context,
	events <-chan event.Event,
	idx *indexer.Indexer,
	indexDB *sql.DB,
	cap *pgcapture.Capturer,
	checkpointInterval time.Duration,
	probe func(context.Context) (pgcapture.HealthSnapshot, error),
	healthInterval time.Duration,
	state *pgStreamState,
	logger *slog.Logger,
	hooks *Hooks,
) error {
	ticker := time.NewTicker(checkpointInterval)
	defer ticker.Stop()

	// Source-health polling (#599) shares the loop's single goroutine — no concurrent
	// writer of the stream_state row, so saveSourceHealth can never race saveCheckpointPG.
	// healthC stays nil when no probe is configured (the case then never fires).
	var healthC <-chan time.Time
	if probe != nil {
		healthTicker := time.NewTicker(healthInterval)
		defer healthTicker.Stop()
		healthC = healthTicker.C
	}
	// pendingSent is the newest EventSentThrough received. It becomes
	// state.sentThrough only in checkpoint(), after the commit of everything
	// received before it. A resumed run starts from the saved one.
	pendingSent := state.sentThrough
	// The reading of the source waiting to be reached, and the moment the
	// last one reached in time was taken, which the next checkpoint hands to
	// state.caughtUpAt (caughtup.go).
	var proof caughtUpProof
	var caughtUpMoment, caughtUpSourceAt time.Time
	flushedUnread := false
	// The publication's tables as last read, by this run or the one before.
	// Only a loop that probes the source reads them.
	var watch publicationWatch
	if probe != nil {
		watch = loadPublicationWatch(indexDB)
	}
	publishedUnread := false
	// truncateWarned starts false: capture's own start line may not have
	// said it (its read failed, or the publication changed before the first
	// poll), so the first reading that finds it says it, at worst a second
	// time.
	truncateUnread, truncateWarned := false, false
	// #3538: says in the log when the slot's WAL is at risk. Only this
	// goroutine reads or writes it, so it needs no lock; a new run starts
	// it again, so a restart may say it once more.
	var walWarn slotWALWarner
	pollHealth := func() {
		pctx, cancel := context.WithTimeout(ctx, healthPollTimeout)
		defer cancel()
		// Before the source is asked: what it answers is its position at or
		// after this moment, so reaching it proves this moment.
		asked := time.Now()
		snap, err := probe(pctx)
		if err != nil {
			// A cancellation is a graceful shutdown (the loop's ctx is done), not a
			// source-side failure — don't persist a spurious "probe failing" snapshot that
			// would make a clean stop look broken. A poll TIMEOUT (pctx deadline, ctx still
			// live) is a real hung-source failure and DOES fall through to be recorded.
			if ctx.Err() != nil {
				return
			}
			logger.Warn("pgstreamrun: source-health probe failed; recording it so the console shows the failure, not a blank panel", "error", err)
			state.metrics.failed(errTypeHealthProbe)
			// Persist the failure (not just log it): a never-written snapshot leaves the
			// panel absent and the staleness net has nothing to age — the silent-failure
			// the visibility feature must not have. buildProbeErrorJSON cannot fail.
			if errJSON, mErr := buildProbeErrorJSON(err.Error(), time.Now()); mErr == nil {
				saveSourceHealth(indexDB, state.serverID, watch.stamp(errJSON), logger)
			}
			return
		}
		state.metrics.slotRead(snap, time.Now())
		walWarn.observe(snap.Slot, state.slotName, time.Now(), logger)
		proof.asked(snap.FlushedLSN, asked, snap.FlushedSourceAt)
		// A quiet source: the position received before the asking is
		// already the one it answered.
		if at, sourceAt, ok := proof.received(pendingSent, time.Now()); ok {
			caughtUpMoment, caughtUpSourceAt = at, sourceAt
		}
		// Said when it starts failing and when it stops, not every 30 seconds:
		// without this reading no caught-up stamp is written, and the web
		// interface shows the capture as behind. Not when the loop is
		// stopping or the probe ran out of time, which cut the read short:
		// neither is the source refusing it.
		if failing := snap.FlushedLSNErr != nil; failing != flushedUnread && ctx.Err() == nil && pctx.Err() == nil {
			flushedUnread = failing
			if failing {
				logger.Warn("pgstreamrun: could not read how far the source's WAL is flushed; until it can be read, nothing records when capture was last caught up, and it will show as behind", "error", snap.FlushedLSNErr)
			} else {
				logger.Info("pgstreamrun: the source's flushed WAL position is read again")
			}
		}
		// A table that left the publication since the reading before
		// (publicationWatch). Recorded before the reading is saved: a table
		// whose record could not be written stays in the saved reading, and
		// is found gone again at the next one.
		if failing := snap.PublishedErr != nil; failing != publishedUnread && ctx.Err() == nil && pctx.Err() == nil {
			publishedUnread = failing
			if failing {
				logger.Warn("pgstreamrun: could not list the publication's tables; until it can be read, a table taken out of the publication is not noticed",
					"error", snap.PublishedErr)
			}
		}
		// #3108: a publication that stops (or starts again) publishing
		// TRUNCATE while capture runs. Said when it changes, not every 30
		// seconds; the web interface shows it on every reading.
		if failing := snap.TruncateErr != nil; failing != truncateUnread && ctx.Err() == nil && pctx.Err() == nil {
			truncateUnread = failing
			if failing {
				logger.Warn("pgstreamrun: could not read whether the publication publishes TRUNCATE; the web interface says it could not check", "error", snap.TruncateErr)
			} else {
				logger.Info("pgstreamrun: whether the publication publishes TRUNCATE is read again")
			}
		}
		if snap.TruncateErr == nil {
			if snap.TruncateFix != "" && !truncateWarned {
				logger.Warn("pgstreamrun: the publication does not publish TRUNCATE, so "+pgcapture.TruncateNotRecorded+". Inserts, updates and deletes are captured normally. To record TRUNCATE, run the statement in fix on the source as the publication's owner",
					"fix", snap.TruncateFix)
			}
			truncateWarned = snap.TruncateFix != ""
		}
		if snap.PublishedErr == nil {
			highLSN := max(snap.FlushedLSN, pendingSent, state.lsn)
			next := append([]pgcapture.PublishedTable(nil), snap.Published...)
			for _, t := range watch.left(snap.Published) {
				// Each write can wait on a slow index, which is when a lock goes.
				if beforeWrite != nil {
					beforeWrite("left")
				}
				if lostCaptureLock(ctx) {
					return
				}
				ev := pgcapture.PublicationLeftEvent(t, watch.lsn, watch.at, highLSN, time.Now())
				if werr := indexer.InsertSchemaChange(indexDB, ev, nil); werr != nil {
					logger.Error("pgstreamrun: a table left the publication and that could not be recorded; it is tried again at the next reading",
						"schema", t.Schema, "table", t.Table, "error", werr)
					next = append(next, t)
					continue
				}
				logger.Warn("pgstreamrun: a table is no longer in the publication (taken out of it, or dropped): its changes are not captured from here on, and its snapshot is not updated until a new full read",
					"schema", t.Schema, "table", t.Table, "oid", t.OID)
			}
			watch = publicationWatch{known: true, tables: next, at: asked, lsn: highLSN}
		}
		healthJSON, err := buildSourceHealthJSON(snap, time.Now())
		if err != nil {
			logger.Warn("pgstreamrun: marshal source-health snapshot", "error", err)
			return
		}
		if beforeWrite != nil {
			beforeWrite("health")
		}
		if lostCaptureLock(ctx) {
			return
		}
		saveSourceHealth(indexDB, state.serverID, watch.stamp(healthJSON), logger)
	}

	// The last complete transaction's commit LSN. A resumed run starts from
	// the checkpoint it resumed at, which is durable already, so a quiet
	// database still gets its checkpoint (and its sent-through position,
	// #2746) saved every interval instead of never.
	var lastCommitLSN uint64
	// commitsSince: a transaction ended since the last saved checkpoint
	// (pgStreamState.checkpointEvent).
	var commitsSince bool
	if state.resumed {
		lastCommitLSN = state.lsn
	}
	// resentDropped counts the rows and TRUNCATE markers of the transaction
	// at the saved position that arrived again and were not indexed
	// (pgStreamState.resendLSN); resendHeld says, per "schema.table", whether
	// the index holds that table's part of it (resendHeldRow).
	var resentDropped int64
	resendHeld := map[string]bool{}
	// firstRun recognizes what an earlier run indexed before its first save.
	var firstRun firstRunResend
	defer firstRun.report()
	// loadFirstRun reads where that can be, once, when a change first arrives:
	// by then the capturer knows where it started.
	loadFirstRun := func() {
		if !state.resumed && cap != nil {
			firstRun.load(ctx, indexDB, capturerStart(cap), logger)
		}
	}
	// snapshotByTable maps "schema.table" → the snapshot_id of that table's most
	// recent EventRelation (#533). Per-TABLE, not a single scalar: pgoutput sends a
	// RelationMessage once per relation per session, so a second table's snapshot
	// would otherwise clobber the first, and every later row of the first table would
	// be stamped the wrong snapshot_id (recovery would silently fall back to an
	// all-columns WHERE — #531 left unclosed for all but the last table). A map miss
	// yields 0 → the safe SchemaVersion-0 all-columns fallback, which an in-scope row
	// never hits (its RelationMessage always precedes it).
	snapshotByTable := make(map[string]uint32)

	// inferredSeen counts the inferred schema changes written in the current
	// transaction, so a resent one is recognised without dropping a second
	// real change of the same kind in the same transaction (#2441).
	inferredSeen := &inferredCounter{}

	// The writer (#2391): rows of complete transactions are batched together,
	// and the transaction being read is held in an index transaction of its
	// own until its commit, so a reader never sees part of it (past the
	// indexer's row/time caps it is made visible in parts, and logged).
	w := indexer.NewTxnBatcher(idx, maxTxnRows, maxTxnOpen, indexer.TxnBatcherHooks{
		// Checked on every write, not only on the ctx.Done branch: a full
		// batch or the capturer's closed channel can win the select against a
		// cancellation that already happened.
		Stopped: func() error {
			if lostCaptureLock(ctx) {
				return streamrun.ErrStopWithoutFlush
			}
			return nil
		},
		Statement:  state.metrics.statement,
		WriteError: func() { state.metrics.failed(errTypeBatchFlush) },
		Published: func(n int64, stamps []indexer.CommitStamp) {
			state.eventsIndexed += n
			state.metrics.published(n, stamps, time.Now())
			// Liveness: any rows indexed flip a supervised job pending→running.
			if n > 0 && hooks != nil && hooks.OnIndexed != nil {
				hooks.OnIndexed(n)
			}
		},
		Split: func(why string, rows int64, open time.Duration, first bool) {
			state.metrics.split()
			if first {
				logger.Warn("pgstreamrun: a source transaction is too large to make visible all at once; readers can see part of it until its commit is captured",
					"reason", why, "rows_so_far", rows, "open_for", open.Round(time.Millisecond))
			}
		},
	})
	defer w.Close()
	w.SetCommitWithin(commitWithin())

	// lastSave is when the position was last saved; soon fires when a save
	// was held back by checkpointSoonest (saveSoon).
	var lastSave time.Time
	var soon *time.Timer
	defer func() {
		if soon != nil {
			soon.Stop()
		}
	}()

	// firstRunSave is the save of a run that has captured no change of the
	// publication yet, so has no position to save. It does two things.
	//
	// It acknowledges the walsender's sent position (#3599), recording it
	// first, in pg_slot_acked_lsn and not as a position: a saved position
	// would make the next run a resumed one, which handles a slot that went
	// missing differently (#3468). The next start takes a slot it finds up to
	// there for the same one (recordAttached). Not while rows of a
	// transaction of the publication wait for their commit, nor at or below
	// where the capturer started. Every transaction of the publication that
	// commits at or past the sent position is still delivered, and none
	// committed between the start and it, or its commit would have arrived
	// before the keepalive that carried it.
	//
	// And it saves that sent position, with the moment capture was last
	// caught up with its source when there is one to write (#3915), as a
	// checkpoint does. Before, a run with no position saved neither, so a
	// database nobody wrote to since capture began read, for as long as it
	// stayed quiet, as one whose capture is behind: the copy refused every
	// statement that had to be as new as an answer of the source, and the
	// source ran it. The same sentence makes the sent position true here:
	// nothing of the publication committed between the start and it.
	//
	// It writes when the sent position moved past what was acknowledged, or
	// when there is a caught-up moment to write (about once a health poll).
	firstRunSave := func() error {
		if cap == nil {
			return nil
		}
		from := capturerStart(cap)
		if from == 0 || state.sentThrough < from {
			return nil
		}
		ack := !w.InTxn() && state.sentThrough > from && state.sentThrough > state.firstRunAcked
		stamping := state.caughtUpAt
		if !ack && stamping.IsZero() {
			return nil
		}
		if beforeWrite != nil {
			beforeWrite("firstack")
		}
		if lostCaptureLock(ctx) {
			return streamrun.ErrStopWithoutFlush
		}
		var acked uint64
		if ack {
			acked = state.sentThrough
		}
		if err := saveFirstRunPG(indexDB, state, acked, from); err != nil {
			state.metrics.failed(errTypeCheckpoint)
			return err
		}
		// A save, for saveSoon's spacing: without it every keepalive (a busy
		// source sends hundreds a second) made a write to the index, the
		// loop fell behind them, and the slot with it.
		lastSave = time.Now()
		state.metrics.firstRunSaved(stamping)
		if !ack {
			return nil
		}
		state.firstRunAcked = acked
		if lostCaptureLock(ctx) {
			return streamrun.ErrStopWithoutFlush
		}
		ackCheckpoint(cap, state.firstRunAcked)
		return nil
	}

	// checkpoint commits the rows of complete transactions, then persists the
	// last commit LSN. The order is commit → saveCheckpointPG → AckCommitted:
	// PostgreSQL releases WAL only after the rows are durably indexed AND the
	// checkpoint is durably persisted. Every row at or before lastCommitLSN
	// belongs to a complete transaction, so it is in the index by then.
	checkpoint := func() error {
		if beforeWrite != nil {
			beforeWrite("commit")
		}
		if err := w.CommitComplete(); err != nil {
			return err
		}
		// Every event received before the newest marker is in the index now,
		// except the rows of a transaction still being read, whose commit is
		// at or past the marker's position (see pgcapture.sentMarker).
		state.sentThrough = pendingSent
		// And so is everything the source had at the last moment it was
		// reached in time (caughtup.go).
		if !caughtUpMoment.IsZero() {
			state.caughtUpAt, state.caughtUpSourceAt = caughtUpMoment, caughtUpSourceAt
			caughtUpMoment, caughtUpSourceAt = time.Time{}, time.Time{}
		}
		if lastCommitLSN == 0 {
			// Nothing committed yet — no position to save. A first run
			// still moves its slot (#3599), or a publication that stays quiet
			// on a busy source holds all the source's WAL; and it still
			// says how far it has read and when it was last caught up
			// (#3915): firstRunSave.
			return firstRunSave()
		}
		// A first run's start, once the capturer knows it (replication has
		// started by the time anything was committed).
		if !state.resumed && state.captureFrom == 0 && cap != nil {
			state.captureFrom = cap.StartedFrom()
		}
		// Which event the position reaches, read after the rows are in and
		// before the position is saved (#2756). Only when a transaction ended
		// since the last save: see pgStreamState.checkpointEvent.
		if commitsSince {
			id, err := newestEventThrough(indexDB, lastCommitLSN)
			if err != nil {
				state.metrics.failed(errTypeCheckpoint)
				return err
			}
			state.checkpointEvent, state.stampEvent = id, true
		}
		// Asked again right before the write: a lock lost after CommitComplete
		// looked must not save a position over the one the next capture writes.
		if beforeWrite != nil {
			beforeWrite("save")
		}
		if lostCaptureLock(ctx) {
			return streamrun.ErrStopWithoutFlush
		}
		// Read before the save, which clears it once it is stamped.
		stamping := state.caughtUpAt
		if err := saveCheckpointPG(indexDB, state, lastCommitLSN); err != nil {
			state.metrics.failed(errTypeCheckpoint)
			return err
		}
		commitsSince = false
		lastSave = time.Now()
		state.metrics.checkpointSaved(lastCommitLSN, stamping)
		// Only now is it safe to let PostgreSQL release WAL up to lastCommitLSN,
		// and only by the process that still owns the capture. The position
		// just saved stays: the next capture starts from it.
		if beforeWrite != nil {
			beforeWrite("ack")
		}
		if lostCaptureLock(ctx) {
			return streamrun.ErrStopWithoutFlush
		}
		if cap != nil {
			ackCheckpoint(cap, ackPosition(lastCommitLSN, state.sentThrough, w.InTxn()))
		}
		state.lsn = lastCommitLSN
		return nil
	}

	// stop drops the rows of a transaction still being read before the last
	// checkpoint: committing them would leave half a transaction visible while
	// capture is down. PostgreSQL re-delivers it from the checkpoint. For a
	// process that lost its lock the discard is a rollback and the checkpoint
	// refuses at its first step (the writer's Stopped), so nothing is written.
	stop := func() error {
		if w.InTxn() {
			if n := w.Discard(); n > 0 {
				logger.Info("pgstreamrun: capture stopped inside a source transaction; its rows are not kept, and the next start receives it again",
					"rows_discarded", n)
			}
		}
		return checkpoint()
	}

	// finish ends the loop through stop. A failed last save is a warning, as
	// the position is only older on restart; a lost lock, or a capture another
	// run took over (errCaptureOwnerChanged), is the run's result.
	finish := func(failed string) error {
		err := stop()
		if errors.Is(err, streamrun.ErrStopWithoutFlush) || errors.Is(err, errCaptureOwnerChanged) {
			return err
		}
		if err != nil {
			logger.Warn(failed, "error", err)
		}
		return nil
	}

	// saveSoon saves the position once it moved, at most every
	// checkpointSoonest: the MySQL capture's rule (#2645, streamrun), so a
	// reader comparing the source's position with the saved one (the
	// PostgreSQL port's wait for the source, #2985) is held back by about
	// checkpointSoonest, not by the checkpoint interval (10 s in watch). It
	// moved: a transaction ended since the last save, or the walsender's
	// position passed the saved one (a quiet source). Only when no complete
	// transaction waits in the writer: a batch that filled committed its
	// rows inside the writer (and stopped the WithinC timer), so every
	// transaction lastCommitLSN names is in the index and the save adds no
	// INSERT; rows still waiting are saved by WithinC's checkpoint.
	saveSoon := func() error {
		if !(commitsSince || pendingSent > state.sentThrough) || w.CompleteRows() > 0 {
			return nil
		}
		if wait := checkpointSoonest - time.Since(lastSave); wait > 0 {
			if soon == nil {
				soon = time.NewTimer(wait)
			}
			return nil
		}
		return checkpoint()
	}

	for {
		// After whatever the last turn committed. Not on a stop: stop()
		// saves on its own.
		if ctx.Err() == nil {
			if err := saveSoon(); err != nil {
				return err
			}
		}
		var soonC <-chan time.Time
		if soon != nil {
			soonC = soon.C
		}
		select {
		case <-ctx.Done():
			return finish("pgstreamrun: final checkpoint failed on shutdown")

		case <-w.CapC():
			if err := w.OnCap(); err != nil {
				return err
			}

		case <-w.WithinC():
			// Complete transactions have waited long enough for a batch to
			// fill (#2666). The whole checkpoint, not the commit alone:
			// PostgreSQL sends again whatever is after the saved LSN, and
			// the next start removes what the index holds past it
			// (deleteEventsPastCheckpointPG), so the less that is committed
			// without its LSN, the less a start after a crash has to remove.
			if err := checkpoint(); err != nil {
				return err
			}

		case <-soonC:
			// The held-back save: saveSoon at the top of the loop makes it,
			// if nothing saved in between.
			soon = nil

		case <-ticker.C:
			if err := checkpoint(); err != nil {
				return err
			}
			// Fire on the ticker, NOT inside checkpoint(): checkpoint early-returns
			// at lastCommitLSN==0 for a connected-but-idle source, and liveness must
			// still signal so the supervised job leaves "pending".
			if hooks != nil && hooks.OnCheckpoint != nil {
				hooks.OnCheckpoint()
			}

		case <-healthC:
			// Inline in the loop (no second goroutine): a ~tens-of-ms catalog read every
			// healthInterval, bounded by healthPollTimeout, so a hung source pauses event
			// draining only briefly. Errors are logged, never fatal — a failed health
			// poll must not abort the stream.
			pollHealth()

		case ev, ok := <-events:
			if !ok {
				return finish("pgstreamrun: final checkpoint failed")
			}
			// An event can win the select against a cancellation that already
			// happened, and schema records do not go through the writer's check.
			if lostCaptureLock(ctx) {
				return streamrun.ErrStopWithoutFlush
			}
			// An inferred schema change is dated at the LOW end of its bracket
			// (#2441), possibly long before the stream's position, so it is not
			// a reading of how far the stream is. (The change and commit of the
			// same transaction follow it and would set the time anyway; this
			// keeps a checkpoint between them from saving the older time.)
			if !ev.Timestamp.IsZero() && !strings.HasPrefix(ev.DDLQuery, event.InferredDDLPrefix) {
				state.lastEventTime = sql.NullTime{Time: ev.Timestamp, Valid: true}
			}
			switch ev.EventType {
			case event.EventCommit:
				// The first commit of a resumed run ends the transaction
				// PostgreSQL may send again (pgStreamState.resendLSN).
				if state.resendLSN != 0 {
					switch {
					case resentDropped == 0:
					case ev.EndPos == state.resendLSN:
						logger.Info("pgstreamrun: the source sent again the transaction at the saved position, which the index already holds; it is not indexed twice",
							"commit_lsn", pglogrepl.LSN(ev.EndPos).String(), "changes_not_indexed_again", resentDropped)
					default:
						// Cannot happen with proto_version 1 (no interleaved
						// transactions): changes at the saved position were
						// dropped, and the commit that followed is another one.
						logger.Warn("pgstreamrun: changes at the saved position were not indexed again, but the transaction that ended next is not the one at the saved position",
							"saved_lsn", pglogrepl.LSN(state.resendLSN).String(), "commit_lsn", pglogrepl.LSN(ev.EndPos).String(), "changes_not_indexed_again", resentDropped)
					}
					state.resendLSN = 0
				}
				// The boundary: record the commit LSN; its rows are already in the
				// writer (pgoutput delivers them before the commit).
				lastCommitLSN = ev.EndPos
				commitsSince = true
				inferredSeen.reset()
				firstRun.endTxn(ev.EndPos)
				if err := w.End(); err != nil {
					return err
				}
				if beforeWrite != nil {
					beforeWrite("received")
				}
			case event.EventDDL:
				// A DDL marker: a TRUNCATE audit record (#827), or a schema change
				// inferred from a Relation shape (#2441; the decoder emits it
				// BEFORE that shape's EventRelation, so a crash between the two
				// re-delivers and re-records it rather than losing it). Persist it to schema_changes immediately, the
				// source-neutral analog of the MySQL DDL path, so the truncate is a
				// durable, queryable record (bintrail-mcp list_schema_changes / the
				// schema_changes table) rather than a transient warn. Like the
				// EventRelation snapshot it commits in its own statement, OUTSIDE the
				// batch→checkpoint→ack sequence: it does NOT advance lastCommitLSN (the
				// TRUNCATE is mid-transaction; the following EventCommit advances the
				// cursor) and does NOT force a flush of the in-flight batch. A crash
				// before the next checkpoint re-delivers the TRUNCATE and re-records a
				// benign duplicate marker.
				//
				// A TRUNCATE of the transaction at the saved position that the
				// index already records is not recorded again
				// (pgStreamState.resendLSN). An inferred change has its own check
				// just below.
				// A read cut short by a stop answers "not recorded"; the stop is
				// taken by the check below, which asks ctx before going on.
				if state.resendLSN != 0 && ev.EndPos == state.resendLSN && !strings.HasPrefix(ev.DDLQuery, event.InferredDDLPrefix) {
					if beforeWrite != nil {
						beforeWrite("resend")
					}
					if resendHeldMarker(ctx, indexDB, ev, logger) {
						resentDropped++
						continue
					}
				}
				// The same, for a run with no saved position. A read cut short by
				// a stop answers "not recorded", so the stop is taken here.
				if !strings.HasPrefix(ev.DDLQuery, event.InferredDDLPrefix) {
					loadFirstRun()
					if beforeWrite != nil {
						beforeWrite("recognize")
					}
					held := firstRun.heldMarker(ctx, indexDB, ev, logger)
					if ctx.Err() != nil {
						return finish("pgstreamrun: final checkpoint failed on shutdown")
					}
					if held {
						continue
					}
				}
				if dup, err := inferredSeen.recorded(indexDB, ev); err != nil {
					return fmt.Errorf("pgstreamrun: check for an already recorded %s on %s.%s: %w", ev.DDLType, ev.Schema, ev.Table, err)
				} else if dup {
					continue
				}
				// The two reads above can wait on a slow index, and one cut short
				// by the cancellation answers "not recorded".
				if beforeWrite != nil {
					beforeWrite("ddl")
				}
				if lostCaptureLock(ctx) {
					return streamrun.ErrStopWithoutFlush
				}
				if err := indexer.InsertSchemaChange(indexDB, ev, nil); err != nil {
					return fmt.Errorf("pgstreamrun: record %s for %s.%s: %w", ev.DDLType, ev.Schema, ev.Table, err)
				}
			case event.EventRelation:
				// A relation's shape (#533): persist it as a schema snapshot and record
				// its snapshot_id for stamping this table's subsequent rows. The snapshot
				// commits immediately (its own txn), BEFORE the rows referencing it are
				// flushed — so "snapshot durable before its rows durable" holds; it sits
				// outside the flush→checkpoint→ack sequence, so it does not advance the
				// cursor and does NOT force a flush (already-batched rows carry their own,
				// already-persisted snapshot_ids — per-row schema_version makes a mixed
				// batch correct). A crash before the next checkpoint just re-delivers and
				// re-snapshots (a benign orphan id).
				snapCtx, snapCancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
				id, werr := metadata.WritePGSnapshot(snapCtx, indexDB, ev.Relation)
				snapCancel()
				if werr != nil {
					return fmt.Errorf("pgstreamrun: persist schema snapshot for %s.%s: %w", ev.Schema, ev.Table, werr)
				}
				snapshotByTable[ev.Schema+"."+ev.Table] = uint32(id)
			case event.EventSentThrough:
				// The walsender's sent position (#2746). Recorded only: it is
				// saved by the next checkpoint, after everything received
				// before it is committed.
				if ev.EndPos > pendingSent {
					pendingSent = ev.EndPos
				}
				if at, sourceAt, ok := proof.received(pendingSent, time.Now()); ok {
					caughtUpMoment, caughtUpSourceAt = at, sourceAt
				}
			case event.EventGTID:
				// PostgreSQL does not emit a leading GTID marker; ignore defensively.
			default:
				// A row of the transaction at the saved position, sent again,
				// of a table whose part of it the index holds
				// (pgStreamState.resendLSN).
				if state.resendLSN != 0 && ev.StartPos == state.resendLSN {
					key := ev.Schema + "." + ev.Table
					held, seen := resendHeld[key]
					if !seen {
						// A read cut short by a stop answers "not held"; the stop
						// is taken by the check below, before the row is added.
						if beforeWrite != nil {
							beforeWrite("resend")
						}
						held = resendHeldRow(ctx, indexDB, ev, state.resendFloor, logger)
						resendHeld[key] = held
					}
					if held {
						resentDropped++
						continue
					}
				}
				// A row an earlier run indexed before its first save. A read cut
				// short by a stop answers "not held": the stop is taken here, or
				// the row would go in again and its commit could be saved.
				loadFirstRun()
				if beforeWrite != nil {
					beforeWrite("recognize")
				}
				held := firstRun.heldRow(ctx, indexDB, ev, logger)
				if ctx.Err() != nil {
					return finish("pgstreamrun: final checkpoint failed on shutdown")
				}
				if held {
					state.eventsIndexed++
					continue
				}
				state.metrics.received(ev.Timestamp, time.Now())
				ev.SchemaVersion = snapshotByTable[ev.Schema+"."+ev.Table]
				if err := w.Add(ev); err != nil {
					return err
				}
			}
		}
	}
}

// resendCheckTimeout bounds each of resendHeldRow's and resendHeldMarker's
// reads: a read that does not answer in time indexes the change again
// (a duplicate) instead of stopping capture. A variable so a test can
// shorten it.
var resendCheckTimeout = 10 * time.Second

// resendHeldRow reports whether the index holds ev, a row of the
// transaction at the saved position that PostgreSQL sent again: a row of
// the same table and key at the same commit LSN, at or below floor (the
// event the save of that position recorded with the transaction whole in
// the index). The answer is the table's: the index holds a transaction's
// rows whole for every table capture took when it was indexed, and none of
// a table it did not take (one added to --tables or --schemas since, or
// whose rows were rotated away), whose rows must be indexed now.
//
// That rests on what capture takes being decided for a whole table, never
// for part of one (--tables and --schemas name tables and schemas, matched
// exactly), so one row of a table at this position answers for all of them.
// Names are compared exactly too (BINARY): the index's collation folds case,
// and PostgreSQL's "Foo" and foo are two tables, so "Foo" held must not
// answer for foo.
//
// The read goes through the key's index, bounded to the commit's second
// (event_timestamp is the commit time cut to the second), so a key changed
// millions of times is not read through its whole history. A read that
// fails or does not answer within resendCheckTimeout says false, with a
// warning: the row is indexed a second time, never dropped, and capture
// goes on.
func resendHeldRow(ctx context.Context, db *sql.DB, ev event.Event, floor uint64, logger *slog.Logger) bool {
	rctx, cancel := context.WithTimeout(ctx, resendCheckTimeout)
	defer cancel()
	at := ev.Timestamp.Truncate(time.Second)
	var one int
	err := db.QueryRowContext(rctx, `SELECT 1 FROM binlog_events FORCE INDEX (idx_pk_hash)
		WHERE schema_name = ? AND table_name = ? AND pk_hash = SHA2(?, 256)
		  AND event_timestamp BETWEEN ? AND ?
		  AND BINARY schema_name = ? AND BINARY table_name = ?
		  AND pk_values = ? AND start_pos = ? AND event_id <= ? LIMIT 1`,
		ev.Schema, ev.Table, ev.PKValues, at.Add(-time.Second), at.Add(time.Second),
		ev.Schema, ev.Table, ev.PKValues, ev.StartPos, floor).Scan(&one)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false
	case err != nil:
		if ctx.Err() == nil {
			logger.Warn("pgstreamrun: could not read whether the index holds this table's part of the transaction at the saved position; it is indexed again, so it may be in the index twice",
				"schema", ev.Schema, "table", ev.Table, "commit_lsn", pglogrepl.LSN(ev.StartPos).String(), "error", err)
		}
		return false
	}
	return true
}

// resendHeldMarker reports whether schema_changes already records ev, a
// TRUNCATE marker of the transaction at the saved position that PostgreSQL
// sent again (resendHeldRow says why it is asked, not assumed). A read that
// fails says false, with a warning: the marker is recorded again.
func resendHeldMarker(ctx context.Context, db *sql.DB, ev event.Event, logger *slog.Logger) bool {
	rctx, cancel := context.WithTimeout(ctx, resendCheckTimeout)
	defer cancel()
	var one int
	err := db.QueryRowContext(rctx, `SELECT 1 FROM schema_changes
		WHERE schema_name = ? AND table_name = ? AND BINARY schema_name = ? AND BINARY table_name = ?
		  AND binlog_pos = ? AND ddl_type = ? LIMIT 1`,
		ev.Schema, ev.Table, ev.Schema, ev.Table, ev.EndPos, string(ev.DDLType)).Scan(&one)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false
	case err != nil:
		if ctx.Err() == nil {
			logger.Warn("pgstreamrun: could not read whether the index records this TRUNCATE of the transaction at the saved position; it is recorded again",
				"schema", ev.Schema, "table", ev.Table, "commit_lsn", pglogrepl.LSN(ev.EndPos).String(), "error", err)
		}
		return false
	}
	return true
}

// loadStreamStatePG loads the single-row checkpoint (id=1) for a PostgreSQL source.
// It returns nil on first run (no row). If a row exists but is NOT a PostgreSQL
// checkpoint, it fails loud rather than misread/clobber a MySQL/MariaDB checkpoint
// (stream_state is single-row; an index DB serves one source).
func loadStreamStatePG(db *sql.DB) (*pgStreamState, error) {
	var (
		flavor        string
		lsn           uint64
		eventsIndexed int64
		serverID      uint32
		lastEventTime sql.NullTime
		sentThrough   sql.Null[uint64]
	)
	// pg_sent_through_lsn only while pg_sent_through_at is the save's own
	// stamp, the rule every reader of it keeps: a writer that does not set
	// it (an older capture, `bintrail-pg reset`) leaves it untrusted, read
	// as 0 here.
	err := db.QueryRow(`SELECT flavor, binlog_position, events_indexed, server_id, last_event_time,
		IF(pg_sent_through_at <=> last_checkpoint, pg_sent_through_lsn, NULL)
		FROM stream_state WHERE id = 1`).Scan(&flavor, &lsn, &eventsIndexed, &serverID, &lastEventTime, &sentThrough)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgstreamrun: load checkpoint: %w", err)
	}
	if flavor != pgFlavor {
		return nil, fmt.Errorf("pgstreamrun: index database holds a %q checkpoint, not %q — refusing to stream a PostgreSQL source into a non-PostgreSQL index", flavor, pgFlavor)
	}
	if lsn == 0 {
		// A row without a durable LSN cursor is NOT a resumable checkpoint.
		// saveCheckpointPG never writes position 0 (the loop skips lastCommitLSN==0,
		// and 0/0 is not a valid PostgreSQL LSN), so a zero-position row was seeded
		// by persistSlotLostPG/saveSourceHealth before any commit, or is the cleared
		// row `bintrail-pg reset` leaves behind (#1082: reset preserves the row so a
		// gap_lost_* continuity-loss record survives it). Treat it as first-run —
		// the capturer creates a fresh slot instead of demanding the one reset just
		// dropped — and leave the loss record untouched for `status` to surface.
		return nil, nil
	}
	return &pgStreamState{lsn: lsn, eventsIndexed: eventsIndexed, serverID: serverID, lastEventTime: lastEventTime, sentThrough: sentThrough.V}, nil
}

// deleteEventsPastCheckpointPG removes the changes the index holds past lsn,
// the position a resumed run starts from, and returns how many: the
// PostgreSQL sibling of streamrun's deleteEventsSinceCheckpoint (#759, #1482).
//
// Rows are made durable before the position is saved (checkpoint: commit,
// then saveCheckpointPG), so a run that stops between the two leaves whole
// transactions in the index past the saved position; and a transaction too
// large to hold back is made visible in parts before its commit
// (TxnBatcher's Split), all of them past it. PostgreSQL sends every
// transaction that commits after the start position again, in full, and the
// index has no key that would refuse the second copy: without this each such
// row was in the index twice, for every reader, for good.
//
// Every row of a PostgreSQL transaction carries its commit LSN as its
// position. PostgreSQL sends again every transaction whose commit is at or
// past lsn: the ones past it are removed here, and the one at it, which the
// index holds whole (the position is saved only after its rows are
// committed), stays and is not indexed a second time when it arrives
// (pgStreamState.resendLSN). Removing it here instead would lose it for good
// when the slot is already past the position (PostgreSQL then does not send
// it again), and until it arrived again would leave the saved position, read
// meanwhile by the console in the same process, naming a transaction the
// index does not hold. lsn 0 (no position to resume from)
// removes nothing.
//
// The index has no key on the position. The event the saved position
// reached (stream_state.pg_checkpoint_event_id, #2756) bounds the rows from
// below: every row past the position was written after it. It prunes, it
// never selects: the position stays the filter, so a bound that is too low
// only reads more rows. With none recorded (an index from before it was) the
// whole table is read, once, at this start.
//
// When the position saved IS lsn and that save recorded its event, the
// rows AT lsn above that event are removed too, and the event is returned
// (atFloor, else 0). That save ran with the transaction at lsn whole in the
// index, so its rows there are at or below the event; rows of it above were
// written again since, by a run that took a table the earlier one did not
// and stopped before that transaction's commit (a part made visible past the
// writer's caps, kept by a stop). Left, they would make the next start
// believe the table's part is held (resendHeldRow) and drop the rest of it.
//
// The DELETE runs only while owner owns the capture (capture_owner.go), in
// one transaction that holds the owner row from the check to the COMMIT, and
// returns errCaptureOwnerChanged, removing nothing, once another run claimed
// it. Without that, a run that stalled between its claim and this DELETE
// (a paused process, a slow read, the statement in transit) and lost its lock
// meanwhile would remove what the run that took over had indexed past this
// run's position: rows whose position that run had saved and acknowledged to
// the slot, so PostgreSQL never sends them again. A claim waits for the
// COMMIT, so the run that claims next reads the position after this cleanup.
//
// The saved position and its event are read before that transaction, so it
// holds no lock on stream_state through the DELETE. A capture changes them
// in between only by saving, which only the run that owns the capture does:
// this one, until another claims it, and a claim in between makes the check
// fail. The one writer that does not go through the owner row, `bintrail-pg
// reset` (clearCheckpoint), is to be run with capture stopped. What the
// transaction keeps through the DELETE is the owner row (and the table's
// metadata lock).
//
// It runs under the run's ctx and no write timeout, as before it was fenced:
// with no event recorded it reads the whole table. A run that claims
// meanwhile waits for it in tries of ownerLockWaitSeconds, as long as its
// context lives, and says so (claimCaptureOwnerWaiting); a save by an earlier
// run gives up after one try and stops that run.
func deleteEventsPastCheckpointPG(ctx context.Context, db *sql.DB, owner string, lsn uint64) (removed int64, atFloor uint64, err error) {
	if lsn == 0 {
		return 0, 0, nil
	}
	var saved, floor sql.NullInt64
	err = db.QueryRowContext(ctx, `SELECT binlog_position, IF(binlog_position <= ?, pg_checkpoint_event_id, NULL)
		FROM stream_state WHERE id = 1 AND flavor = ?`, lsn, pgFlavor).Scan(&saved, &floor)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, 0, fmt.Errorf("pgstreamrun: read the event the saved position reached: %w", err)
	}
	where, args := `start_pos > ?`, []any{lsn}
	if floor.Valid && floor.Int64 > 0 {
		op := ">"
		if saved.Valid && uint64(saved.Int64) == lsn {
			op, atFloor = ">=", uint64(floor.Int64)
		}
		where, args = `event_id > ? AND start_pos `+op+` ?`, []any{floor.Int64, lsn}
	}
	err = withOwner(ctx, db, owner, "cleanup", "remove the changes indexed past "+pglogrepl.LSN(lsn).String(), func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx, `DELETE FROM binlog_events WHERE `+where, args...)
		if err != nil {
			return fmt.Errorf("pgstreamrun: remove the changes indexed past %s: %w", pglogrepl.LSN(lsn), err)
		}
		removed, err = res.RowsAffected()
		return err
	})
	if err != nil {
		return 0, 0, err
	}
	return removed, atFloor, nil
}

// loadCaptureSkipsPG reads the persisted capture-skip counters (the PostgreSQL
// twin of streamrun's loadCaptureSkips), so a restarting capture resumes the
// monotonic tallies. Runs after EnsureSchema, so the column exists; no row, or a
// NULL column, returns "" (nothing persisted yet).
func loadCaptureSkipsPG(db *sql.DB) (string, error) {
	var raw sql.NullString
	err := db.QueryRow(`SELECT capture_skips FROM stream_state WHERE id = 1`).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return raw.String, nil
}

// newestEventThrough is the newest event of the index whose position is at
// or before lsn, 0 when it holds none. The rows above it are what was made
// visible past lsn (a transaction still arriving in parts), so the walk back
// from the newest row is over those alone.
func newestEventThrough(db *sql.DB, lsn uint64) (uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	var id uint64
	err := db.QueryRowContext(ctx,
		`SELECT event_id FROM binlog_events FORCE INDEX (PRIMARY) WHERE start_pos <= ? ORDER BY event_id DESC LIMIT 1`, lsn).Scan(&id)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return 0, nil
	case err != nil:
		return 0, fmt.Errorf("pgstreamrun: read the newest event at or before %s: %w", pglogrepl.LSN(lsn), err)
	}
	return id, nil
}

// checkpointColumns and checkpointValues are the row saveCheckpointPG writes,
// and checkpointUpdate its update arm.
const checkpointColumns = `(id, mode, binlog_file, binlog_position, gtid_set, flavor,
			 events_indexed, last_event_time, last_checkpoint, server_id,
			 pg_sent_through_lsn, pg_sent_through_at, caught_up_at, pg_capture_from_lsn,
			 pg_caught_up_source_at, pg_checkpoint_event_id, capture_skips)`

const checkpointValues = `1, 'gtid', ?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(), ?, ?, UTC_TIMESTAMP(),
			UTC_TIMESTAMP(6) - INTERVAL ? MICROSECOND, ?, ?, ?, ?`

const checkpointUpdate = `
			binlog_file     = VALUES(binlog_file),
			binlog_position = VALUES(binlog_position),
			gtid_set        = VALUES(gtid_set),
			flavor          = VALUES(flavor),
			events_indexed  = VALUES(events_indexed),
			last_event_time = VALUES(last_event_time),
			last_checkpoint = UTC_TIMESTAMP(),
			server_id       = VALUES(server_id),
			pg_sent_through_lsn = VALUES(pg_sent_through_lsn),
			pg_sent_through_at = UTC_TIMESTAMP(),
			caught_up_at = COALESCE(VALUES(caught_up_at), caught_up_at),
			pg_caught_up_source_at = COALESCE(VALUES(pg_caught_up_source_at), pg_caught_up_source_at),
			pg_capture_from_lsn = IF(?, pg_capture_from_lsn, VALUES(pg_capture_from_lsn)),
			pg_checkpoint_event_id = IF(?, VALUES(pg_checkpoint_event_id), pg_checkpoint_event_id),
			capture_skips = COALESCE(VALUES(capture_skips), capture_skips)`

// saveCheckpointPG persists the durable cursor (commitLSN — the last complete
// transaction) and the running counters. mode='gtid'/flavor='postgres': the LSN
// rides binlog_position (uint64) and binlog_file/gtid_set (the "X/Y" string).
func saveCheckpointPG(db *sql.DB, state *pgStreamState, commitLSN uint64) error {
	lsnStr := pglogrepl.LSN(commitLSN).String()
	var lastEventTime any
	if state.lastEventTime.Valid {
		lastEventTime = state.lastEventTime.Time
	}
	// #959: bound the checkpoint write so a mid-statement stall surfaces as an
	// error within WriteTimeout instead of freezing the stream on TCP retransmit.
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	// caught_up_at (#2845): the moment in state.caughtUpAt on the index's
	// clock, as UTC_TIMESTAMP(6) minus how long ago it was, the way the MySQL
	// capture writes it (#2556). With none to write the interval is NULL, the
	// value is NULL, and the update arm keeps the stamp there is: the column
	// says when capture was LAST caught up.
	var caughtUpAgo any
	if !state.caughtUpAt.IsZero() {
		caughtUpAgo = max(time.Since(state.caughtUpAt).Microseconds(), 0)
	}
	// pg_capture_from_lsn (#2843): a first run writes where it started, an
	// unknown start as NULL, over whatever is there: a first run is one with
	// no checkpoint to resume, so a value already there is of a capture that
	// ended (cleared by a writer that left the column, such as an older
	// bintrail-pg reset), and keeping it would vouch for this one. A resume
	// keeps what the first run wrote.
	var captureFrom any
	if state.captureFrom != 0 {
		captureFrom = state.captureFrom
	}
	// pg_caught_up_source_at: the source's own clock for the moment
	// caught_up_at stamps, written with it and kept the same way. A stamp
	// the source gave no clock for (a standby that has replayed no
	// transaction) keeps the one there is, which stays true of its moment.
	var caughtUpSourceAt any
	if !state.caughtUpAt.IsZero() && !state.caughtUpSourceAt.IsZero() {
		caughtUpSourceAt = state.caughtUpSourceAt.UTC().Format("2006-01-02 15:04:05.000000")
	}
	// pg_checkpoint_event_id (#2756): written only by a save that follows a
	// transaction's end, NULL when the index holds no event up to the LSN.
	var checkpointEvent any
	if state.stampEvent && state.checkpointEvent != 0 {
		checkpointEvent = state.checkpointEvent
	}
	// capture_skips: the ledger rides every checkpoint, as on the MySQL path
	// (streamrun.saveCheckpoint). A nil ledger writes NULL, which the update
	// arm's COALESCE turns into "keep what is there", so no writer of a bare
	// state wipes counters a capture persisted.
	var captureSkips any
	if state.skips != nil {
		snap, err := state.skips.Snapshot()
		if err != nil {
			return fmt.Errorf("pgstreamrun: serialize capture-skip counters: %w", err)
		}
		captureSkips = snap
	}
	// pg_sent_through_at gets the same UTC_TIMESTAMP() as last_checkpoint
	// (one statement, one value). Verify trusts pg_sent_through_lsn only while
	// the two are equal, so a save by any writer that does not set it (an
	// older capture, bintrail-pg reset) leaves the position untrusted.
	args := []any{lsnStr, commitLSN, lsnStr, pgFlavor, state.eventsIndexed, lastEventTime, state.serverID,
		state.sentThrough, caughtUpAgo, captureFrom, caughtUpSourceAt, checkpointEvent, captureSkips,
		state.resumed, state.stampEvent}
	stmt := `INSERT INTO stream_state ` + checkpointColumns + ` VALUES (` + checkpointValues + `)
		ON DUPLICATE KEY UPDATE` + checkpointUpdate
	// A run of One saves only while it owns the capture (capture_owner.go),
	// checked in the save's own transaction. A state with no owner (tests that
	// drive the loop without One) saves as before.
	if state.owner != "" {
		if err := saveOwned(db, state.owner, stmt, args...); err != nil {
			if errors.Is(err, errCaptureOwnerChanged) {
				return err
			}
			return fmt.Errorf("pgstreamrun: save checkpoint at %s: %w", lsnStr, err)
		}
	} else if _, err := db.ExecContext(ctx, stmt, args...); err != nil {
		return fmt.Errorf("pgstreamrun: save checkpoint at %s: %w", lsnStr, err)
	}
	state.caughtUpAt, state.caughtUpSourceAt = time.Time{}, time.Time{}
	state.stampEvent = false
	return nil
}

// resolveStartLSN picks the start LSN: a saved checkpoint wins (idempotent resume);
// otherwise the explicit Config.StartLSN; otherwise 0 — on first run 0 is correct,
// the capturer creates the slot and starts from its ConsistentPoint.
func resolveStartLSN(saved *pgStreamState, flagLSN uint64, logger *slog.Logger) uint64 {
	if saved != nil {
		logger.Info("pgstreamrun: resuming from checkpoint", "lsn", pglogrepl.LSN(saved.lsn))
		return saved.lsn
	}
	if flagLSN != 0 {
		logger.Info("pgstreamrun: starting from configured LSN", "lsn", pglogrepl.LSN(flagLSN))
		return flagLSN
	}
	logger.Info("pgstreamrun: first run — starting from the slot's consistent point")
	return 0
}

// loadKnownState reads what DDL inference needs at start (#2441): the shapes
// a resend from the slot's position is compared against, and the inferred
// DROP/RENAME rows already recorded, which say where a table gave up a name.
func loadKnownState(indexDB *sql.DB, from uint64) (pgcapture.KnownState, error) {
	shapes, err := loadKnownShapes(indexDB, from)
	if err != nil {
		return pgcapture.KnownState{}, err
	}
	releases, err := loadKnownReleases(indexDB)
	if err != nil {
		return pgcapture.KnownState{}, err
	}
	return pgcapture.KnownState{Shapes: shapes, Releases: releases}, nil
}

// loadKnownReleases reads the inferred DROP TABLE and RENAME TABLE rows that
// carry the text (not a rename's pointer row under its new name): each says
// table OID gave up schema_name.table_name at binlog_pos.
func loadKnownReleases(indexDB *sql.DB) ([]pgcapture.KnownRelease, error) {
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	rows, err := indexDB.QueryContext(ctx, `
		SELECT schema_name, table_name, binlog_pos, LEFT(ddl_query, 600) FROM schema_changes
		WHERE ddl_type IN ('DROP TABLE', 'RENAME TABLE') AND ddl_query LIKE ?`,
		event.InferredDDLPrefix+"%")
	if err != nil {
		return nil, fmt.Errorf("pgstreamrun: load recorded table drops and renames: %w", err)
	}
	defer rows.Close()
	var out []pgcapture.KnownRelease
	for rows.Next() {
		var r pgcapture.KnownRelease
		var head string
		if err := rows.Scan(&r.Schema, &r.Table, &r.LSN, &head); err != nil {
			return nil, fmt.Errorf("pgstreamrun: scan recorded table drops and renames: %w", err)
		}
		oid, ok := inferredOID(head)
		if !ok {
			continue
		}
		if end := strings.Index(head, "*/"); end < 0 || strings.HasPrefix(strings.TrimSpace(head[end+2:]), "(same ") {
			continue // a pointer row: its table is the name taken, not given up
		}
		r.OID = oid
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgstreamrun: load recorded table drops and renames: %w", err)
	}
	return out, nil
}

// loadKnownShapes reads the stored shapes per table for DDL inference.
func loadKnownShapes(indexDB *sql.DB, from uint64) ([]pgcapture.KnownShape, error) {
	shapes, err := metadata.LoadPGShapes(context.Background(), indexDB, from)
	if err != nil {
		return nil, fmt.Errorf("pgstreamrun: load the last known table shapes: %w", err)
	}
	out := make([]pgcapture.KnownShape, len(shapes))
	for i, s := range shapes {
		k := pgcapture.KnownShape{OID: s.Relation.OID, Schema: s.Relation.Schema, Table: s.Relation.Table,
			SeenLSN: s.Relation.SeenLSN, SeenAt: s.Relation.SeenAt}
		for _, c := range s.Relation.Columns {
			k.Columns = append(k.Columns, pgcapture.ShapeColumn{Name: c.Name, TypeOID: c.TypeOID, TypeMod: c.TypeMod})
		}
		out[i] = k
	}
	return out, nil
}

// lastIndexedChange returns the newest indexed change to a table that
// committed before an LSN: the lower bound of a schema change when the stream
// has not decoded one since it started (#2441). The plain comparison uses
// idx_row_lookup; the BINARY one keeps the index's case-insensitive collation
// from answering for "A" when asked about a.
func lastIndexedChange(indexDB *sql.DB) func(schema, table string, beforeLSN uint64) (uint64, time.Time, bool, error) {
	return func(schema, table string, beforeLSN uint64) (uint64, time.Time, bool, error) {
		ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
		defer cancel()
		var lsn uint64
		var at time.Time
		err := indexDB.QueryRowContext(ctx, `
			SELECT end_pos, event_timestamp FROM binlog_events
			WHERE schema_name = ? AND table_name = ?
			  AND BINARY schema_name = ? AND BINARY table_name = ?
			  AND end_pos < ?
			ORDER BY event_timestamp DESC, event_id DESC
			LIMIT 1`, schema, table, schema, table, beforeLSN).Scan(&lsn, &at)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, time.Time{}, false, nil
		}
		if err != nil {
			return 0, time.Time{}, false, err
		}
		return lsn, at.UTC(), true, nil
	}
}

// inferredCounter recognises an inferred schema change (#2441) that is
// already in schema_changes, written before a restart made PostgreSQL resend
// the transaction that produced it.
//
// The same change is the same table OID at the same stream position with the
// same kind; a DROP and a RENAME of one OID at one position count as one kind
// (which of the two depends on the live catalog, read again on the resend).
// The text is not compared: a resend can word the same change differently.
// One transaction can change one table twice the same way (two ALTERs), so
// existence is not enough: the n-th such change of a transaction is a resend
// only when the index already holds more than n-1 of them. A resend emits
// them in the same order. Other DDL markers are not checked here: a
// TRUNCATE of the transaction at the saved position is not recorded again
// (resendHeldMarker), and one past it, recorded before a crash and sent again,
// stays a benign duplicate, as before.
type inferredCounter struct{ emitted map[string]int }

func (c *inferredCounter) reset() { c.emitted = nil }

func inferredFamily(k event.DDLKind) string {
	if k == event.DDLDropTable || k == event.DDLRenameTable {
		return "gone"
	}
	return string(k)
}

func (c *inferredCounter) recorded(indexDB *sql.DB, ev event.Event) (bool, error) {
	if !strings.HasPrefix(ev.DDLQuery, event.InferredDDLPrefix) {
		return false, nil
	}
	oid, ok := inferredOID(ev.DDLQuery)
	if !ok {
		return false, nil
	}
	// The row that carries the text: the first table's (a rename writes a
	// second row, under the new name, that points at it).
	sch, tbl := ev.Schema, ev.Table
	if len(ev.DDLTables) > 0 {
		sch, tbl = ev.DDLTables[0].Schema, ev.DDLTables[0].Table
	}
	fam := inferredFamily(ev.DDLType)
	key := fmt.Sprintf("%d/%d/%s", ev.EndPos, oid, fam)
	if c.emitted == nil {
		c.emitted = map[string]int{}
	}
	before := c.emitted[key]
	c.emitted[key] = before + 1

	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	rows, err := indexDB.QueryContext(ctx, `
		SELECT ddl_type FROM schema_changes
		WHERE binlog_pos = ? AND binlog_file = ?
		  AND BINARY schema_name = ? AND BINARY table_name = ?
		  AND ddl_query LIKE ?`,
		ev.EndPos, ev.BinlogFile, sch, tbl, fmt.Sprintf("%s oid=%d;%%", event.InferredDDLPrefix, oid))
	if err != nil {
		return false, err
	}
	defer rows.Close()
	held := 0
	for rows.Next() {
		var kind string
		if err := rows.Scan(&kind); err != nil {
			return false, err
		}
		if inferredFamily(event.DDLKind(kind)) == fam {
			held++
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	return held > before, nil
}

// inferredOID reads the table OID from an inferred row's marker.
func inferredOID(q string) (uint32, bool) {
	rest := strings.TrimPrefix(q, event.InferredDDLPrefix)
	f, _, _ := strings.Cut(strings.TrimSpace(rest), ";")
	v, found := strings.CutPrefix(f, "oid=")
	if !found {
		return 0, false
	}
	n, err := strconv.ParseUint(v, 10, 32)
	return uint32(n), err == nil && n != 0
}

// saveFirstRunPG is the save of a run that has no position to save
// (firstRunSave). acked, when not 0, is how far it is about to acknowledge
// its slot, written to pg_slot_acked_lsn (#3599); 0 keeps what is there.
//
// It writes the walsender's sent position to pg_sent_through_lsn, with
// pg_sent_through_at and last_checkpoint on one UTC_TIMESTAMP(), the rule the
// readers of that position hold it to, and the caught-up moment in
// state.caughtUpAt, when there is one, as saveCheckpointPG writes it (#3915).
//
// And it writes where this capture started reading its source from, to
// pg_capture_from_lsn (#2843), which a reader needs before it takes the sent
// position for proof that a snapshot misses nothing: a snapshot whose changes
// start before it has a gap no empty index shows. That is where its slot
// started (pg_slot_from_lsn, which recordAttached wrote before anything was
// received, and kept from an earlier run that read the same slot and saved no
// position either), or from, where this run started, when the index records
// no start of the slot.
//
// It leaves the position as it is: a row it creates has position 0, which
// loadStreamStatePG reads as no checkpoint, so the next run is a first run
// still.
func saveFirstRunPG(db *sql.DB, state *pgStreamState, acked, from uint64) error {
	var ackedLSN, caughtUpAgo, caughtUpSourceAt any
	if acked != 0 {
		ackedLSN = acked
	}
	if !state.caughtUpAt.IsZero() {
		caughtUpAgo = max(time.Since(state.caughtUpAt).Microseconds(), 0)
		if !state.caughtUpSourceAt.IsZero() {
			caughtUpSourceAt = state.caughtUpSourceAt.UTC().Format("2006-01-02 15:04:05.000000")
		}
	}
	stmt := `INSERT INTO stream_state (id, mode, flavor, server_id, last_checkpoint, pg_slot_acked_lsn,
			pg_sent_through_lsn, pg_sent_through_at, caught_up_at, pg_caught_up_source_at, pg_capture_from_lsn)
		VALUES (1, 'gtid', ?, ?, UTC_TIMESTAMP(), ?, ?, UTC_TIMESTAMP(),
			UTC_TIMESTAMP(6) - INTERVAL ? MICROSECOND, ?, ?)
		ON DUPLICATE KEY UPDATE
			last_checkpoint = UTC_TIMESTAMP(),
			pg_capture_from_lsn = COALESCE(pg_slot_from_lsn, VALUES(pg_capture_from_lsn)),
			pg_slot_acked_lsn = COALESCE(VALUES(pg_slot_acked_lsn), pg_slot_acked_lsn),
			pg_sent_through_lsn = VALUES(pg_sent_through_lsn),
			pg_sent_through_at = UTC_TIMESTAMP(),
			caught_up_at = COALESCE(VALUES(caught_up_at), caught_up_at),
			pg_caught_up_source_at = COALESCE(VALUES(pg_caught_up_source_at), pg_caught_up_source_at)`
	args := []any{pgFlavor, state.serverID, ackedLSN, state.sentThrough, caughtUpAgo, caughtUpSourceAt, from}
	what := fmt.Sprintf("pgstreamrun: save how far a capture with no position yet has read its source (%s)", pglogrepl.LSN(state.sentThrough))
	if state.owner != "" {
		if err := saveOwned(db, state.owner, stmt, args...); err != nil {
			if errors.Is(err, errCaptureOwnerChanged) {
				return err
			}
			return fmt.Errorf("%s: %w", what, err)
		}
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
		defer cancel()
		if _, err := db.ExecContext(ctx, stmt, args...); err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
	}
	state.caughtUpAt, state.caughtUpSourceAt = time.Time{}, time.Time{}
	return nil
}
