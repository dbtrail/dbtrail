package shim

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// This file holds the WIRE-NEUTRAL time-travel seam (#1008). The single-row
// _flashback / _snapshot resolve — fetch → ENUM/SET epoch map → ApplyAt fold —
// produces a plain `map[string]any` row image and a `[]string` column order.
// Neither depends on the MySQL wire protocol, so a second front-end (the
// PostgreSQL wire server in internal/pgshim) reuses these methods verbatim and
// inherits, for free, the ENUM/SET mapping (#472/#475), the residual-TOAST
// refusal (#592), the transaction-atomic cut (#988), and the #1007 PostgreSQL
// _snapshot baseline fold. Only the FINAL render (image → *mysql.Result) stays
// MySQL-typed, in handler.go; the pgwire front-end renders the same image to
// RowDescription/DataRow.
//
// Errors are returned in a wire-neutral shape too: a fetch / coverage failure
// comes back as a *ResolveError carrying a protocol-independent Class, so each
// front-end maps it to its own error code (MySQL 1526/1317/1105 here; PG
// SQLSTATE in pgshim) without re-classifying. A data-fault from ApplyAt or the
// baseline read (e.g. a residual TOAST marker) comes back RAW so it lands on the
// "internal fault" branch of every front-end.

// ResolveErrClass classifies a single-row resolve failure independent of the
// wire protocol. It mirrors the branches wrapFetchError has always drawn.
type ResolveErrClass int

const (
	// ResolveFault is an internal / server-side fault (index-DB outage,
	// archive S3 error, a resultset-build bug). MySQL → ER_UNKNOWN_ERROR
	// (1105); PG → SQLSTATE XX000 internal_error.
	ResolveFault ResolveErrClass = iota
	// ResolveGap is a coverage gap: the AS OF instant falls in a
	// rotated-but-unarchived hole the index no longer retains. MySQL →
	// ER_NO_PARTITION_FOR_GIVEN_VALUE (1526); PG → SQLSTATE 22023.
	ResolveGap
	// ResolveTimeout is a per-query deadline (QueryTimeout) expiry. MySQL →
	// ER_QUERY_INTERRUPTED (1317); PG → SQLSTATE 57014 query_canceled.
	ResolveTimeout
	// ResolveCanceled is a client-disconnect / shutdown cancel. MySQL →
	// ER_QUERY_INTERRUPTED (1317); PG → SQLSTATE 57014.
	ResolveCanceled
	// ResolveNoSnapshot is a single-row _snapshot with a snapshot location
	// configured and no snapshot of the table at or before the AS OF instant
	// (#2678). MySQL → ER_NO_PARTITION_FOR_GIVEN_VALUE (1526), the full-table
	// path's code for the same cause (#822); PG → SQLSTATE 22023.
	ResolveNoSnapshot
)

// ResolveError wraps a classified single-row resolve failure so both wire
// front-ends map it to their own protocol code without re-running the
// gap/deadline/cancel classification. Unwrap exposes the underlying error for
// errors.Is/As.
type ResolveError struct {
	Class ResolveErrClass
	QType QueryType
	Err   error
}

func (e *ResolveError) Error() string { return fmt.Sprintf("resolve %s: %s", e.QType, e.Err) }
func (e *ResolveError) Unwrap() error { return e.Err }

// classifyFetchError reproduces wrapFetchError's classification but returns a
// wire-neutral *ResolveError instead of a *mysql.MyError, so the pgwire
// front-end reuses it. A coverage gap wins first (it is a client-input concern
// distinct from an internal failure); then, if the query context is already
// dead, its error takes over regardless of what the driver surfaced (go-mysql
// wraps ctx.Err() but sqlmock and the DuckDB archive path return their own
// cancellation sentinels, and the wire code must reflect WHY the query died, not
// which driver noticed first). The discarded underlying error is logged (Warn)
// before it is overwritten so an operator can still find the real cause; nil
// logger is a no-op.
func classifyFetchError(ctx context.Context, qType QueryType, err error, logger *slog.Logger) *ResolveError {
	var gapErr *query.GapError
	if errors.As(err, &gapErr) {
		return &ResolveError{Class: ResolveGap, QType: qType, Err: gapErr}
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		if logger != nil && !errors.Is(err, ctxErr) {
			logger.Warn("shim: query context ended before fetch returned; discarding underlying error from the wire response",
				"query_type", qType, "ctx_err", ctxErr, "underlying_err", err)
		}
		err = ctxErr
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &ResolveError{Class: ResolveTimeout, QType: qType, Err: err}
	}
	if errors.Is(err, context.Canceled) {
		return &ResolveError{Class: ResolveCanceled, QType: qType, Err: err}
	}
	return &ResolveError{Class: ResolveFault, QType: qType, Err: err}
}

// mysqlResolveError maps a classified *ResolveError to the MySQL wire error the
// client sees. The messages are byte-identical to the pre-#1008 wrapFetchError
// so no MySQL behaviour changes.
func mysqlResolveError(rerr *ResolveError) error {
	switch rerr.Class {
	case ResolveGap:
		// %s (not .Error()) so a would-be &ResolveError{Class: ResolveGap} with a
		// nil Err formats safely instead of panicking — the PG renderer's Gap
		// branch is already nil-robust this way. Byte-identical for the reachable
		// case (classifyFetchError always sets a non-nil Err).
		return mysql.NewError(mysql.ER_NO_PARTITION_FOR_GIVEN_VALUE,
			fmt.Sprintf("resolve %s: %s", rerr.QType, rerr.Err))
	case ResolveNoSnapshot:
		return mysql.NewError(mysql.ER_NO_PARTITION_FOR_GIVEN_VALUE,
			fmt.Sprintf("resolve %s: %s", rerr.QType, rerr.Err))
	case ResolveTimeout:
		return mysql.NewError(mysql.ER_QUERY_INTERRUPTED, fmt.Sprintf(
			"resolve %s: query exceeded the shim's --query-timeout and was aborted; narrow the AS OF range, filter by PK, or raise --query-timeout", rerr.QType))
	case ResolveCanceled:
		return mysql.NewError(mysql.ER_QUERY_INTERRUPTED, fmt.Sprintf(
			"resolve %s: query canceled (client disconnected or shim shutting down)", rerr.QType))
	default:
		return fmt.Errorf("resolve %s: %w", rerr.QType, rerr.Err)
	}
}

// mysqlRenderErr maps a resolve error to the MySQL wire: a *ResolveError goes
// through mysqlResolveError; a raw data-fault (ApplyAt / baseline read) passes
// through unchanged so go-mysql/server emits ER_UNKNOWN_ERROR (1105) with the
// original message — exactly what the pre-#1008 single-row paths did. The one
// exception is a binlog-renumbering refusal (#2174), which gets the code of
// the other unreadable-history refusals (renumberedRefusal).
func mysqlRenderErr(err error) error {
	var rerr *ResolveError
	if errors.As(err, &rerr) {
		return mysqlResolveError(rerr)
	}
	return renumberedRefusal(err)
}

// ResolveFlashbackRow resolves a single-row _flashback query (binlog-only) to
// its row image at q.AsOf, independent of the wire protocol. A nil map means the
// row did not exist at AsOf (never created, or its latest surviving event was a
// DELETE) — the caller renders a zero-row resultset. q MUST be a single-row
// query (q.PKColumn != ""); routing the full-table shape (PKColumn == "") is the
// caller's responsibility. Errors: a fetch/coverage failure is a *ResolveError;
// an ApplyAt data-fault (residual TOAST marker, #592) is raw.
//
// The MySQL renderer (runPointInTime) and the pgwire renderer share this method,
// so the transaction-atomic cut (#988), the raw-vs-encoded PK routing (#826),
// and the ENUM/SET epoch mapping (#472/#475) live in exactly one place.
//
// The row's changes are folded in binary log order where the index can show
// it (#2156); where it cannot, the statement-time answer stands and the note
// is logged. The MySQL renderer also hands it to the client (SHOW WARNINGS)
// through resolveFlashbackRow.
func (h *Handler) ResolveFlashbackRow(ctx context.Context, q TimeTravelQuery) (map[string]any, error) {
	// The recorded changes alone: refused over any change of the table a
	// PostgreSQL capture dropped (reconstruct.CheckPGPastRead).
	if err := reconstruct.CheckPGPastRead(ctx, h.indexDB, q.Schema, q.Table, baseline.DumpMetadata{}); err != nil {
		return nil, err
	}
	image, notes, err := h.resolveFlashbackRow(ctx, q, false)
	for _, n := range notes {
		h.logOrderNote(q, n)
	}
	return image, err
}

// resolveFlashbackRow is ResolveFlashbackRow, with its notes returned for the
// caller to deliver: the order note (#2156) and what a narrowing ALTER check
// could not check (#2750). Empty when there is none. mysqlText is set by the
// MySQL port: its FLOAT and DOUBLE values are then read at the precision
// they were captured with (typeEventFloats), which the PostgreSQL port does
// not want, since it prints the stored JSON text as it is.
func (h *Handler) resolveFlashbackRow(ctx context.Context, q TimeTravelQuery, mysqlText bool) (map[string]any, []string, error) {
	opts := query.Options{
		Schema: q.Schema,
		Table:  q.Table,
		Until:  &q.AsOf,
	}
	// q.PKValue may legitimately be "" (`WHERE name = ''` against a NOT-NULL
	// string PK). buildQuery DISABLES the PK filter when Options.PKValues == "",
	// which would fold every event for the WHOLE TABLE onto one state — a silent
	// wrong answer. Route "" through PKValuesIn (`pk_values IN (?)`), which keeps
	// the fetch scoped to the one row; keep the pk_hash fast path otherwise.
	// q.PKValue is raw/unescaped (#826); pk_values is event.BuildPKValues-
	// encoded, so re-encode it (eventPKValue).
	encoded := h.eventPKValue(q)
	if q.PKValue != "" {
		opts.PKValues = encoded
	} else {
		opts.PKValuesIn = []string{encoded}
	}
	// A table the newest snapshot leaves out for a column of an extension
	// type (#3467): its rows stop at the ALTER that added the column.
	if err := h.extensionTypeExclusion(q.Schema, q.Table, "the row is not read"); err != nil {
		return nil, nil, err
	}
	engine := query.New(h.indexDB)
	rows, _, err := reconstruct.FetchEventsAtomic(ctx, h.indexDB, engine, query.FetchMergedOptions{
		Opts:           opts,
		DBName:         h.cfg.IndexDBName,
		NoArchive:      h.cfg.NoArchive,
		AllowGaps:      h.cfg.AllowGaps,
		ArchiveFetcher: h.archiveFetcher,
	}, q.AsOf)
	if err != nil {
		return nil, nil, classifyFetchError(ctx, q.Type, err, h.logger)
	}
	// Rows a build before #3467 stored for a column of an extension type.
	if err := reconstruct.CheckExtensionTypeRows(ctx, h.indexDB, q.Schema, q.Table, rows, "the row is not read"); err != nil {
		return nil, nil, err
	}

	// ENUM/SET ordinals → labels (#472/#475) BEFORE the fold: ApplyAt replaces
	// the image wholesale per event, so pre-mapped events make the final state
	// carry labels the way the live table did when the event happened.
	h.mapEventImages(q.Schema, q.Table, rows)
	if mysqlText {
		// The MySQL port prints a FLOAT or DOUBLE cell by its type (#2851):
		// read each value at the precision it was captured with.
		h.typeEventFloats(q.Schema, q.Table, rows)
	}
	image, ordered, note, err := foldRowInBinlogOrder(nil, rows, q.AsOf, query.BinlogOrderProof(ctx, h.indexDB))
	if err != nil {
		// Residual unchanged-TOAST marker (#592) — a capture-invariant
		// violation, i.e. a server-side data fault. Raw error → the caller's
		// "internal fault" branch. Refusing beats serving the marker's JSON.
		return nil, nil, err
	}
	notes := nonEmptyNotes(note)
	if len(image) == 0 {
		// Row never existed at AsOf (no event in the window), or its latest
		// surviving event was a DELETE. A non-DELETE tail that folds to empty is
		// a corrupt/partial row image — surfaced as a Warn, not silently.
		h.warnCorruptImageDrop(q.Schema, q.Table, ordered)
		return nil, notes, nil
	}
	// An ALTER that narrowed a column's character set after the row's last
	// change wrote '?' for what the new set cannot hold, with no row event
	// (#2750). The window starts at the row's oldest change read: an ALTER
	// before it cannot have touched a value any of them wrote.
	changes := make([]*query.ResultRow, len(ordered))
	for i := range ordered {
		changes[i] = &ordered[i]
	}
	if win, ok := reconstruct.ChangesWindow(changes, q.AsOf); ok {
		narrowings, err := reconstruct.FindCharsetNarrowings(ctx, h.indexDB, q.Schema, q.Table, win)
		if err != nil {
			return nil, nil, err
		}
		if err := narrowings.CheckChangesFold(ordered, q.AsOf); err != nil {
			return nil, nil, err
		}
		notes = append(notes, narrowings.Notes()...)
	}
	return image, notes, nil
}

// foldRowInBinlogOrder folds ONE row's changes onto initial as of asOf, in
// the order the source's binary log holds them where that can be established
// (#2156), and returns the state, the changes in the order folded, and the
// note owed to the reader ("" when there is none).
//
// The changes come in (event_timestamp, event_id) order, and event_timestamp
// is the time a change's STATEMENT STARTED: when session B waits on a row
// lock A holds, A is in the binary log first and carries the later time, and
// folded as fetched the row ends on A's value where the database holds B's.
// reconstruct.EventsInBinlogOrder is the rule single-row `reconstruct` uses
// (#2162): the cut stays at asOf by statement time, then query.OrderByBinlog.
//
// The note is for a row whose order could not be established where the two
// orders may differ (query.BinlogOrder.MayDiffer): the answer is then the
// statement-time one, as before. A reordered row gets no note, as in the
// full-table `_snapshot` read: the shim has no "AS OF was given" to tell
// apart from "AS OF is now", which is what reconstruct.PastCutWarning keys
// on, and the limit of a cut by statement time is in docs/time-travel-sql.md.
//
// rows is not modified. idsFollowBinlog is query.BinlogOrderProof.
func foldRowInBinlogOrder(initial map[string]any, rows []query.ResultRow, asOf time.Time,
	idsFollowBinlog func([]query.ResultRow) query.IDProof) (map[string]any, []query.ResultRow, string, error) {
	ordered, order := reconstruct.EventsInBinlogOrder(rows, asOf, idsFollowBinlog)
	note := ""
	if order.MayDiffer(ordered) {
		note = "order of changes unproven: " + order.RowReason() +
			". The row was taken at its changes in the order their statements started, which may be wrong for a row two sessions changed at once."
	}
	state, err := reconstruct.ApplyAt(initial, ordered, asOf)
	return state, ordered, note, err
}

// checkPGPastRead is reconstruct.CheckPGPastRead for a single-row _snapshot
// read on the PostgreSQL port, over the footer of the snapshot the read
// folds from (none known: the recorded changes alone). ResolveSnapshotRow
// and ResolveFlashbackRow are the PostgreSQL port's seam; the MySQL port does
// not come through them.
func (h *Handler) checkPGPastRead(ctx context.Context, q TimeTravelQuery) error {
	if query.SourceFlavor(h.indexDB) != "postgres" {
		return nil
	}
	var md baseline.DumpMetadata
	if h.baselineSource() != "" || h.cfg.FindBaseline != nil {
		if path, _, _, err := h.findBaseline(ctx, q.Schema, q.Table, q.AsOf); err == nil {
			if m, merr := baseline.ReadParquetMetadataAny(ctx, path); merr == nil {
				md = m
			}
		}
	}
	return reconstruct.CheckPGPastRead(ctx, h.indexDB, q.Schema, q.Table, md)
}

// logOrderNote logs the order note of a single-row read (#2156) for a
// front-end with no place to hand it to the client.
func (h *Handler) logOrderNote(q TimeTravelQuery, note string) {
	if note != "" {
		h.logger.Warn(q.Type.String()+": "+note, "schema", q.Schema, "table", q.Table)
	}
}

// ResolveSnapshotRow resolves a single-row _snapshot query (baseline-aware) to
// its row image at q.AsOf, independent of the wire protocol. With no usable
// baseline source it degrades to the binlog-only ResolveFlashbackRow — the same
// fallback the MySQL path drew. A nil map means the row did not exist at AsOf.
// Errors follow the same neutral shape as ResolveFlashbackRow.
//
// This carries the #1007 PostgreSQL fix (the flavor bypass at
// baselinePKStringMatchable): a PG source's empty DATA_TYPE token would
// otherwise silently degrade every PG _snapshot to binlog-only. Because the fix
// lives here, the pgwire front-end inherits it for free — a second renderer must
// NOT re-derive it.
func (h *Handler) ResolveSnapshotRow(ctx context.Context, q TimeTravelQuery) (map[string]any, error) {
	if err := h.checkPGPastRead(ctx, q); err != nil {
		return nil, err
	}
	state, notes, err := h.resolveSnapshotRow(ctx, q, false)
	for _, n := range notes {
		h.logOrderNote(q, n)
	}
	return state, err
}

// resolveSnapshotRow is ResolveSnapshotRow, with its notes returned for the
// caller to deliver, as resolveFlashbackRow: the binlog numbering check's
// when it could not tell (#2186), then the order note (#2156). mysqlText is
// set by the MySQL port, as for resolveFlashbackRow.
func (h *Handler) resolveSnapshotRow(ctx context.Context, q TimeTravelQuery, mysqlText bool) (map[string]any, []string, error) {
	src := h.baselineSource()
	if src == "" {
		h.logger.Debug("shim: _snapshot has no baseline source configured; using binlog-only path",
			"schema", q.Schema, "table", q.Table)
		return withNotes(h.resolveFlashbackRow(ctx, q, mysqlText))
	}

	// Guard the PK type before attempting a baseline match. ReadBaselineRow
	// binds q.PKValue as a string against the typed Parquet column and relies on
	// DuckDB's implicit coercion; only types whose Parquet representation coerces
	// cleanly from a string literal are safe here (see baselinePKStringMatchable),
	// so for the rest we fall back to binlog-only with a signal.
	dataType, ok := h.pkDataType(q.Schema, q.Table, q.PKColumn)
	if !ok {
		h.logger.Debug("shim: _snapshot cannot resolve PK type; using binlog-only path",
			"schema", q.Schema, "table", q.Table, "pk_column", q.PKColumn)
		return withNotes(h.resolveFlashbackRow(ctx, q, mysqlText))
	}
	// PostgreSQL baselines store every column as raw pgoutput text (#593), so
	// ReadBaselineRow's string-bound match is a string-identity join that can
	// only recover the right row or find nothing. The MySQL DATA_TYPE token is
	// empty for a PG source (PG records pg_type_oid), so without this flavor
	// bypass every PG _snapshot would silently degrade to binlog-only and the
	// baseline fold the docs promise would never run (#1006/#1007). The flavor
	// read is short-circuited so the MySQL hot path never pays for it.
	if !baselinePKStringMatchable(dataType) {
		if flavor := query.SourceFlavor(h.indexDB); flavor != "postgres" {
			if dataType == "" {
				h.logger.Warn("shim: _snapshot could not confirm a postgres source flavor (stream_state read empty or failed); "+
					"baseline fold skipped, using binlog-only path — a row untouched within the binlog window will read as absent",
					"schema", q.Schema, "table", q.Table, "pk_column", q.PKColumn, "flavor", flavor)
			} else {
				h.logger.Warn("shim: _snapshot PK type not safe for baseline lookup; using binlog-only path",
					"schema", q.Schema, "table", q.Table, "pk_column", q.PKColumn, "pk_type", dataType)
			}
			return withNotes(h.resolveFlashbackRow(ctx, q, mysqlText))
		}
	}

	// Stale-fallback warning (#466) discarded here — see the full-table path.
	// Pinned until the row has been read and folded (#2691).
	baselinePath, snapshotTime, _, release, err := reconstruct.FindPinned(ctx, h.findBaseline, h.cfg.PinBaseline,
		q.Schema, q.Table, q.AsOf, "a _snapshot query")
	defer release()
	if err != nil {
		if errors.Is(err, reconstruct.ErrNoBaseline) {
			// A location is configured and holds no snapshot of this table
			// at or before AsOf (the moment is older than the oldest snapshot
			// kept, or the table was created after the last one). Answering
			// from the recorded changes alone would say "no such row" for a
			// row that existed and that no change touched inside the retained
			// window: a wrong answer the caller cannot tell from a right one.
			// It was reachable before, and the local folder now reaches back
			// the count times the schedule, not an hour (#2678), so it is
			// refused, as the full-table shape is (#822). With NO location
			// configured the answer stays changes-only, as documented.
			return nil, nil, &ResolveError{Class: ResolveNoSnapshot, QType: q.Type,
				Err: errors.New(h.noBaselineWhy(ctx, q.Schema, q.Table, q.AsOf))}
		}
		// A real baseline-source failure (unreadable dir, S3 outage) is a
		// server-side fault: raw error → the caller's "internal fault" branch.
		return nil, nil, err
	}

	// Refuse if a TRUNCATE/DROP/RENAME hit this table in the window: same blind
	// spot as the full-table path — no row events to invalidate the baseline
	// image, so the row would silently resolve as if it still existed (#764).
	// The baseline's position is read here, ahead of the fetch that also
	// takes it: the check places a statement indexed late by it (#1912).
	sincePos, ddlMark, eventMark, delta := snapshotAnchor(ctx, baselinePath, h.logger, q.Schema, q.Table, snapshotTime)
	if err := h.deltaRefusal(delta); err != nil {
		return nil, nil, err
	}
	ddlWin := reconstruct.DDLWindow{Since: snapshotTime, Until: q.AsOf, Anchor: sincePos, Mark: ddlMark}
	if err := reconstruct.CheckDestructiveDDL(ctx, h.indexDB, q.Schema, q.Table, ddlWin); err != nil {
		return nil, nil, err
	}
	numberingNote, err := h.checkSnapshotNumbering(ctx, q, snapshotTime, sincePos, eventMark)
	if err != nil {
		return nil, nil, err
	}

	// q.PKValue is passed RAW here — Parquet baseline rows store actual column
	// values, not event.BuildPKValues-encoded pk_values, so this seam must NOT
	// apply event.EscapePKValue (unlike the delta fetch below). The one PK meta
	// passed is for a MariaDB UUID/INET key: ReadBaselineRow re-spells the
	// value as the text the baseline holds (the client may write another
	// spelling MariaDB accepts). Binary-family PKs never reach this call
	// (baselinePKStringMatchable routed them to the binlog-only path above),
	// so the fixed BINARY(n) pad-and-retry (#1157) has nothing to reconcile.
	pkMetas := []metadata.ColumnMeta{{Name: q.PKColumn, DataType: dataType, IsPK: true}}
	baselineRow, err := reconstruct.ReadBaselineRow(ctx, baselinePath, map[string]string{q.PKColumn: q.PKValue}, pkMetas)
	if err != nil {
		return nil, nil, err
	}

	opts := delta.apply(query.Options{
		Schema: q.Schema,
		Table:  q.Table,
		Until:  &q.AsOf,
	})
	// Delta fetch matches binlog_events.pk_values (BuildPKValues-encoded), so
	// re-encode with EscapePKValue — the mirror of the raw ReadBaselineRow match
	// above (#826). The empty-string PK routes through PKValuesIn for the same
	// reason as ResolveFlashbackRow.
	encoded := eventPKValueTyped(q, dataType, true)
	if q.PKValue != "" {
		opts.PKValues = encoded
	} else {
		opts.PKValuesIn = []string{encoded}
	}
	// A table the newest snapshot leaves out for a column of an extension
	// type (#3467): its rows stop at the ALTER that added the column.
	if err := h.extensionTypeExclusion(q.Schema, q.Table, "the row is not read"); err != nil {
		return nil, nil, err
	}
	engine := query.New(h.indexDB)
	rows, _, err := reconstruct.FetchEventsAtomic(ctx, h.indexDB, engine, query.FetchMergedOptions{
		Opts:           opts,
		DBName:         h.cfg.IndexDBName,
		NoArchive:      h.cfg.NoArchive,
		AllowGaps:      h.cfg.AllowGaps,
		ArchiveFetcher: h.archiveFetcher,
	}, q.AsOf)
	if err != nil {
		return nil, nil, classifyFetchError(ctx, q.Type, err, h.logger)
	}
	// Rows a build before #3467 stored for a column of an extension type.
	if err := reconstruct.CheckExtensionTypeRows(ctx, h.indexDB, q.Schema, q.Table, rows, "the row is not read"); err != nil {
		return nil, nil, err
	}

	h.mapEventImages(q.Schema, q.Table, rows)
	if mysqlText {
		h.typeEventFloats(q.Schema, q.Table, rows)
	}
	state, ordered, note, err := foldRowInBinlogOrder(baselineRow, rows, q.AsOf, query.BinlogOrderProof(ctx, h.indexDB))
	if err != nil {
		return nil, nil, err
	}
	notes := nonEmptyNotes(numberingNote, note)
	if len(state) == 0 {
		h.warnCorruptImageDrop(q.Schema, q.Table, ordered)
		return nil, notes, nil
	}
	// An ALTER in the window that narrowed a column's character set wrote '?'
	// for what the new set cannot hold, with no row event (#2750). Read only
	// for a row there is to return: a lookup that finds nothing pays nothing.
	narrowings, err := reconstruct.FindCharsetNarrowings(ctx, h.indexDB, q.Schema, q.Table, ddlWin)
	if err != nil {
		return nil, nil, err
	}
	if err := narrowings.CheckFold(baselineRow, ordered, q.AsOf); err != nil {
		return nil, nil, err
	}
	return state, append(notes, narrowings.Notes()...), nil
}

// withNotes is a binlog-only answer (resolveFlashbackRow) as
// resolveSnapshotRow returns it.
func withNotes(image map[string]any, notes []string, err error) (map[string]any, []string, error) {
	return image, notes, err
}

// ColumnsFor returns the wire column list for a single-row time-travel result,
// independent of the wire protocol. An explicit projection (q.Columns) is used
// verbatim; otherwise the table's newest-snapshot DDL order, with any image-only
// keys (e.g. a column dropped since AsOf, #600) appended. A nil/empty image (row
// absent at AsOf) yields the snapshot order alone, so a zero-row resultset still
// carries the real column names.
func (h *Handler) ColumnsFor(image map[string]any, q TimeTravelQuery) []string {
	if q.Columns != nil {
		return q.Columns
	}
	if h.group != nil {
		return h.groupColumnsFor(q)
	}
	ddl := h.columnOrderFor(q.Schema, q.Table)
	if len(image) == 0 {
		return ddl
	}
	return orderColumns(image, ddl)
}

// PKColumnCheck reports whether q's WHERE column is a safe single-column PK
// match, independent of the wire protocol (#296/#821). reject == true means the
// query must be refused and msg carries the reason; each front-end wraps msg in
// its own syntax-error code (MySQL ER_PARSE_ERROR 1064; PG SQLSTATE 42601). The
// full-table shape (PKColumn == "") and a nil resolver are permissive here, as
// they were in the original validatePKColumn.
func (h *Handler) PKColumnCheck(q TimeTravelQuery) (msg string, reject bool) {
	if h.group != nil {
		return h.groupPKColumnCheck(q)
	}
	if q.PKColumn == "" {
		return "", false
	}
	if h.resolverFn == nil {
		return "", false
	}
	r, err := h.resolverCache.get(time.Now, resolverCacheTTL, h.resolverFn, h.logger)
	if err != nil {
		// Cannot confirm q.PKColumn is the table's PK. A column-qualified WHERE
		// is guaranteed here (the full-table shape returned above), so fail loud
		// rather than join the literal against pk_values and risk the wrong row
		// (#821). ErrNoSnapshots (benign first-install state) still can't verify
		// the PK, so it rejects too — only the no-WHERE full-table path is exempt.
		reason := "schema_snapshots lookup failed"
		if errors.Is(err, metadata.ErrNoSnapshots) {
			reason = "no schema snapshots available yet"
		}
		h.logger.Warn("shim: cannot verify PK column; rejecting column-qualified WHERE",
			"err", err, "reason", reason, "schema", q.Schema, "table", q.Table, "pk_column", q.PKColumn)
		return fmt.Sprintf(
			"cannot verify WHERE column %s is the primary key of %s.%s (%s); refusing to run so a non-PK WHERE cannot silently return the wrong row",
			q.PKColumn, q.Schema, q.Table, reason,
		), true
	}
	tm, err := r.Resolve(q.Schema, q.Table)
	if reason, left := r.ExclusionReason(q.Schema, q.Table); err != nil && left && metadata.IsExtensionTypeReason(reason) {
		// The table IS in a snapshot; it is left out for a column of an
		// extension type (#3467), and that is what the client is told.
		return metadata.ExtensionTypeRefusalError(q.Schema, q.Table, reason, "the row is not read").Error(), true
	}
	if err != nil {
		h.logger.Warn("shim: table not in any snapshot; rejecting column-qualified WHERE",
			"err", err, "schema", q.Schema, "table", q.Table, "pk_column", q.PKColumn)
		return fmt.Sprintf(
			"cannot verify WHERE column %s is the primary key of %s.%s (table not present in any indexed snapshot); refusing to run so a non-PK WHERE cannot silently return the wrong row",
			q.PKColumn, q.Schema, q.Table,
		), true
	}
	if len(tm.PKColumns) == 0 {
		return fmt.Sprintf(
			"%s.%s has no primary key declared in the indexed snapshot; cannot resolve %s by PK",
			q.Schema, q.Table, q.Type,
		), true
	}
	if len(tm.PKColumns) > 1 {
		return fmt.Sprintf(
			"%s.%s has a composite primary key (%s); WHERE %s = <value> shape supports only single-column PKs",
			q.Schema, q.Table, strings.Join(tm.PKColumns, ", "), q.PKColumn,
		), true
	}
	// In another case it is the key too, unless the table has a column of
	// that very name (PostgreSQL can hold both).
	if name, _ := matchColumn(columnNames(tm), q.PKColumn); name != tm.PKColumns[0] {
		return fmt.Sprintf(
			"WHERE column must be the primary key of %s.%s (expected %s, got %s)",
			q.Schema, q.Table, tm.PKColumns[0], q.PKColumn,
		), true
	}
	return "", false
}

// eventPKValue spells q.PKValue the way binlog_events.pk_values stores it.
// For most keys that is event.EscapePKValue of the raw value (#826). A MariaDB
// UUID/INET4/INET6 key is stored as its captured bytes (metadata.MapRow pads
// them to full width, #1944), while the client writes text, in any spelling
// MariaDB accepts; that text is parsed to the bytes and spelled by
// event.BuildPKValues. Text that is not a value of the type is left as typed,
// so it matches nothing, as it would on the server.
func (h *Handler) eventPKValue(q TimeTravelQuery) string {
	dt, ok := h.pkDataType(q.Schema, q.Table, q.PKColumn)
	return eventPKValueTyped(q, dt, ok)
}

// eventPKValueTyped is eventPKValue with the PK type already resolved, so a
// caller that gated on the type spells the key by that same answer.
func eventPKValueTyped(q TimeTravelQuery, dt string, ok bool) string {
	if ok && metadata.MariaDBFixedWidth(dt) > 0 {
		if b, err := metadata.ParseMariaDBFixed(dt, q.PKValue); err == nil {
			col := metadata.ColumnMeta{Name: q.PKColumn, DataType: dt, IsPK: true}
			return event.BuildPKValues([]metadata.ColumnMeta{col}, map[string]any{q.PKColumn: b})
		}
	}
	return event.EscapePKValue(q.PKValue)
}
