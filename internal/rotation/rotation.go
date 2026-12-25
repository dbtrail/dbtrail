package rotation

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/storage"
)

// Result is one rotation cycle's outcome. Deferred counts partitions past
// retention that this cycle did NOT drop to avoid data loss: the
// ProtectUnarchived guard refusing an unarchived partition, an S3 upload that
// failed in this run, an upload still pending (in either branch, whichever
// source it belongs to), a partition that changed after it was archived, or
// one whose drop found binlog_events in use (#2280). An add of future
// partitions skipped for that reason counts as one more, so Deferred is the
// steps a cycle left undone, not strictly a number of partitions.
// The built-in loop sums it across targets to drive escalation. The explicit
// `rotate` command surfaces only Dropped/Added, but can still produce
// Deferred>0 for the last three. A named struct, not a positional tuple: three same-typed ints
// invite silent misordering at call sites.
type Result struct {
	Dropped, Added, Deferred int
	// AddSkipped is how many future partitions the cycle meant to add and
	// did not, because binlog_events was in use (#2280); AddFutureTarget is
	// the --add-future value that adds them in a later run. Both are zero
	// when nothing was skipped.
	AddSkipped, AddFutureTarget int
	// The early copies of this cycle (Options.EarlyArchive, #3748): copies
	// written, copies that failed and are tried again next cycle, and
	// partitions that need one and wait for a later cycle. All zero when
	// early copies are off. Not part of Deferred: that count says the index
	// is not shrinking, and a failed copy does not grow it.
	EarlyWritten, EarlyFailed, EarlyLeft int
}

// Options configures one rotation cycle. The fields replace the package-level
// rot* flag globals the engine used to read directly, so the explicit `rotate`
// command and `up`'s built-in rotation loop can both drive Perform with their
// own settings.
type Options struct {
	// RetainDur drops partitions older than this. Zero disables drops (the
	// cycle only tops up future partitions).
	RetainDur time.Duration
	// RetainRaw is the operator-facing retain string (e.g. "7d"), used only in
	// the "no partitions older than %s" message.
	RetainRaw string
	// AddFuture is the declarative future-headroom target.
	AddFuture int
	// NoReplace suppresses one-for-one replacement of dropped partitions.
	NoReplace bool
	// ArchiveDir, when set, archives each partition to Parquet before dropping.
	ArchiveDir         string
	ArchiveCompression string
	BintrailID         string
	// ArchiveS3, when set (requires ArchiveDir), uploads archives to S3.
	ArchiveS3       string
	ArchiveS3Region string
	// Retry skips partitions whose Parquet already exists and S3 uploads that
	// already succeeded.
	Retry bool
	// Format "json" suppresses the per-partition stdout chatter (callers that
	// emit their own JSON, or the built-in loop, pass "json").
	Format string
	// ProtectUnarchived: when the index has any archiving history, the
	// no-archive drop path only drops already-archived partitions — the
	// built-in rotation must not be the first to destroy data an archiving flow
	// would preserve. The explicit rotate command leaves this false.
	ProtectUnarchived bool
	// QuietEmpty marks a cycle over an index that holds no events and has no
	// writer (a source-less daemon's boot index, #1715): its drops and
	// top-ups are housekeeping over empty partitions, so the per-partition
	// lines go to Debug and the completion line says index_empty=true. The
	// work itself is unchanged: the layout must stay current for the day a
	// stream starts writing it, and it must not grow toward MySQL's
	// partition cap.
	QuietEmpty bool
	// PruneLocalAfterUpload removes the local staging Parquet once it has been
	// uploaded to S3 and the partition dropped. The unattended built-in loop
	// sets this so a container's staging dir doesn't grow without bound; the
	// read side falls back to S3 when the local copy is gone. Requires
	// ArchiveS3 (a local-only archive IS the durable copy — never pruned). The
	// explicit rotate command leaves this false (operator keeps both copies).
	PruneLocalAfterUpload bool
	// LockWait is how long the cycle waits for the index's rotation lock
	// (see lock.go) when another rotator holds it. Zero makes one attempt:
	// the built-in loop skips the cycle and tries on its next tick. A
	// one-shot command waits a bounded time. Either way a lock still held
	// is a *BusyError and the cycle changes nothing.
	LockWait time.Duration
	// SlowCountDeferrals is how many cycles in a row may defer an archived
	// partition whose count with the table locked passes its bound, before
	// the next one drops it the way it was dropped before that lock: the
	// last check and the DROP as two steps, with a warning. The count is kept
	// in this process (see slowCounts), so it means something only to a
	// caller that runs Perform again in the same process: the built-in loop
	// sets it; the explicit rotate command leaves it zero, which drops in two
	// steps at the first such count instead of deferring the partition
	// forever, one run after another.
	SlowCountDeferrals int
	// EarlyArchive copies each closed hour that is still inside the
	// retention to ArchiveS3 soon after capture has passed it, and keeps
	// those copies current (see early.go, #3748). The partitions stay in the
	// index and are archived at the retention as without it. Needs
	// ArchiveDir, ArchiveS3 and BintrailID; ignored without them. The
	// built-in loop sets it; the explicit rotate command does not.
	EarlyArchive bool
	// EarlyMargin is how far capture must be past the end of an hour before
	// the hour is copied. Zero means DefaultEarlyMargin.
	EarlyMargin time.Duration
}

// afterLock runs right after a cycle takes its lock: a seam for tests that
// hold a cycle there. Nil in production.
var afterLock func(context.Context, *Lock)

// beforeArchiveRecord runs right before a cycle confirms its lock for the
// archive_state write: a seam for tests. Nil in production.
var beforeArchiveRecord func()

// Perform executes one full rotation cycle against an open DB connection,
// reading every setting from opts so daemon and one-shot modes share identical
// rotation logic.
func Perform(ctx context.Context, db *sql.DB, dbName string, opts Options) (Result, error) {
	retainDur := opts.RetainDur
	start := time.Now()

	// An S3 target without a local staging dir is a misconfiguration: archiving
	// keys off ArchiveDir, so this would silently fall through to the no-archive
	// bulk-drop branch and drop partitions that were never uploaded. Fail loud
	// instead — the field invariant (ArchiveS3 requires ArchiveDir) is enforced
	// here, not just documented on Options.
	if opts.ArchiveS3 != "" && opts.ArchiveDir == "" {
		return Result{}, fmt.Errorf("ArchiveS3 set without ArchiveDir: cannot upload to S3 without a local staging path")
	}

	// Taken before anything is read: the partition list, the archive rows
	// and the staging files all describe what this cycle does next, and
	// another rotator's cycle changes each of them.
	lock, err := AcquireLock(ctx, db, dbName, opts.LockWait)
	if err != nil {
		return Result{}, err
	}
	defer lock.Release()
	if afterLock != nil {
		afterLock(ctx, lock)
	}

	// ── Load current partition list ─────────────────────────────────────────────
	partitions, err := listPartitions(ctx, db, dbName)
	if err != nil {
		return Result{}, fmt.Errorf("failed to list partitions: %w", err)
	}

	// ── Drop old partitions ───────────────────────────────────────────────────
	var droppedCount, deferredCount int
	// tableBusy: a drop of this cycle gave up because binlog_events was in
	// use. No later step of the cycle asks for the table again.
	var tableBusy bool
	if retainDur > 0 {
		cutoff := time.Now().UTC().Add(-retainDur)
		var toDrop []string
		for _, p := range partitions {
			d, ok := indexer.PartitionDate(p.Name)
			if !ok {
				continue // skip p_future and any unrecognised names
			}
			if d.Before(cutoff) {
				toDrop = append(toDrop, p.Name)
			}
		}

		if len(toDrop) == 0 {
			if opts.Format != "json" {
				fmt.Fprintf(os.Stdout, "no partitions older than %s to drop\n", opts.RetainRaw)
			}
		} else {
			// Archive partitions to Parquet before dropping, if requested.
			// Each partition is dropped immediately after archiving to free
			// disk space incrementally and reduce the crash window.
			if opts.ArchiveDir != "" {
				// The archive_state row written below names columns added
				// after the table was created (#2152's max_event_id and
				// friends). Every command that starts a capture migrates the
				// index, but the built-in rotation loop also rotates indexes
				// nothing else in this process migrated, and an INSERT that
				// fails here leaves every old partition in place until the
				// disk fills. The narrow migration: archive_state only.
				if err := indexer.EnsureArchiveStateSchema(db); err != nil {
					return Result{}, fmt.Errorf("migrate archive_state before archiving: %w", err)
				}
				// Set up S3 client once for all uploads (nil when --archive-s3 is not set).
				var s3Client *s3.Client
				var s3Bucket, s3Prefix string
				if opts.ArchiveS3 != "" {
					s3Bucket, s3Prefix, err = storage.ParseS3URL(opts.ArchiveS3)
					if err != nil {
						return Result{}, fmt.Errorf("invalid --archive-s3: %w", err)
					}
					s3Client, err = storage.NewS3ClientForBucket(ctx, s3Bucket, opts.ArchiveS3Region)
					if err != nil {
						return Result{}, fmt.Errorf("init S3 client: %w", err)
					}
				}

				// #1196: persist the durable-state sidecar (schema snapshots +
				// server identity) alongside this source's archives, so a
				// future restore-index can rebuild the state the event files
				// don't carry. Best-effort by contract: a sidecar failure must
				// never fail rotation — the events are the payload.
				sidecarDir := filepath.Join(opts.ArchiveDir, "bintrail_id="+opts.BintrailID)
				if err := archive.WriteMetaSidecar(ctx, db, sidecarDir); err != nil {
					slog.Warn("could not write index-meta sidecar; a future restore-index will be missing schema snapshots/identity", "error", err)
				} else if s3Client != nil {
					sidecarPath := filepath.Join(sidecarDir, archive.MetaSidecarName)
					if key, kerr := storage.BuildS3Key(opts.ArchiveDir, sidecarPath, s3Prefix); kerr != nil {
						slog.Warn("could not build sidecar S3 key", "error", kerr)
					} else if uerr := uploadFileFunc(ctx, s3Client, sidecarPath, s3Bucket, key); uerr != nil {
						slog.Warn("could not upload index-meta sidecar to S3", "error", uerr)
					}
				}

				for i, name := range toDrop {
					outPath, err := HiveArchivePath(opts.ArchiveDir, opts.BintrailID, name)
					if err != nil {
						return Result{}, fmt.Errorf("build archive path for %s: %w", name, err)
					}
					if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
						return Result{}, fmt.Errorf("create archive directory for %s: %w", name, err)
					}
					var n int64
					var minTS, maxTS time.Time
					var columnSet string
					var newest archive.Newest
					skipped := false
					if opts.Retry && fileExists(outPath) {
						// A file existing at outPath with size>0 is NOT sufficient
						// evidence it is a complete archive: a crash mid-write
						// (kill -9, OOM, reboot) can leave a truncated, no-footer
						// file here even though ArchivePartition now writes via a
						// temp file + atomic rename (issue #802) — this guards
						// leftovers from before that fix, or any other corruption.
						// Only trust the file when archive_state independently
						// recorded the same row count for this partition; a
						// missing/mismatched row (exactly what a mid-write crash
						// leaves, since that INSERT only happens after the write
						// completes) means re-archive rather than silently
						// skip-and-later-upload/drop a corrupt file.
						verified, err := verifiedExistingArchive(ctx, db, outPath, name, opts.BintrailID)
						if err != nil {
							return Result{}, fmt.Errorf("verify existing archive for %s: %w", name, err)
						}
						if verified {
							skipped = true
						} else {
							slog.Warn("existing archive file failed verification (truncated, unrecorded, or not the file archive_state records); re-archiving",
								"partition", name, "file", outPath)
						}
					}
					if skipped {
						slog.Info("skipping existing archive (--retry)", "partition", name, "file", outPath)
						if opts.Format != "json" {
							fmt.Fprintf(os.Stdout, "skipped partition %s (already archived) → %s\n", name, outPath)
						}
					} else {
						// The rename replaces whatever archive is at outPath,
						// which after a lost lock may be another rotator's.
						st, aerr := archive.ArchivePartitionChecked(ctx, db, dbName, name, outPath, opts.ArchiveCompression, lock.Check)
						if aerr != nil {
							return Result{}, fmt.Errorf("archive partition %s: %w", name, aerr)
						}
						n, minTS, maxTS, columnSet, newest = st.Rows, st.MinEventTS, st.MaxEventTS, st.Columns, st.Newest
						// A partition whose CONTENT escapes its hour label holds
						// backfilled events (#1037): old rows replayed after a
						// capture stall land in the oldest live RANGE partition.
						// The true range is recorded in archive_state below so
						// time-scoped reads still find these rows; the warning
						// gives the operator the same fact for pre-existing
						// misfiled archives and monitoring.
						if escapesLabelHour(name, minTS, maxTS) {
							slog.Warn("archived partition contains events outside its hour label (backfilled rows); recording true content time range so time-scoped archive reads still find them",
								"partition", name,
								"min_event_ts", minTS.UTC().Format(time.RFC3339),
								"max_event_ts", maxTS.UTC().Format(time.RFC3339))
						}
						if opts.Format != "json" {
							fmt.Fprintf(os.Stdout, "archived partition %s (%d rows) → %s\n", name, n, outPath)
						}
					}

					// Compute S3 key early so we can record the upload intent
					// in archive_state before the actual upload.
					var s3Key string
					if s3Client != nil {
						s3Key, err = storage.BuildS3Key(opts.ArchiveDir, outPath, s3Prefix)
						if err != nil {
							return Result{}, fmt.Errorf("build S3 key for %s: %w", name, err)
						}
					}

					// Record archive in archive_state (skip when retrying —
					// the row already exists with the correct row_count).
					// When S3 is configured, s3_bucket and s3_key are recorded
					// immediately so that future runs (even without --archive-s3)
					// know that an S3 upload is expected before the partition can
					// be dropped.
					if !skipped {
						var fileSize int64
						if fi, statErr := os.Stat(outPath); statErr == nil {
							fileSize = fi.Size()
						}
						var insertBucket, insertKey any
						if s3Client != nil {
							insertBucket = s3Bucket
							insertKey = s3Key
						}
						// min/max_event_ts: the content-derived range of the
						// archived rows (#1037). NULL for an empty partition —
						// the planner then falls back to the hour label.
						var insertMin, insertMax any
						if !minTS.IsZero() {
							insertMin = minTS.UTC()
						}
						if !maxTS.IsZero() {
							insertMax = maxTS.UTC()
						}
						// column_set: the file's own column set, straight from
						// the writer that just produced it (#1535). Recorded
						// here so the views generator can group the layout by
						// schema instead of making DuckDB open every footer at
						// bind time.
						// The newest change the file holds (#2152): what a snapshot
						// update reads once this partition is dropped, to know
						// whether the archive holds a change after its position.
						// Overwritten on a re-archive like the time range: the
						// record describes the file just written. archived_at
						// too: a cycle whose upload failed archives the
						// partition again next time, with what was indexed
						// into it since, and an update with no cut reads an
						// unrecorded or late archive only when it was written
						// after its snapshot. Keeping the first attempt's time
						// would skip it. A newer archived_at only makes
						// `archive reconcile --prune-min-age` wait longer.
						//
						//
						// s3_uploaded_at: a stamp left by an earlier upload
						// describes the earlier file. When the new file holds
						// other rows or has another size, the stamp is cleared:
						// kept, it let a --retry run skip the upload, drop the
						// partition against the older, smaller object in S3 and
						// prune the only full copy. Cleared, the row reads as a
						// pending upload until this file is uploaded, which
						// keeps the drop waiting. A file with the same rows and
						// size keeps it, so a rotate without --retry followed by
						// a separate `bintrail upload` still drops on the next
						// run instead of clearing the stamp every time.
						//
						// The assignment must stay FIRST: MySQL applies the
						// assignments of ON DUPLICATE KEY UPDATE left to right,
						// and a column named after its own assignment reads the
						// new value. After row_count and file_size_bytes it
						// would compare the new values with themselves and
						// never clear.
						newestFile, newestPos := archive.NewestColumns(newest)
						if beforeArchiveRecord != nil {
							beforeArchiveRecord()
						}
						// The row decides what this and every other rotator
						// trusts and drops: written only under the lock.
						if err := lock.Check(ctx); err != nil {
							return Result{}, err
						}
						if _, err := db.ExecContext(ctx,
							`INSERT INTO archive_state
								(partition_name, bintrail_id, local_path, file_size_bytes, row_count, s3_bucket, s3_key, min_event_ts, max_event_ts, column_set,
								 max_event_id, max_binlog_file, max_start_pos)
							VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
							ON DUPLICATE KEY UPDATE
								s3_uploaded_at = IF(row_count <=> VALUES(row_count) AND file_size_bytes <=> VALUES(file_size_bytes), s3_uploaded_at, NULL),
								local_path = VALUES(local_path),
								file_size_bytes = VALUES(file_size_bytes),
								row_count = VALUES(row_count),
								s3_bucket = COALESCE(VALUES(s3_bucket), s3_bucket),
								s3_key = COALESCE(VALUES(s3_key), s3_key),
								min_event_ts = VALUES(min_event_ts),
								max_event_ts = VALUES(max_event_ts),
								column_set = VALUES(column_set),
								max_event_id = VALUES(max_event_id),
								max_binlog_file = VALUES(max_binlog_file),
								max_start_pos = VALUES(max_start_pos),
								archived_at = CURRENT_TIMESTAMP`,
							name, opts.BintrailID, outPath, fileSize, n, insertBucket, insertKey, insertMin, insertMax, columnSet,
							newest.EventID, newestFile, newestPos,
						); err != nil {
							return Result{}, fmt.Errorf("record archive state for %s: %w", name, err)
						}
					}

					if s3Client != nil {
						skipUpload := false
						if opts.Retry {
							var uploadedAt sql.NullTime
							err := db.QueryRowContext(ctx,
								`SELECT s3_uploaded_at FROM archive_state
								WHERE partition_name = ? AND bintrail_id = ?`,
								name, opts.BintrailID,
							).Scan(&uploadedAt)
							switch {
							case err == nil && uploadedAt.Valid:
								// The stamp says an upload happened, not that
								// it was of this file: a row stamped before the
								// file was written again, or by a run that
								// raced one, names an older object. Only an
								// object of the local file's size is trusted.
								same, why, herr := s3ObjectIsLocalFile(ctx, s3Client, s3Bucket, s3Key, outPath)
								if herr != nil && ctx.Err() != nil {
									return Result{}, fmt.Errorf("check S3 object for %s: %w", name, herr)
								}
								if same {
									slog.Info("skipping existing S3 upload (--retry)", "partition", name)
									if opts.Format != "json" {
										fmt.Fprintf(os.Stdout, "skipped S3 upload for %s (already uploaded)\n", name)
									}
									skipUpload = true
								} else {
									slog.Warn("archive_state says this partition was uploaded, but the S3 object is not this archive file; uploading it again",
										"partition", name, "bucket", s3Bucket, "key", s3Key, "reason", why)
								}
							case err != nil && !errors.Is(err, sql.ErrNoRows):
								return Result{}, fmt.Errorf("check S3 upload state for %s: %w", name, err)
							}
						}

						if !skipUpload {
							// An object this upload replaces may be the one
							// another rotator's drop relied on.
							if err := lock.Check(ctx); err != nil {
								return Result{}, err
							}
							// The size of what is about to be sent: the stamp
							// below holds only while the row still records it.
							var sentSize int64
							if fi, err := os.Stat(outPath); err == nil {
								sentSize = fi.Size()
							}
							if err := uploadFileFunc(ctx, s3Client, outPath, s3Bucket, s3Key); err != nil {
								// Propagate context cancellation (e.g. SIGINT in daemon mode)
								// instead of logging a misleading S3 warning for every remaining partition.
								if ctx.Err() != nil {
									return Result{}, fmt.Errorf("upload %s to S3: %w", name, err)
								}
								slog.Warn("S3 upload failed; partition will not be dropped",
									"partition", name, "error", err)
								if opts.Format != "json" {
									fmt.Fprintf(os.Stdout, "warning: S3 upload failed for %s: %v\n", name, err)
									fmt.Fprintf(os.Stdout, "  run 'bintrail rotate --retry --archive-s3 ...' to retry\n")
								}
								// Count it deferred so the built-in loop's unhealthy-streak
								// escalation fires: a persistently failing upload keeps the
								// index (and staging dir) growing, the exact condition the
								// streak detector exists to surface above per-cycle warnings.
								deferredCount++
								continue
							}
							stamped, recorded, err := stampRotationUpload(ctx, db, name, opts.BintrailID, s3Bucket, s3Key, sentSize)
							if err != nil {
								return Result{}, fmt.Errorf("update archive state S3 info for %s: %w", name, err)
							}
							if !stamped {
								// Another rotation archived the partition again
								// while this one uploaded: the row describes its
								// file, and the count check below would read its
								// row_count and drop against the object just sent.
								slog.Warn("archive_state records a different file for this partition than the one just uploaded (another rotation archived it again meanwhile); not marking it uploaded and not dropping it",
									"partition", name, "uploaded_bytes", sentSize, "recorded_bytes", recorded)
								if opts.Format != "json" {
									fmt.Fprintf(os.Stdout, "skipped drop for %s (archived again while it was uploaded; the next run archives and uploads it again)\n", name)
								}
								deferredCount++
								continue
							}
							slog.Info("uploaded archive to S3", "partition", name, "bucket", s3Bucket, "key", s3Key)
							if opts.Format != "json" {
								fmt.Fprintf(os.Stdout, "uploaded %s → s3://%s/%s\n", name, s3Bucket, s3Key)
							}
						}
					}

					// Safety check: never drop a partition that has a pending S3 upload,
					// even if the current run does not have --archive-s3 configured,
					// and whichever source the upload belongs to (#2088).
					pendingBy, err := pendingS3Uploads(ctx, db, name)
					if err != nil {
						return Result{}, fmt.Errorf("check pending S3 upload for %s: %w", name, err)
					}
					if len(pendingBy) > 0 {
						slog.Warn("partition archived locally but not yet uploaded to S3; skipping drop",
							"partition", name, "pending_sources", strings.Join(pendingBy, ","))
						if opts.Format != "json" {
							fmt.Fprintf(os.Stdout, "skipped drop for %s (pending S3 upload for %s)\n", name, strings.Join(pendingBy, ", "))
							fmt.Fprint(os.Stdout, pendingUploadAdvice)
						}
						// A still-pending upload is an undropped partition too — count it
						// so the loop escalates rather than reporting a healthy cycle.
						deferredCount++
						continue
					}

					// ── TOCTOU guard: the partition must be unchanged since it ──
					// was archived. Rows reach an archived partition after its
					// archive SELECT in two ways. Capture INSERTs them: a
					// backfilled gap replayed with its original binlog
					// timestamps lands in this old RANGE partition, and a
					// transaction left open since before the SELECT commits.
					// And capture DELETEs them: a capture that restarts removes
					// what it indexed past its saved position and indexes it
					// again, with new event_ids, and a re-read row can land in
					// another partition than the first time (RANGE puts an old
					// hour whose own partition is gone into the oldest one
					// left). So the table is not append-only, and an equal row
					// count alone does not mean the same rows.
					//
					// What the archive records is compared with the partition:
					// its row count AND its highest event_id. event_id is
					// AUTO_INCREMENT and never reused, so a row indexed after the
					// archive SELECT has a higher one, and the highest differs
					// unless that row was deleted again; a deleted row changes
					// the count unless another row replaced it. What the two
					// cannot see: rows deleted, and as many rows committed late
					// whose event_ids were handed out before the SELECT, none
					// of them the highest.
					//
					// Dropping a partition that changed would erase the rows
					// that are in no archive. Instead defer the drop and
					// discard the now-stale archive so the next cycle
					// re-archives the full partition; the built-in loop's
					// deferred-streak escalation surfaces a partition that
					// keeps changing.
					archived, err := archivedShapeOf(ctx, db, name, opts.BintrailID)
					if err != nil {
						return Result{}, fmt.Errorf("read archived row count for %s: %w", name, err)
					}
					if skipped && archived.Rows.Valid && !archived.MaxEventID.Valid {
						// A row that records no newest event (written by
						// restore-index or reconcile --repair, which leave it
						// unrecorded on purpose, #2152, or before the column)
						// describes the file verified above, so the file says
						// what its newest event is. Read for this comparison
						// only: recording it would hide the file from
						// snapshot updates.
						if c, rerr := archive.ReadContent(ctx, outPath); rerr == nil {
							archived.MaxEventID = sql.NullInt64{Int64: int64(c.EventID), Valid: true}
						} else {
							slog.Warn("could not read the newest event of an archive whose record lacks it; the partition is archived again",
								"partition", name, "file", outPath, "error", rerr)
						}
					}
					countStart := time.Now()
					live, err := partitionShapeOf(ctx, db, dbName, name, 0)
					countTook := time.Since(countStart)
					if err != nil {
						return Result{}, fmt.Errorf("recount partition %s before drop: %w", name, err)
					}
					if !archivedPartitionUnchanged(archived, live) {
						slog.Warn("partition changed since it was archived; deferring drop and discarding the stale archive for re-archive next cycle",
							"partition", name, "archived_rows", archived.Rows.Int64, "live_rows", live.Rows,
							"archived_max_event_id", archived.MaxEventID.Int64, "live_max_event_id", live.MaxEventID)
						if opts.Format != "json" {
							fmt.Fprintf(os.Stdout, "skipped drop for %s (%s; will re-archive next cycle)\n",
								name, describeChange(archived, live))
						}
						if err := discardStaleArchive(ctx, db, lock, name, opts.BintrailID, outPath); err != nil {
							return Result{}, err
						}
						deferredCount++
						continue
					}

					// The check above ran on its own and the table can change
					// right after it, so the drop checks again with the table
					// locked and drops in the same breath (dropUnderTableLock).
					// unchanged is that check; stillSafe repeats it without the
					// lock before each retry, so a partition that changes while
					// the table stays in use stops the retries (#2280). With the
					// lock, it is bounded by what the count above took.
					unchanged := func(ctx context.Context, q rowQuerier, limit time.Duration) error {
						live, err := partitionShapeOf(ctx, q, dbName, name, limit)
						if err != nil {
							return fmt.Errorf("recount partition %s before drop: %w", name, err)
						}
						if !archivedPartitionUnchanged(archived, live) {
							return fmt.Errorf("%w (%s)", errChangedWhileWaiting, describeChange(archived, live))
						}
						return nil
					}
					slowKey := dbName + "\x00" + name
					limit := lockedCheckLimit(countTook)
					err = dropArchivedPartition(ctx, db, dbName, name, lock.Check, unchanged, limit, false)
					if errors.Is(err, errLockedCheckTooSlow) {
						if n := slowCounts.note(slowKey); n > opts.SlowCountDeferrals {
							// Deferred for as long as allowed: dropping it in
							// two steps is a small risk to one partition,
							// keeping it forever fills the disk.
							slog.Warn("rotation: counting this partition with the index table locked takes too long, so it is dropped with its last check and the drop as two steps; a row written into the partition between them is dropped without being in the archive",
								"partition", name, "limit", limit, "slow_counts_in_a_row", n, "error", err)
							if opts.Format != "json" {
								fmt.Fprintf(os.Stdout, "dropping %s without the table lock (counting it with the table locked took over %s, %d time(s) in a row)\n", name, limit, n)
							}
							err = dropArchivedPartition(ctx, db, dbName, name, lock.Check, unchanged, 0, true)
						} else {
							// Only this partition: its archive stays, and the
							// partitions after it and the add go on.
							slog.Warn("rotation: counting this partition with the index table locked took too long, so it was not dropped; its archive is kept and the next cycle tries again",
								"partition", name, "limit", limit, "slow_counts_in_a_row", n, "drops_without_the_lock_after", opts.SlowCountDeferrals, "error", err)
							if opts.Format != "json" {
								fmt.Fprintf(os.Stdout, "skipped drop for %s (counting it with the table locked took over %s; the next run tries again)\n", name, limit)
							}
							deferredCount++
							continue
						}
					}
					if errors.Is(err, errLockedCheckStopped) {
						slog.Warn("rotation: the count of this partition with the index table locked was stopped before its time limit (a KILL QUERY, or the server shutting down), so it was not dropped; its archive is kept and the next cycle tries again",
							"partition", name, "error", err)
						if opts.Format != "json" {
							fmt.Fprintf(os.Stdout, "skipped drop for %s (its count with the table locked was stopped; the next run tries again)\n", name)
						}
						deferredCount++
						continue
					}
					if err != nil {
						if errors.Is(err, errChangedWhileWaiting) {
							slowCounts.forget(slowKey)
							// The archive is as stale as one the count above
							// refuses, and is discarded the same way.
							slog.Warn("partition changed right before its drop; deferring drop and discarding the stale archive for re-archive next cycle",
								"partition", name, "error", err)
							if opts.Format != "json" {
								fmt.Fprintf(os.Stdout, "skipped drop for %s (it changed right before the drop; will re-archive next cycle)\n", name)
							}
							if err := discardStaleArchive(ctx, db, lock, name, opts.BintrailID, outPath); err != nil {
								return Result{}, err
							}
							deferredCount++
							continue
						}
						if errors.Is(err, errTableBusy) {
							// Archived and still in the index: the next cycle
							// drops it. The partitions after it are left too,
							// so one cycle asks for the table once and not
							// once for each of them (#2280).
							left := toDrop[i:]
							warnTableBusy(dbName, "drop "+strings.Join(left, ", "), err)
							if opts.Format != "json" {
								fmt.Fprintf(os.Stdout, "skipped drop for %s (the index table was in use; the next run drops them)\n", strings.Join(left, ", "))
							}
							deferredCount += len(left)
							tableBusy = true
							break
						}
						return Result{}, fmt.Errorf("failed to drop partition %s: %w", name, err)
					}
					slowCounts.forget(slowKey)
					droppedCount++
					slog.Log(ctx, dropLevel(opts), "dropped partition", "db", dbName, "partition", name)
					if opts.Format != "json" {
						fmt.Fprintf(os.Stdout, "dropped partition %s\n", name)
					}
					// The hour's archive is in S3 now, so its early copy
					// (#3748) protects nothing.
					if s3Client != nil {
						removeEarlyCopyOfDropped(ctx, db, s3Client, name, opts.BintrailID)
					}

					// We only reach the drop once the S3 copy is confirmed (the
					// pending-upload guard above), so removing the local staging
					// Parquet is safe — reads fall back to S3. Best-effort.
					if opts.PruneLocalAfterUpload && opts.ArchiveS3 != "" {
						if err := os.Remove(outPath); err != nil && !os.IsNotExist(err) {
							slog.Warn("could not prune local archive after S3 upload", "partition", name, "error", err)
						}
					}
				}
			} else {
				// No archiving — drop all expired partitions at once.
				// Filter out any partition that has a pending S3 upload from
				// a previous archived rotation run.
				//
				// Under opts.ProtectUnarchived, one more filter applies when the
				// index has archiving history: only already-archived partitions
				// may be dropped; the rest are deferred to the archiving flow.
				// An index with no archive_state rows at all rotates freely —
				// that is the bounded-volume quickstart behavior.
				var protectActive bool
				if opts.ProtectUnarchived {
					anyArchives, err := indexHasArchives(ctx, db)
					if err != nil {
						return Result{}, fmt.Errorf("check archive history: %w", err)
					}
					protectActive = anyArchives
				}
				var safeToDrop []string
				for _, name := range toDrop {
					if protectActive {
						archived, err := partitionArchived(ctx, db, name)
						if err != nil {
							return Result{}, fmt.Errorf("check archive state for %s: %w", name, err)
						}
						if !archived {
							deferredCount++
							slog.Warn("partition past retention but not yet archived; deferring drop to the archiving flow",
								"partition", name)
							if opts.Format != "json" {
								fmt.Fprintf(os.Stdout, "skipped drop for %s (not yet archived)\n", name)
							}
							continue
						}
					}
					pendingBy, err := pendingS3Uploads(ctx, db, name)
					if err != nil {
						return Result{}, fmt.Errorf("check pending S3 upload for %s: %w", name, err)
					}
					if len(pendingBy) > 0 {
						slog.Warn("partition has pending S3 upload from a previous run; skipping drop",
							"partition", name, "pending_sources", strings.Join(pendingBy, ","))
						if opts.Format != "json" {
							fmt.Fprintf(os.Stdout, "skipped drop for %s (pending S3 upload for %s)\n", name, strings.Join(pendingBy, ", "))
							fmt.Fprint(os.Stdout, pendingUploadAdvice)
						}
						// Counted like the archive branch's skip (#2094): an
						// hour held by an upload that never completes must
						// reach the loop's escalation, not read as a healthy
						// cycle.
						deferredCount++
						continue
					}
					safeToDrop = append(safeToDrop, name)
				}
				if len(safeToDrop) > 0 {
					if err := dropPartitions(ctx, db, dbName, safeToDrop, lock.Check, nil); err != nil {
						if !errors.Is(err, errTableBusy) {
							return Result{}, fmt.Errorf("failed to drop partitions: %w", err)
						}
						// Nothing was dropped; the next cycle tries again (#2280).
						warnTableBusy(dbName, "drop "+strings.Join(safeToDrop, ", "), err)
						if opts.Format != "json" {
							fmt.Fprintf(os.Stdout, "skipped drop for %s (the index table was in use; the next run drops them)\n", strings.Join(safeToDrop, ", "))
						}
						deferredCount += len(safeToDrop)
						safeToDrop = nil
						tableBusy = true
					}
				}
				for _, name := range safeToDrop {
					// slog (not just stdout): rotation destroys data by design,
					// so the durable log must answer "what did rotation drop" —
					// mirrors the archive path's per-partition Info.
					slog.Log(ctx, dropLevel(opts), "dropped partition", "db", dbName, "partition", name)
					if opts.Format != "json" {
						fmt.Fprintf(os.Stdout, "dropped partition %s\n", name)
					}
				}
				droppedCount = len(safeToDrop)
			}
			// Refresh list so nextPartitionStart sees current state.
			partitions, err = listPartitions(ctx, db, dbName)
			if err != nil {
				return Result{}, fmt.Errorf("failed to refresh partition list: %w", err)
			}
		}
	}

	// ── Warn if p_future already holds data ───────────────────────────────────
	hasFutureData, err := partitionHasData(ctx, db, dbName)
	if err != nil {
		slog.Warn("could not check p_future data", "db", dbName, "error", err)
	} else if hasFutureData {
		slog.Warn("p_future partition contains data — events are arriving outside all named partition ranges; consider adding more future partitions with --add-future", "db", dbName)
	}

	// ── Add new future partitions ─────────────────────────────────────────────
	// --add-future N is declarative: maintain at least N future hourly
	// partitions beyond the current hour. Top up only if headroom is below
	// target, first filling any hours the latest partition is behind; never
	// shrink. Unless --no-replace, also add one replacement
	// for each partition dropped this cycle.
	nowHour := time.Now().UTC().Truncate(time.Hour)
	futureCount := countFuturePartitions(partitions, nowHour)
	toAdd, behind := partitionsToAdd(opts.AddFuture, partitions, nowHour, droppedCount, opts.NoReplace)
	addSkipped, addFutureTarget := 0, 0
	if toAdd > 0 {
		startDate := nextPartitionStart(partitions)
		// A drop that found the table in use this cycle already asked for
		// it five times: the add does not ask again.
		err := error(errTableBusy)
		if !tableBusy {
			err = addFuturePartitions(ctx, db, dbName, startDate, toAdd)
		}
		if err != nil {
			if !errors.Is(err, errTableBusy) {
				return Result{}, fmt.Errorf("failed to add future partitions: %w", err)
			}
			// Counted as deferred so a table in use cycle after cycle
			// reaches the loop's escalation before the partitions ahead
			// run out and rows land in p_future. A later run with
			// --add-future at addFutureTarget adds what this one could
			// not; a run without it does not, because replacements are
			// owed only by the run that dropped (#2280).
			warnTableBusy(dbName, fmt.Sprintf("add %d future partition(s)", toAdd), err)
			if opts.Format != "json" {
				fmt.Fprintf(os.Stdout, "skipped adding %d future partition(s) (the index table was in use)\n", toAdd)
			}
			addSkipped, addFutureTarget = toAdd, futureCount+toAdd-behind
			deferredCount++
			toAdd = 0
		}
		for i := range toAdd {
			if opts.Format != "json" {
				fmt.Fprintf(os.Stdout, "added partition %s\n", indexer.PartitionName(startDate.Add(time.Duration(i)*time.Hour)))
			}
		}
	}

	// ── Early copies (#3748) ──────────────────────────────────────────────────
	// Last, after the drops and the add: the copies protect against a loss
	// that has not happened, and neither their time nor their failure may
	// keep the index from shrinking or from having partitions ahead.
	var early earlyResult
	if opts.EarlyArchive && opts.ArchiveDir != "" && opts.ArchiveS3 != "" && opts.BintrailID != "" {
		var cutoff time.Time
		if retainDur > 0 {
			cutoff = time.Now().UTC().Add(-retainDur)
		}
		early, err = copyPartitionsEarly(ctx, db, dbName, lock, opts, partitions, cutoff)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, ErrLockLost) {
				return Result{}, err
			}
			slog.Warn("rotation: the early copies of this cycle were not all written; until they are, losing the index loses the hours without one. The next cycle tries again",
				"db", dbName, "error", err)
			early.Failed++
		}
	}

	// index_empty appears only when it was measured (Options.QuietEmpty): a
	// "false" on every other line would claim a state nobody checked.
	completeAttrs := []any{"db", dbName}
	if opts.QuietEmpty {
		completeAttrs = append(completeAttrs, "index_empty", true)
	}
	completeAttrs = append(completeAttrs,
		"partitions_dropped", droppedCount,
		"partitions_added", toAdd,
		"partitions_deferred", deferredCount)
	if opts.EarlyArchive {
		completeAttrs = append(completeAttrs,
			"early_copies_written", early.Written,
			"early_copies_failed", early.Failed,
			"early_copies_waiting", early.Left)
	}
	completeAttrs = append(completeAttrs,
		"duration_ms", time.Since(start).Milliseconds())
	slog.Info("rotation complete", completeAttrs...)

	return Result{Dropped: droppedCount, Added: toAdd, Deferred: deferredCount,
		AddSkipped: addSkipped, AddFutureTarget: addFutureTarget,
		EarlyWritten: early.Written, EarlyFailed: early.Failed, EarlyLeft: early.Left}, nil
}

// dropLevel is the level of a "dropped partition" line: Info, the durable
// record of destroyed data, unless the cycle is housekeeping over an index
// that holds nothing (Options.QuietEmpty).
func dropLevel(opts Options) slog.Level {
	if opts.QuietEmpty {
		return slog.LevelDebug
	}
	return slog.LevelInfo
}

// stampRotationUpload records the upload of a file of sentSize bytes. It
// stamps only while the row still records that size (or none): two rotations
// of one index can run at once (the daemon and a manual run), and a stamp
// written after the other one archived the partition again would name this
// upload as the upload of its file. It returns whether the row was stamped
// and, when it was not, the size the row records (-1: no row).
func stampRotationUpload(ctx context.Context, db *sql.DB, partition, bintrailID, bucket, key string, sentSize int64) (bool, int64, error) {
	res, err := db.ExecContext(ctx,
		`UPDATE archive_state
			SET s3_bucket = ?, s3_key = ?, s3_uploaded_at = UTC_TIMESTAMP()
		WHERE partition_name = ? AND bintrail_id = ?
		  AND (file_size_bytes = ? OR file_size_bytes IS NULL OR file_size_bytes = 0)`,
		bucket, key, partition, bintrailID, sentSize)
	if err != nil {
		return false, 0, err
	}
	if n, _ := res.RowsAffected(); n > 0 {
		return true, 0, nil
	}
	// No change: a row of another file, no row, or a row that already held
	// these values (a second stamp within the same second).
	var recorded sql.NullInt64
	err = db.QueryRowContext(ctx,
		`SELECT file_size_bytes FROM archive_state WHERE partition_name = ? AND bintrail_id = ?`,
		partition, bintrailID).Scan(&recorded)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, -1, nil
	case err != nil:
		return false, 0, err
	case !recorded.Valid || recorded.Int64 == 0 || recorded.Int64 == sentSize:
		return true, 0, nil
	}
	return false, recorded.Int64, nil
}

// pendingUploadAdvice is what a run that leaves a partition for a pending
// upload tells the operator: either way of uploading clears it, the one
// rotate does itself and the separate `bintrail upload` of a run that
// archives without S3.
const pendingUploadAdvice = "  upload it with that source's values, either 'bintrail rotate --retry --archive-dir ... --archive-s3 ... --bintrail-id <id>'\n" +
	"  or 'bintrail upload --source <archive dir> --destination s3://... --index-dsn ...'; the next rotate then drops it\n"

// headObjectSizeFunc reads an S3 object's size. A variable so tests answer
// for the fake bucket.
var headObjectSizeFunc = func(ctx context.Context, client *s3.Client, bucket, key string) (int64, bool, bool, error) {
	return storage.S3ObjectSize(ctx, client, bucket, key)
}

// s3ObjectIsLocalFile reports whether the object at bucket/key has the size
// of the local file at path: uploads send the file's bytes unchanged, so an
// upload of this file has exactly its size. Anything that cannot be compared
// (no object, no length, a failed HEAD, an unreadable local file) is false
// with the reason; the caller uploads again, which costs one upload and
// never a row. The HEAD error is returned too, so a cancelled run stops.
func s3ObjectIsLocalFile(ctx context.Context, client *s3.Client, bucket, key, path string) (bool, string, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return false, "local archive file unreadable: " + err.Error(), nil
	}
	size, known, exists, err := headObjectSizeFunc(ctx, client, bucket, key)
	switch {
	case err != nil:
		return false, "could not read the S3 object: " + err.Error(), err
	case !exists:
		return false, "no S3 object at the key", nil
	case !known:
		return false, "the S3 object's size is not known", nil
	case size != fi.Size():
		return false, fmt.Sprintf("S3 object is %d bytes, the archive file %d", size, fi.Size()), nil
	}
	return true, "", nil
}

// uploadFileFunc is the function used to upload a file to S3. It defaults to
// uploadFile and can be overridden in tests to simulate S3 failures.
var uploadFileFunc = storage.UploadFile

// ─── Helpers ─────────────────────────────────────────────────────────────────

// pendingS3Uploads returns the bintrail_id of every source whose archive_state
// row for this partition records an S3 destination (a non-empty s3_bucket)
// that has not been uploaded yet (s3_uploaded_at IS NULL), sorted. Empty when
// there is none: no row, a row with no bucket (a local-only archive), or an
// uploaded one.
//
// Deliberately NOT scoped to the source that is rotating (#2088). The
// partitions of an index belong to every source that writes to it, so a drop
// run by one source removes the hour for all of them, and a pending row is
// read elsewhere as "this hour is still in the live index" (the archive
// resolver in internal/query counts it as covered by S3 on that basis). A row
// with a NULL or empty bintrail_id is reported as "(no id)".
func pendingS3Uploads(ctx context.Context, db *sql.DB, partition string) ([]string, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT DISTINCT COALESCE(NULLIF(bintrail_id, ''), '(no id)') AS source FROM archive_state
		WHERE partition_name = ?
		  AND s3_bucket IS NOT NULL AND s3_bucket != ''
		  AND s3_uploaded_at IS NULL
		ORDER BY source`,
		partition)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var sources []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		sources = append(sources, id)
	}
	return sources, rows.Err()
}

// indexHasArchives reports whether archive_state contains any rows at all —
// i.e. whether anything has ever archived partitions of this index.
func indexHasArchives(ctx context.Context, db *sql.DB) (bool, error) {
	var has bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM archive_state)`).Scan(&has)
	return has, err
}

// partitionArchived reports whether archive_state records a local archive for
// the partition under any bintrail_id. Completed-S3 status is checked
// separately by pendingS3Uploads.
func partitionArchived(ctx context.Context, db *sql.DB, partition string) (bool, error) {
	var has bool
	err := db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM archive_state WHERE partition_name = ?)`,
		partition).Scan(&has)
	return has, err
}

// archivedShape is what archive_state recorded about the rows of a
// partition's archive when it was taken: how many, and the highest event_id
// (0 for none). Either is invalid when not recorded: a missing row, or one
// written before max_event_id existed (#2152) or registered without reading
// the file.
type archivedShape struct {
	Rows       sql.NullInt64
	MaxEventID sql.NullInt64
}

// partitionShape is the same about the rows a partition holds now.
type partitionShape struct {
	Rows       int64
	MaxEventID int64
}

// archivedShapeOf reads the archivedShape archive_state recorded for a
// partition. A missing row yields an invalid shape, which
// archivedPartitionUnchanged treats as "cannot verify" (never safe to drop).
func archivedShapeOf(ctx context.Context, db *sql.DB, partition, bintrailID string) (archivedShape, error) {
	var a archivedShape
	err := db.QueryRowContext(ctx,
		`SELECT row_count, max_event_id FROM archive_state WHERE partition_name = ? AND bintrail_id = ?`,
		partition, bintrailID).Scan(&a.Rows, &a.MaxEventID)
	if errors.Is(err, sql.ErrNoRows) {
		return archivedShape{}, nil
	}
	return a, err
}

// rowQuerier is *sql.DB or *sql.Conn: partitionShapeOf runs on the pool, or
// on the connection that holds the table locked.
type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// partitionShapeOf returns the live row count and highest event_id of a
// single binlog_events partition. Used by the archive-then-drop path to
// re-check, right before DROP PARTITION, that the partition still holds what
// was archived (the archive→drop TOCTOU, issue #779). A limit above zero
// adds the hint that makes the server stop the statement after it, for the
// check that runs with the table locked.
func partitionShapeOf(ctx context.Context, q rowQuerier, dbName, partition string, limit time.Duration) (partitionShape, error) {
	hint := ""
	if limit > 0 {
		hint = limitedSelectHint(limit) + " "
	}
	stmt := fmt.Sprintf("SELECT %sCOUNT(*), COALESCE(MAX(event_id), 0) FROM `%s`.`binlog_events` PARTITION (`%s`)", hint, dbName, partition)
	var p partitionShape
	err := q.QueryRowContext(ctx, stmt).Scan(&p.Rows, &p.MaxEventID)
	return p, err
}

// archivedPartitionUnchanged reports whether a partition is safe to drop after
// archiving: only when both its archived row count and its archived highest
// event_id are known AND equal the partition's current ones. Rows are added
// to and deleted from binlog_events after an archive (see the guard in
// Perform), so a difference in either means rows the archive does not hold
// would be lost by the drop. An unknown archived value is never safe.
func archivedPartitionUnchanged(archived archivedShape, live partitionShape) bool {
	return archived.Rows.Valid && archived.MaxEventID.Valid &&
		archived.Rows.Int64 == live.Rows && archived.MaxEventID.Int64 == live.MaxEventID
}

// describeChange says, for the rotate command's output, how a partition
// differs from its archive.
func describeChange(archived archivedShape, live partitionShape) string {
	switch {
	case !archived.Rows.Valid:
		return "its archive's row count is not recorded"
	case !archived.MaxEventID.Valid:
		return "its archive's newest event is not recorded"
	case archived.Rows.Int64 != live.Rows:
		return fmt.Sprintf("partition changed since archive: %d → %d rows", archived.Rows.Int64, live.Rows)
	case archived.MaxEventID.Int64 != live.MaxEventID:
		return fmt.Sprintf("partition changed since archive: same %d rows, newest event %d → %d", live.Rows, archived.MaxEventID.Int64, live.MaxEventID)
	}
	return "partition unchanged"
}

// escapesLabelHour reports whether an archived partition's content-derived
// event_timestamp range [minTS, maxTS] extends outside the hour its name
// labels (#1037). False when the range is unknown (zero — empty partition) or
// the name is not an hourly partition.
func escapesLabelHour(partitionName string, minTS, maxTS time.Time) bool {
	label, ok := indexer.PartitionDate(partitionName)
	if !ok || minTS.IsZero() || maxTS.IsZero() {
		return false
	}
	labelStart := label.UTC()
	labelEnd := labelStart.Add(time.Hour)
	return minTS.UTC().Before(labelStart) || !maxTS.UTC().Before(labelEnd)
}

// fileExists reports whether a file exists and has a size greater than zero.
// Existence alone does NOT mean the file is a complete archive — see
// verifiedExistingArchive, which callers deciding whether to trust an
// on-disk file (--retry skip, or before a DROP PARTITION) must use instead.
func fileExists(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && fi.Size() > 0
}

// verifiedExistingArchive reports whether the Parquet file at outPath can be
// trusted as a complete, previously-finished archive of partition — i.e.
// whether --retry may safely skip re-archiving it. It is trusted only when
// BOTH: (1) archive_state records a row count for this partition (a
// completed prior run inserts that row only after the write finishes — a
// crash mid-write never reaches it), and (2) the file's own Parquet footer
// opens cleanly and reports that same row count (issue #802: a truncated
// file has no valid footer, even though its size is greater than zero). A
// missing archive_state row or a footer/row-count mismatch both mean the
// file cannot be trusted, so this returns false and the caller re-archives.
// (3) When the row records a file size, the file must have it.
func verifiedExistingArchive(ctx context.Context, db *sql.DB, outPath, partition, bintrailID string) (bool, error) {
	var recordedRows, recordedSize sql.NullInt64
	err := db.QueryRowContext(ctx,
		`SELECT row_count, file_size_bytes FROM archive_state WHERE partition_name = ? AND bintrail_id = ?`,
		partition, bintrailID,
	).Scan(&recordedRows, &recordedSize)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, err
	}
	if !recordedRows.Valid {
		return false, nil
	}
	// The size too, when the row records one: the same rows written by
	// another run (another compression, or a rotation that crossed this
	// one) are another file. Trusted, its upload's stamp is refused on the
	// size every cycle and the partition is put off forever; re-archived,
	// the row describes the file again.
	if recordedSize.Valid && recordedSize.Int64 > 0 {
		fi, err := os.Stat(outPath)
		if err != nil || fi.Size() != recordedSize.Int64 {
			return false, nil
		}
	}
	fileRows, err := archive.ValidateArchiveFile(outPath)
	if err != nil {
		return false, nil // truncated/invalid footer: not trusted, not a hard error
	}
	return fileRows == recordedRows.Int64, nil
}

// HiveArchivePath returns the Hive-partitioned path for a binlog_events partition
// archive. The layout is:
//
//	<archiveDir>/bintrail_id=<uuid>/event_date=<YYYY-MM-DD>/event_hour=<HH>/events.parquet
//
// Each hourly partition maps to exactly one file. The event_hour= directory level
// enables DuckDB Hive partition pruning on hour-scoped queries.
func HiveArchivePath(archiveDir, bintrailID, partitionName string) (string, error) {
	d, ok := indexer.PartitionDate(partitionName)
	if !ok {
		return "", fmt.Errorf("cannot parse partition date from %q", partitionName)
	}
	return filepath.Join(
		archiveDir,
		"bintrail_id="+bintrailID,
		"event_date="+d.UTC().Format("2006-01-02"),
		fmt.Sprintf("event_hour=%02d", d.UTC().Hour()),
		"events.parquet",
	), nil
}

// partitionInfo holds metadata for a single table partition.
type partitionInfo struct {
	Name        string
	Description string // LESS THAN value or "MAXVALUE"
	Ordinal     int
}

// listPartitions returns all partitions for binlog_events ordered by ordinal position.
func listPartitions(ctx context.Context, db *sql.DB, dbName string) ([]partitionInfo, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT PARTITION_NAME, IFNULL(PARTITION_DESCRIPTION, ''), PARTITION_ORDINAL_POSITION
		FROM information_schema.PARTITIONS
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'binlog_events'
		ORDER BY PARTITION_ORDINAL_POSITION`,
		dbName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var partitions []partitionInfo
	for rows.Next() {
		var p partitionInfo
		if err := rows.Scan(&p.Name, &p.Description, &p.Ordinal); err != nil {
			return nil, err
		}
		partitions = append(partitions, p)
	}
	return partitions, rows.Err()
}

// dropPartitions drops one or more named partitions in a single ALTER TABLE
// statement. The index's partition history records the drop FIRST (#2606):
// a reader that finds the record knows the index may lack events before its
// bound, and one whose drop then failed only refuses more. A drop the record
// cannot be written for does not run.
//
// held asks whether the cycle still holds its rotation lock (Lock.Check).
// It is asked before the record and again before every attempt: attempts
// are seconds apart, and a lock lost meanwhile means another rotator may be
// working on these partitions. Nil only in tests that drive the drop alone.
func dropPartitions(ctx context.Context, db *sql.DB, dbName string, names []string, held, stillSafe func(context.Context) error) error {
	if held != nil {
		if err := held(ctx); err != nil {
			return err
		}
	}
	if err := indexer.MarkPartitionsDropped(ctx, db, dbName, names); err != nil {
		return err
	}
	q := fmt.Sprintf("ALTER TABLE `%s`.`binlog_events` DROP PARTITION %s",
		dbName, strings.Join(names, ", "))
	return alterBinlogEvents(ctx, db, q, func(ctx context.Context) error {
		if held != nil {
			if err := held(ctx); err != nil {
				return err
			}
		}
		if stillSafe != nil {
			return stillSafe(ctx)
		}
		return nil
	})
}

// dropArchivedPartition drops one archived partition only while it still
// holds what its archive holds. unchanged checks that: it runs on the
// connection that holds binlog_events locked for writing, bounded by limit,
// right before the DROP on that connection (dropUnderTableLock), and on the
// pool, unbounded, before each retry. Like dropPartitions, it records the
// drop first and asks held before the record and before every attempt.
//
// twoStep, and an index server that refuses the lock (most often: the index
// account lacks the LOCK TABLES privilege), get the drop as it ran before
// the lock existed: unchanged on the pool right before the first attempt
// and before each retry, and a plain ALTER. A refused lock also logs a
// warning that says what that leaves open; a caller that asks for twoStep
// says why. Refusing to drop instead would let the index grow until its disk
// fills.
func dropArchivedPartition(ctx context.Context, db *sql.DB, dbName, name string, held func(context.Context) error, unchanged func(context.Context, rowQuerier, time.Duration) error, limit time.Duration, twoStep bool) error {
	if held != nil {
		if err := held(ctx); err != nil {
			return err
		}
	}
	if err := indexer.MarkPartitionsDropped(ctx, db, dbName, []string{name}); err != nil {
		return err
	}
	q := fmt.Sprintf("ALTER TABLE `%s`.`binlog_events` DROP PARTITION %s", dbName, name)
	stillSafe := func(ctx context.Context) error {
		if held != nil {
			if err := held(ctx); err != nil {
				return err
			}
		}
		return unchanged(ctx, db, 0)
	}
	if !twoStep {
		err := dropUnderTableLock(ctx, db, dbName, q, stillSafe, limit, func(ctx context.Context, conn *sql.Conn, limit time.Duration) error {
			return unchanged(ctx, conn, limit)
		})
		if !errors.Is(err, errTableLockRefused) {
			return err
		}
		slog.Warn("rotation: the index server refused to lock binlog_events, so the last check of an archived partition and its drop are two steps; a row written into the partition between them is dropped without being in the archive. If the index account lacks the privilege, grant it with GRANT LOCK TABLES ON <index database>.* TO <index account>",
			"db", dbName, "partition", name, "error", err)
	}
	if err := stillSafe(ctx); err != nil {
		return err
	}
	return alterBinlogEvents(ctx, db, q, stillSafe)
}

// slowCounts holds, per index database and partition, how many cycles in a
// row this process deferred the drop because the count with the table locked
// passed its bound (Options.SlowCountDeferrals). In memory on purpose: the
// built-in loop runs in one long-lived process, and a restart only gives a
// partition its few deferred cycles again; persisting it would need a new
// column for a counter that only shortens a wait.
var slowCounts = &slowCountStreaks{n: map[string]int{}}

type slowCountStreaks struct {
	mu sync.Mutex
	n  map[string]int
}

// note counts one more slow count for key and returns the streak.
func (s *slowCountStreaks) note(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.n[key]++
	return s.n[key]
}

// forget ends key's streak: the partition was dropped, or its archive was
// discarded and it is archived and counted again.
func (s *slowCountStreaks) forget(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.n, key)
}

// discardStaleArchive drops the archive of a partition that received rows
// after it was archived: its archive_state row and its staged file, so that
// (a) --retry re-archives instead of trusting the stale file, and (b) no
// later drop-only cycle trusts this partition as safely archived.
//
// The row and the file may already be another rotator's when this cycle lost
// its lock, so it confirms the lock first.
func discardStaleArchive(ctx context.Context, db *sql.DB, lock *Lock, name, bintrailID, outPath string) error {
	if err := lock.Check(ctx); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx,
		`DELETE FROM archive_state WHERE partition_name = ? AND bintrail_id = ?`,
		name, bintrailID); err != nil {
		return fmt.Errorf("invalidate stale archive state for %s: %w", name, err)
	}
	if err := os.Remove(outPath); err != nil && !os.IsNotExist(err) {
		slog.Warn("could not remove stale local archive after deferring drop", "partition", name, "error", err)
	}
	return nil
}

// warnTableBusy says a rotation statement was given up because the table was
// in use, and that the next cycle does it.
func warnTableBusy(dbName, what string, err error) {
	slog.Warn("rotation: the index table was in use, so this step waits for the next cycle rather than hold up capture; if it repeats, look for a long statement or a transaction left open on binlog_events",
		"db", dbName, "step", what, "error", err)
}

// partitionHasData reports whether the p_future catch-all partition holds any rows.
// Uses SELECT 1 ... LIMIT 1 rather than COUNT(*) for efficiency on large tables.
func partitionHasData(ctx context.Context, db *sql.DB, dbName string) (bool, error) {
	q := fmt.Sprintf("SELECT 1 FROM `%s`.`binlog_events` PARTITION (p_future) LIMIT 1", dbName)
	var dummy int
	err := db.QueryRowContext(ctx, q).Scan(&dummy)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, err
}

// computeToAdd returns how many new future partitions to add in a rotation
// cycle given the declarative --add-future target, the current future-headroom
// count, the number of partitions dropped this cycle, and --no-replace.
//
// Semantics:
//   - Top up toward `target` if `futureCount < target`; never shrink.
//   - Unless `noReplace`, add one replacement per dropped partition on top of
//     the top-up so a drop-and-add rotation keeps total count flat.
func computeToAdd(target, futureCount, dropped int, noReplace bool) int {
	toAdd := 0
	if target > futureCount {
		toAdd = target - futureCount
	}
	if !noReplace {
		toAdd += dropped
	}
	return toAdd
}

// partitionsToAdd is how many partitions a cycle adds after the latest
// named one: computeToAdd's count, plus, when there is a target, the hours
// the latest partition is behind the clock. New partitions start right
// after the latest one, so without those hours a table that fell behind
// would get only its missing hours, none ahead, cycle after cycle, and each
// new hour's rows would land in p_future until the next cycle (#2409).
// behind is the part of toAdd that catches up, so a deferred add can say
// its target without it.
func partitionsToAdd(target int, partitions []partitionInfo, nowHour time.Time, dropped int, noReplace bool) (toAdd, behind int) {
	toAdd = computeToAdd(target, countFuturePartitions(partitions, nowHour), dropped, noReplace)
	if toAdd > 0 && target > 0 {
		behind = hoursBehind(partitions, nowHour)
	}
	return toAdd + behind, behind
}

// countFuturePartitions returns how many named hourly partitions start
// strictly after the given reference hour. p_future and unrecognised names
// are ignored.
func countFuturePartitions(partitions []partitionInfo, ref time.Time) int {
	n := 0
	for _, p := range partitions {
		d, ok := indexer.PartitionDate(p.Name)
		if !ok {
			continue
		}
		if d.After(ref) {
			n++
		}
	}
	return n
}

// hoursBehind returns how many hourly partitions are missing between the
// latest named one and nowHour, nowHour included: 0 when the latest covers
// nowHour or later, or when there is no named partition at all.
func hoursBehind(partitions []partitionInfo, nowHour time.Time) int {
	var maxDate time.Time
	for _, p := range partitions {
		if d, ok := indexer.PartitionDate(p.Name); ok && d.After(maxDate) {
			maxDate = d
		}
	}
	if maxDate.IsZero() || !maxDate.Before(nowHour) {
		return 0
	}
	return int(nowHour.Sub(maxDate) / time.Hour)
}

// nextPartitionStart returns the hour for the first new partition to add.
// It finds the latest p_YYYYMMDDHH partition and returns the following hour.
// Falls back to the current hour (UTC) if no named hourly partitions exist.
func nextPartitionStart(partitions []partitionInfo) time.Time {
	var maxDate time.Time
	for _, p := range partitions {
		d, ok := indexer.PartitionDate(p.Name)
		if !ok {
			continue
		}
		if d.After(maxDate) {
			maxDate = d
		}
	}
	if maxDate.IsZero() {
		return time.Now().UTC().Truncate(time.Hour)
	}
	return maxDate.Add(time.Hour)
}

// addFuturePartitions reorganizes p_future to insert n new hourly partitions
// beginning at startDate, then appends a new p_future MAXVALUE catch-all.
func addFuturePartitions(ctx context.Context, db *sql.DB, dbName string, startDate time.Time, n int) error {
	parts := make([]string, 0, n+1)
	for i := range n {
		d := startDate.Add(time.Duration(i) * time.Hour)
		nextHour := d.Add(time.Hour)
		parts = append(parts, fmt.Sprintf(
			"PARTITION %s VALUES LESS THAN (TO_SECONDS('%s'))",
			indexer.PartitionName(d),
			nextHour.UTC().Format("2006-01-02 15:04:05"),
		))
	}
	parts = append(parts, "PARTITION p_future VALUES LESS THAN MAXVALUE")

	q := fmt.Sprintf(
		"ALTER TABLE `%s`.`binlog_events` REORGANIZE PARTITION p_future INTO (\n\t%s\n)",
		dbName,
		strings.Join(parts, ",\n\t"),
	)
	return alterBinlogEvents(ctx, db, q, nil)
}
