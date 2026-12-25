package rotation

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/storage"
)

// Early copies (#3748).
//
// Rotation archives a partition when it drops it, after the retention. Until
// then the hour exists in one place, the index MySQL, and losing that volume
// loses it. An early copy is the same Parquet file written soon after the
// hour closes and uploaded beside the archives (archive.EarlyDir), while the
// partition stays in the index. `restore-index` loads it for an hour that has
// no archive.
//
// It is a copy, not an archive: nothing reads it while the index is alive,
// archive_state does not know it, and the drop at the retention archives the
// partition as it always did and then removes the copy.
//
// A copy can fall behind its partition: a transaction that ran past the end
// of the hour commits rows into it, a capture that catches up writes old
// rows, a capture that restarts deletes and re-indexes. Every cycle compares
// each copied partition with what its copy recorded (row count and highest
// event_id, the comparison the drop makes) and writes the copy again on a
// difference. So a copy is behind by one cycle at most, and by the changes
// that comparison cannot see (see the guard in Perform).

// DefaultEarlyMargin is how far capture must be past the end of an hour
// before the hour is copied. Most rows that reach an hour late reach it
// within minutes; a copy written before them is written twice.
const DefaultEarlyMargin = 10 * time.Minute

// earlyPerCycle bounds the copies one cycle writes, newest hour first. The
// steady state is one per hour. The first cycle after the feature is turned
// on has the whole retention window to copy, and an index whose drops are
// held back has more: neither may keep a cycle, which holds the rotation
// lock, busy for hours.
const earlyPerCycle = 12

// ddlEarlyArchiveState records what each early copy held when it was
// written. Created by the first cycle that writes one, not by `init`: an
// index that never copies early does not need it, and nothing but rotation
// reads it. Like archive_state it can be lost without losing data: the next
// cycle writes every copy again.
const ddlEarlyArchiveState = `CREATE TABLE IF NOT EXISTS early_archive_state (
    partition_name  VARCHAR(20)  NOT NULL,
    bintrail_id     VARCHAR(36)  NOT NULL,
    s3_bucket       VARCHAR(255) NOT NULL,
    s3_key          VARCHAR(1024) NOT NULL,
    file_size_bytes BIGINT UNSIGNED NOT NULL,
    row_count       BIGINT UNSIGNED NOT NULL COMMENT 'rows in the copy; with max_event_id, what the partition is compared with to tell whether the copy is still current (#3748)',
    max_event_id    BIGINT UNSIGNED NOT NULL COMMENT 'highest event_id in the copy',
    uploaded_at     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (partition_name, bintrail_id)
) ENGINE=InnoDB`

// deleteObjectFunc removes an S3 object; a var so tests need no bucket.
var deleteObjectFunc = storage.DeleteObject

// earlyRecord is one early_archive_state row. Found is false when the
// partition has no copy on record.
type earlyRecord struct {
	Found      bool
	Bucket     string
	Key        string
	Rows       int64
	MaxEventID int64
}

func isNoSuchTable(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == 1146
}

func earlyRecordOf(ctx context.Context, db *sql.DB, partition, bintrailID string) (earlyRecord, error) {
	r := earlyRecord{Found: true}
	err := db.QueryRowContext(ctx,
		`SELECT s3_bucket, s3_key, row_count, max_event_id FROM early_archive_state
		 WHERE partition_name = ? AND bintrail_id = ?`,
		partition, bintrailID).Scan(&r.Bucket, &r.Key, &r.Rows, &r.MaxEventID)
	if errors.Is(err, sql.ErrNoRows) || isNoSuchTable(err) {
		return earlyRecord{}, nil
	}
	if err != nil {
		return earlyRecord{}, err
	}
	return r, nil
}

// capturePassed is the newest moment capture is known to have read its
// source through: the time of the last change it indexed, or the last time
// it had read everything the source had sent, whichever is later. The second
// is what moves on a source with no writes, where the hour of the last
// change would otherwise never be copied. Zero when there is no capture
// position (an index filled by `bintrail index`, or a capture that has not
// saved yet): nothing says an hour is finished, so nothing is copied.
func capturePassed(ctx context.Context, db *sql.DB) (time.Time, error) {
	var last, caught sql.NullTime
	err := db.QueryRowContext(ctx,
		`SELECT last_event_time, caught_up_at FROM stream_state WHERE id = 1`).Scan(&last, &caught)
	if errors.Is(err, sql.ErrNoRows) || isNoSuchTable(err) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	var t time.Time
	if last.Valid {
		t = last.Time.UTC()
	}
	if caught.Valid && caught.Time.After(t) {
		t = caught.Time.UTC()
	}
	return t, nil
}

// earlyCandidates is the partitions an early-copy pass looks at, newest
// first: every hourly partition that is inside the retention (not before
// cutoff; a zero cutoff means drops are off and every hour counts) and that
// capture has passed by the margin. Partitions before the cutoff belong to
// the drop, which archives them.
func earlyCandidates(partitions []partitionInfo, cutoff, passed time.Time, margin time.Duration) []string {
	if passed.IsZero() {
		return nil
	}
	type cand struct {
		name string
		hour time.Time
	}
	var cs []cand
	for _, p := range partitions {
		d, ok := indexer.PartitionDate(p.Name)
		if !ok {
			continue
		}
		if !cutoff.IsZero() && d.Before(cutoff) {
			continue
		}
		if d.Add(time.Hour).Add(margin).After(passed) {
			continue
		}
		cs = append(cs, cand{p.Name, d})
	}
	slices.SortFunc(cs, func(a, b cand) int { return b.hour.Compare(a.hour) })
	names := make([]string, len(cs))
	for i, c := range cs {
		names[i] = c.name
	}
	return names
}

// earlyCopyCurrent reports whether the copy on record still holds what the
// partition holds, at the place this cycle would write it.
func earlyCopyCurrent(rec earlyRecord, live partitionShape, bucket, key string) bool {
	return rec.Found && rec.Rows == live.Rows && rec.MaxEventID == live.MaxEventID &&
		rec.Bucket == bucket && rec.Key == key
}

// earlyResult is what one early-copy pass did.
type earlyResult struct {
	// Written copies, Failed ones (the upload or the record), Removed ones
	// (a partition that no longer holds rows), and Left: partitions that
	// need a copy and wait for a later cycle (earlyPerCycle).
	Written, Failed, Removed, Left int
}

// copyPartitionsEarly brings the early copies of an index up to date: one
// pass over the closed hours inside the retention. A failure to copy one
// hour is logged and counted, and the pass goes on: the copies protect
// against a loss that has not happened, and must not stop the rotation that
// keeps the index from filling its disk. Only a lost rotation lock, a
// cancelled context or an index that cannot be read ends the pass with an
// error.
func copyPartitionsEarly(ctx context.Context, db *sql.DB, dbName string, lock *Lock, opts Options, partitions []partitionInfo, cutoff time.Time) (earlyResult, error) {
	var res earlyResult
	margin := opts.EarlyMargin
	if margin <= 0 {
		margin = DefaultEarlyMargin
	}
	passed, err := capturePassed(ctx, db)
	if err != nil {
		return res, fmt.Errorf("read capture's position for the early copies: %w", err)
	}
	names := earlyCandidates(partitions, cutoff, passed, margin)
	if len(names) == 0 {
		return res, nil
	}
	if _, err := db.ExecContext(ctx, ddlEarlyArchiveState); err != nil {
		return res, fmt.Errorf("create early_archive_state: %w", err)
	}
	bucket, prefix, err := storage.ParseS3URL(opts.ArchiveS3)
	if err != nil {
		return res, fmt.Errorf("invalid --archive-s3: %w", err)
	}
	client, err := storage.NewS3ClientForBucket(ctx, bucket, opts.ArchiveS3Region)
	if err != nil {
		return res, fmt.Errorf("init S3 client: %w", err)
	}

	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		outPath, err := archive.EarlyPath(opts.ArchiveDir, opts.BintrailID, name)
		if err != nil {
			return res, fmt.Errorf("build early copy path for %s: %w", name, err)
		}
		key, err := storage.BuildS3Key(opts.ArchiveDir, outPath, prefix)
		if err != nil {
			return res, fmt.Errorf("build early copy S3 key for %s: %w", name, err)
		}
		rec, err := earlyRecordOf(ctx, db, name, opts.BintrailID)
		if err != nil {
			return res, fmt.Errorf("read the early copy record of %s: %w", name, err)
		}
		live, err := partitionShapeOf(ctx, db, dbName, name, 0)
		if err != nil {
			return res, fmt.Errorf("count partition %s for its early copy: %w", name, err)
		}
		if live.Rows == 0 {
			// Nothing to protect. A copy on record is of rows the partition
			// no longer holds (a capture that restarted removed them and
			// indexed them again elsewhere): a restore that loaded it would
			// bring them back beside their second copy.
			if rec.Found {
				if err := lock.Check(ctx); err != nil {
					return res, err
				}
				if removeEarlyCopy(ctx, db, client, name, opts.BintrailID, rec) {
					res.Removed++
				}
			}
			continue
		}
		if earlyCopyCurrent(rec, live, bucket, key) {
			continue
		}
		if res.Written+res.Failed >= earlyPerCycle {
			res.Left++
			continue
		}
		if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
			return res, fmt.Errorf("create early copy directory for %s: %w", name, err)
		}
		st, err := archive.ArchivePartitionChecked(ctx, db, dbName, name, outPath, opts.ArchiveCompression, lock.Check)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, ErrLockLost) {
				return res, fmt.Errorf("copy partition %s early: %w", name, err)
			}
			slog.Warn("rotation: could not write the early copy of a partition; the next cycle tries again",
				"db", dbName, "partition", name, "error", err)
			res.Failed++
			continue
		}
		err = uploadEarlyCopy(ctx, db, lock, client, name, opts.BintrailID, outPath, bucket, key, st)
		if rmErr := os.Remove(outPath); rmErr != nil && !os.IsNotExist(rmErr) {
			slog.Warn("rotation: could not remove the staged early copy", "partition", name, "file", outPath, "error", rmErr)
		}
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, ErrLockLost) {
				return res, fmt.Errorf("copy partition %s early: %w", name, err)
			}
			slog.Warn("rotation: could not upload the early copy of a partition; until it is, losing the index loses this hour. The next cycle tries again",
				"db", dbName, "partition", name, "bucket", bucket, "key", key, "error", err)
			res.Failed++
			continue
		}
		res.Written++
		if rec.Found && rec.Bucket == bucket && rec.Key != key {
			// The destination's prefix changed: the copy under the old one
			// would be loaded by a restore pointed there.
			if derr := deleteObjectFunc(ctx, client, rec.Bucket, rec.Key); derr != nil {
				slog.Warn("rotation: could not remove the early copy under the previous prefix",
					"partition", name, "bucket", rec.Bucket, "key", rec.Key, "error", derr)
			}
		}
		slog.Info("copied partition to S3 early", "db", dbName, "partition", name, "rows", st.Rows, "bucket", bucket, "key", key)
	}
	if res.Written > 0 {
		// The schema snapshots and the server identity a restore needs
		// beside the events (#1196). The drop writes them too, but an index
		// younger than its retention has dropped nothing yet, and its early
		// copies would restore without them. Best effort, as there.
		writeMetaSidecar(ctx, db, opts, client, bucket, prefix)
	}
	return res, nil
}

// writeMetaSidecar persists the index-meta sidecar beside this source's
// archives and uploads it. Failures are logged: the events are the payload.
func writeMetaSidecar(ctx context.Context, db *sql.DB, opts Options, client *s3.Client, bucket, prefix string) {
	sidecarDir := filepath.Join(opts.ArchiveDir, "bintrail_id="+opts.BintrailID)
	if err := archive.WriteMetaSidecar(ctx, db, sidecarDir); err != nil {
		slog.Warn("could not write index-meta sidecar; a future restore-index will be missing schema snapshots/identity", "error", err)
		return
	}
	sidecarPath := filepath.Join(sidecarDir, archive.MetaSidecarName)
	key, err := storage.BuildS3Key(opts.ArchiveDir, sidecarPath, prefix)
	if err != nil {
		slog.Warn("could not build sidecar S3 key", "error", err)
		return
	}
	if err := uploadFileFunc(ctx, client, sidecarPath, bucket, key); err != nil {
		slog.Warn("could not upload index-meta sidecar to S3", "error", err)
	}
}

// uploadEarlyCopy uploads the staged copy and records what it holds. The
// record is written after the upload: a record without its object would
// tell every later cycle that the hour is protected.
func uploadEarlyCopy(ctx context.Context, db *sql.DB, lock *Lock, client *s3.Client, name, bintrailID, path, bucket, key string, st archive.Stats) error {
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	if err := lock.Check(ctx); err != nil {
		return err
	}
	if err := uploadFileFunc(ctx, client, path, bucket, key); err != nil {
		return err
	}
	if err := lock.Check(ctx); err != nil {
		return err
	}
	_, err = db.ExecContext(ctx,
		`INSERT INTO early_archive_state
			(partition_name, bintrail_id, s3_bucket, s3_key, file_size_bytes, row_count, max_event_id)
		 VALUES (?, ?, ?, ?, ?, ?, ?)
		 ON DUPLICATE KEY UPDATE
			s3_bucket = VALUES(s3_bucket),
			s3_key = VALUES(s3_key),
			file_size_bytes = VALUES(file_size_bytes),
			row_count = VALUES(row_count),
			max_event_id = VALUES(max_event_id),
			uploaded_at = CURRENT_TIMESTAMP`,
		name, bintrailID, bucket, key, fi.Size(), st.Rows, st.Newest.EventID)
	if err != nil {
		return fmt.Errorf("record the early copy: %w", err)
	}
	return nil
}

// removeEarlyCopy deletes a copy's object and then its record, and reports
// whether both went. Best effort: a copy left behind costs storage, and a
// restore names every early copy it loads. The record goes last, so a
// failed delete is tried again by the next cycle.
func removeEarlyCopy(ctx context.Context, db *sql.DB, client *s3.Client, name, bintrailID string, rec earlyRecord) bool {
	if err := deleteObjectFunc(ctx, client, rec.Bucket, rec.Key); err != nil {
		slog.Warn("rotation: could not remove an early copy that is no longer needed; the next cycle tries again",
			"partition", name, "bucket", rec.Bucket, "key", rec.Key, "error", err)
		return false
	}
	if _, err := db.ExecContext(ctx,
		`DELETE FROM early_archive_state WHERE partition_name = ? AND bintrail_id = ?`,
		name, bintrailID); err != nil {
		slog.Warn("rotation: could not remove the record of an early copy",
			"partition", name, "error", err)
		return false
	}
	return true
}

// removeEarlyCopyOfDropped removes the early copy of a partition this cycle
// just dropped: its archive is in S3 now (the drop waits for the upload), so
// the copy protects nothing. Runs whether or not early copies are on, so
// that turning them off leaves none behind past the retention.
func removeEarlyCopyOfDropped(ctx context.Context, db *sql.DB, client *s3.Client, name, bintrailID string) {
	rec, err := earlyRecordOf(ctx, db, name, bintrailID)
	if err != nil {
		slog.Warn("rotation: could not read the early copy record of a dropped partition", "partition", name, "error", err)
		return
	}
	if !rec.Found {
		return
	}
	removeEarlyCopy(ctx, db, client, name, bintrailID, rec)
}
