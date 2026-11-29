package cliapp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/dbtrail/dbtrail/internal/baseline"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/storage"
)

var uploadCmd = &cobra.Command{
	Use:   "upload",
	Short: "Upload local Parquet files to S3",
	Long: `Uploads Parquet files from a local directory to an S3 destination,
preserving the directory structure as S3 key prefixes.

This command is useful when Parquet files were created by 'baseline' or
'rotate --archive-dir' without the S3 upload flags (e.g. because the network
was down or credentials weren't configured at the time).

When --index-dsn is provided, the command also updates the archive_state table
with S3 metadata for files whose paths match the Hive-partitioned archive
layout (bintrail_id=<uuid>/event_date=<date>/event_hour=<hour>/events.parquet).

Examples:
  # Upload archive Parquet files created by a previous rotate
  bintrail upload \
    --source /var/lib/bintrail/archives/ \
    --destination s3://my-bucket/archives/

  # Upload baseline Parquet files, skipping already-uploaded ones
  bintrail upload \
    --source /var/lib/bintrail/baselines/2026-03-01T00-00-00Z/ \
    --destination s3://my-bucket/baselines/ \
    --retry

  # Upload and record in archive_state (for rotate archives)
  bintrail upload \
    --source /var/lib/bintrail/archives/ \
    --destination s3://my-bucket/archives/ \
    --index-dsn 'user:pass@tcp(localhost:3306)/binlog_index'`,
	RunE: runUpload,
}

var (
	uplSource      string
	uplDestination string
	uplRegion      string
	uplIndexDSN    string
	uplFormat      string
	uplRetry       bool
)

func init() {
	uploadCmd.Flags().StringVar(&uplSource, "source", "", "Local directory containing Parquet files to upload (required)")
	uploadCmd.Flags().StringVar(&uplDestination, "destination", "", "S3 destination URL (e.g. s3://my-bucket/archives/) (required)")
	uploadCmd.Flags().StringVar(&uplRegion, "region", "", "AWS region of the --destination bucket (default: the bucket's own region, found automatically; AWS_REGION or ~/.aws/config with a custom S3 endpoint)")
	uploadCmd.Flags().StringVar(&uplIndexDSN, "index-dsn", "", "Update archive_state table with S3 metadata after upload")
	uploadCmd.Flags().StringVar(&uplFormat, "format", "text", "Output format: text or json")
	uploadCmd.Flags().BoolVar(&uplRetry, "retry", false, "Skip files that already exist in S3 (via HeadObject check)")
	_ = uploadCmd.MarkFlagRequired("source")
	_ = uploadCmd.MarkFlagRequired("destination")
	bindCommandEnv(uploadCmd)

	rootCmd.AddCommand(uploadCmd)
}

func runUpload(cmd *cobra.Command, args []string) error {
	if !cliutil.IsValidOutputFormat(uplFormat) {
		return fmt.Errorf("invalid --format %q; must be text or json", uplFormat)
	}

	bucket, prefix, err := storage.ParseS3URL(uplDestination)
	if err != nil {
		return fmt.Errorf("invalid --destination: %w", err)
	}

	// Verify source directory exists.
	info, err := os.Stat(uplSource)
	if err != nil {
		return fmt.Errorf("--source: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf("--source %q is not a directory", uplSource)
	}

	ctx := cmd.Context()

	// For the bucket: it signs for the bucket's own region when --region is
	// not given (#2688).
	client, err := storage.NewS3ClientForBucket(ctx, bucket, uplRegion)
	if err != nil {
		return err
	}

	// The index, when given, is opened before the walk: --retry asks it
	// which file each archive's row describes before replacing an object.
	var db *sql.DB
	if uplIndexDSN != "" {
		db, err = config.Connect(uplIndexDSN)
		if err != nil {
			return fmt.Errorf("connect to index DB: %w", err)
		}
		defer db.Close()
	}

	start := time.Now()
	var uploaded, skipped int

	// Collect uploaded file info for optional archive_state updates.
	var dbUpdates []uploadedFile
	// record keeps an archive file for the archive_state update, with the
	// size it had before its upload began.
	record := func(path, key string, size int64, sent bool) {
		if uplIndexDSN == "" {
			return
		}
		if bintrailID, partName := archive.ParseArchivePath(path); bintrailID != "" && partName != "" {
			dbUpdates = append(dbUpdates, uploadedFile{s3Key: key, bintrailID: bintrailID, partName: partName, size: size, sent: sent})
		}
	}

	err = walkUploadable(uplSource, func(path string) error {
		key, err := storage.BuildS3Key(uplSource, path, prefix)
		if err != nil {
			return err
		}

		// The size before the upload starts: what archive_state must still
		// record for the stamp to name this file (see stampUploads).
		fi, err := os.Stat(path)
		if err != nil {
			return err
		}
		size := fi.Size()

		if uplRetry {
			// Skipped only when the object is this file: uploads send the
			// bytes unchanged, so it has the file's size. An archive that
			// rotate wrote again since the last upload is sent again;
			// skipping it on the older object's presence left its
			// partition waiting for an upload forever.
			osize, known, exists, err := uploadObjectSizeFunc(ctx, client, bucket, key)
			if err != nil {
				return err
			}
			if exists && known && osize == size {
				slog.Info("skipping existing S3 object (--retry)", "bucket", bucket, "key", key)
				skipped++
				// Already uploaded: with --index-dsn its row is stamped
				// like an upload's, so an upload whose stamp was refused
				// (the file changed while it was sent) is not skipped
				// unstamped forever.
				record(path, key, size, false)
				return nil
			}
			if exists {
				// An object of another size: either an older upload of
				// the archive the index records now, or the newer one,
				// with this folder holding an older copy. Only the index
				// tells them apart, so it is replaced only when the index
				// says this file is the archive. Without the index, or for
				// a file it has no row for, it is skipped as before.
				replace, why, err := replaceObjectWith(ctx, db, path, size)
				if err != nil {
					return err
				}
				if !replace {
					slog.Warn("S3 object differs from this file and it was left as it is (--retry)",
						"bucket", bucket, "key", key, "object_bytes", osize, "file_bytes", size, "reason", why)
					skipped++
					return nil
				}
				slog.Info("S3 object is not the archive the index records (--retry); replacing it with this file",
					"bucket", bucket, "key", key, "object_bytes", osize, "file_bytes", size, "object_size_known", known)
			}
		}

		if err := uploadFileFn(ctx, client, path, bucket, key); err != nil {
			return err
		}
		slog.Debug("uploaded", "file", path, "bucket", bucket, "key", key)
		uploaded++

		if uplFormat != "json" {
			fmt.Fprintf(os.Stdout, "uploaded %s → s3://%s/%s\n", path, bucket, key)
		}

		record(path, key, size, true)

		return nil
	})
	if err != nil {
		return fmt.Errorf("upload: %w", err)
	}

	// Update archive_state if --index-dsn was provided and we have matching files.
	var dbUpdated, stampsCleared int
	if db != nil && len(dbUpdates) > 0 {
		dbUpdated, stampsCleared, err = stampUploads(ctx, db, bucket, dbUpdates)
		if err != nil {
			return err
		}
		slog.Info("archive_state updated", "rows", dbUpdated)
	}

	duration := time.Since(start)
	slog.Info("upload complete",
		"uploaded", uploaded,
		"skipped", skipped,
		"archive_state_updated", dbUpdated,
		"duration_ms", duration.Milliseconds())

	if uplFormat == "json" {
		result := struct {
			Uploaded    int    `json:"uploaded"`
			Skipped     int    `json:"skipped"`
			Destination string `json:"destination"`
			DBUpdated   int    `json:"archive_state_updated,omitempty"`
			Cleared     int    `json:"stamps_cleared,omitempty"`
			DurationMs  int64  `json:"duration_ms"`
		}{
			Uploaded:    uploaded,
			Skipped:     skipped,
			Destination: uplDestination,
			DBUpdated:   dbUpdated,
			Cleared:     stampsCleared,
			DurationMs:  duration.Milliseconds(),
		}
		if err := cliutil.OutputJSON(result); err != nil {
			return err
		}
		return stampsClearedErr(stampsCleared)
	}

	fmt.Printf("Upload complete.\n")
	fmt.Printf("  uploaded  : %d files → %s\n", uploaded, uplDestination)
	if skipped > 0 {
		fmt.Printf("  skipped   : %d files (already in S3)\n", skipped)
	}
	if dbUpdated > 0 {
		fmt.Printf("  db updated: %d archive_state rows\n", dbUpdated)
	}
	if stampsCleared > 0 {
		fmt.Printf("  stamps cleared: %d archive_state rows (see the warnings)\n", stampsCleared)
	}

	return stampsClearedErr(stampsCleared)
}

// stampsClearedErr makes an upload that replaced a partition's recorded
// archive in S3 exit non-zero: the files were sent, but S3 no longer holds
// the archive the index records for those partitions, and a warning in a log
// is too easy to miss for that.
func stampsClearedErr(n int) error {
	if n == 0 {
		return nil
	}
	return fmt.Errorf("upload replaced the S3 object of %d partition(s) with a file that is not the archive archive_state records; their upload stamps were cleared, so they are not dropped until the recorded archive is uploaded again. If such a partition was already dropped, S3 now holds an older copy than the recorded one", n)
}

// The S3 calls of `bintrail upload`, variables so a test answers for a fake
// bucket.
var (
	uploadObjectSizeFunc = func(ctx context.Context, client *s3.Client, bucket, key string) (int64, bool, bool, error) {
		return storage.S3ObjectSize(ctx, client, bucket, key)
	}
	uploadFileFn = storage.UploadFile
)

// uploadedFile is an archive file sent (or found already sent) by `bintrail
// upload`, for its archive_state stamp.
type uploadedFile struct {
	s3Key      string
	bintrailID string
	partName   string
	size       int64 // the file's size before its upload began
	sent       bool  // uploaded by this run (false: skipped by --retry)
}

// replaceObjectWith decides whether --retry replaces an S3 object of another
// size with the archive file at path: only when the index's row for that
// partition records this file's size. With no index, a path outside the
// archive layout, no row, or a row with no size, it answers no (skip, as
// before). why says what was decided on.
func replaceObjectWith(ctx context.Context, db *sql.DB, path string, size int64) (bool, string, error) {
	if db == nil {
		return false, "no --index-dsn to tell which copy is the archive", nil
	}
	bintrailID, partName := archive.ParseArchivePath(path)
	if bintrailID == "" || partName == "" {
		return false, "not an archive file the index records", nil
	}
	var recorded sql.NullInt64
	err := db.QueryRowContext(ctx,
		`SELECT file_size_bytes FROM archive_state WHERE partition_name = ? AND bintrail_id = ?`,
		partName, bintrailID).Scan(&recorded)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, "the index has no row for this archive", nil
	case err != nil:
		return false, "", fmt.Errorf("read archive_state for %s: %w", partName, err)
	case !recorded.Valid || recorded.Int64 == 0:
		// Nothing to tell the copies apart with, so the object stays: an
		// older copy replacing it would be stamped (stampUploads accepts a
		// row with no size) without a word.
		return false, "the index records no size for this archive, so it cannot tell which copy is the archive", nil
	case recorded.Int64 == size:
		return true, "the index records this file's size", nil
	}
	return false, fmt.Sprintf("the index records a %d-byte archive for this partition, so this %d-byte file is not it (an older copy?)", recorded.Int64, size), nil
}

// stampUploads records each file's upload in archive_state. A row is stamped
// only while it still records the size the file had when its upload began:
// rotate archives a partition again into the same path, and a stamp written
// after that, for the bytes sent before, would name an older object as the
// upload of the new file, which a later drop then trusts. A row with no size
// recorded (NULL or 0) has nothing to compare and is stamped as before.
//
// It also returns how many stamps it cleared (see the default case below).
func stampUploads(ctx context.Context, db *sql.DB, bucket string, files []uploadedFile) (updated, cleared int, err error) {
	for _, u := range files {
		res, err := db.ExecContext(ctx,
			`UPDATE archive_state
				SET s3_bucket = ?, s3_key = ?, s3_uploaded_at = UTC_TIMESTAMP()
			WHERE partition_name = ? AND bintrail_id = ?
			  AND (file_size_bytes = ? OR file_size_bytes IS NULL OR file_size_bytes = 0)`,
			bucket, u.s3Key, u.partName, u.bintrailID, u.size,
		)
		if err != nil {
			return updated, cleared, fmt.Errorf("update archive_state for %s: %w", u.partName, err)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			updated++
			continue
		}
		// Nothing changed: no row, a row of another file, or a row already
		// holding these values (a second stamp within the same second).
		var recorded sql.NullInt64
		err = db.QueryRowContext(ctx,
			`SELECT file_size_bytes FROM archive_state WHERE partition_name = ? AND bintrail_id = ?`,
			u.partName, u.bintrailID).Scan(&recorded)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			slog.Warn("archive_state row not found, skipping DB update",
				"partition", u.partName, "bintrail_id", u.bintrailID)
		case err != nil:
			return updated, cleared, fmt.Errorf("read archive_state for %s: %w", u.partName, err)
		case !recorded.Valid || recorded.Int64 == 0 || recorded.Int64 == u.size:
			updated++
		case !u.sent:
			slog.Warn("archive_state records a different file for this partition than the S3 object; not marked as uploaded",
				"partition", u.partName, "bintrail_id", u.bintrailID,
				"recorded_bytes", recorded.Int64, "object_bytes", u.size)
		default:
			// The upload replaced the object at this key with a file the
			// row does not describe: the stamp the row carries, if it names
			// this key, names an object that is gone. Cleared, the drop of
			// the partition waits for an upload of the recorded file.
			res, err := db.ExecContext(ctx,
				`UPDATE archive_state SET s3_uploaded_at = NULL
				WHERE partition_name = ? AND bintrail_id = ? AND s3_bucket = ? AND s3_key = ? AND s3_uploaded_at IS NOT NULL`,
				u.partName, u.bintrailID, bucket, u.s3Key)
			if err != nil {
				return updated, cleared, fmt.Errorf("clear archive_state stamp for %s: %w", u.partName, err)
			}
			msg := "the uploaded file is not the archive archive_state records for this partition (an older copy, or the partition was archived again during the upload); not marked as uploaded"
			if n, _ := res.RowsAffected(); n > 0 {
				cleared++
				msg += ". It replaced the object the partition's upload stamp named, so that stamp was cleared: the partition is not dropped until the recorded file is uploaded again. If the partition was already dropped, S3 now holds an older copy than the recorded one"
			}
			slog.Warn(msg, "partition", u.partName, "bintrail_id", u.bintrailID,
				"recorded_bytes", recorded.Int64, "uploaded_bytes", u.size)
		}
	}
	return updated, cleared, nil
}

// walkUploadable calls fn with every file under root that `bintrail upload`
// sends: an uploadable file that is not one the snapshots folder keeps for
// itself (#2691, baseline.IsLocalOnly). Without that rule an upload of a
// snapshots root sent the Parquet of an interrupted prune's leftover
// (.<snapshot>.pruning) and of the daemon's work directories under names no
// reader knows.
//
// Only on a folder of snapshots (baseline.IsSnapshotsRoot): `bintrail upload`
// also sends archives and any other Parquet tree, where a dot-named
// directory is the operator's own data and is sent as before.
func walkUploadable(root string, fn func(path string) error) error {
	snapshots := baseline.IsSnapshotsRoot(root)
	return filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr == nil && snapshots && baseline.IsLocalOnly(root, path) {
			slog.Info("upload: not sent; it belongs to the snapshots folder itself, not to a snapshot", "path", path)
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if walkErr != nil || d.IsDir() {
			return walkErr
		}
		if !uploadable(path) {
			return nil
		}
		return fn(path)
	})
}

// uploadable reports whether `bintrail upload` sends a file: Parquet, and the
// two files of a table delta (#1638), which are Parquet under another suffix.
//
// The delta travels WITH its table, and that is not a nicety. A table file
// uploaded without it is not a smaller backup, it is a wrong one: the file is
// the table as it was when its chain of deltas started, under a directory that
// says otherwise, and a reader bounds its event window by that directory.
func uploadable(path string) bool {
	lower := strings.ToLower(path)
	return strings.HasSuffix(lower, ".parquet") ||
		strings.HasSuffix(lower, baseline.TableDeltaPosdelSuffix) ||
		strings.HasSuffix(lower, baseline.TableDeltaUpsertsSuffix) ||
		uploadablePG(path)
}
