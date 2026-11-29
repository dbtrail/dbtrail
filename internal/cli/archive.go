package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-sql-driver/mysql"
	"github.com/parquet-go/parquet-go"
	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/rotation"
	"github.com/dbtrail/dbtrail/internal/storage"
)

// archiveCmd is the parent for archive-maintenance subcommands (the
// `config init` parent+sub precedent).
var archiveCmd = &cobra.Command{
	Use:   "archive",
	Short: "Archive maintenance commands",
}

var archiveReconcileCmd = &cobra.Command{
	Use:   "reconcile",
	Short: "Re-sync archive_state with the Parquet files actually on disk / in S3",
	Long: `Treats archive_state as a rebuildable cache over the self-describing
Hive-partitioned archive layout (#392). Scans the given backends for
bintrail_id=<uuid>/event_date=<d>/event_hour=<h>/*.parquet files, derives the
registry row each file implies, and diffs against archive_state:

  - files without rows   → --repair re-registers them (restores archive
                           auto-discovery and planner coverage after an
                           index rebuild)
  - rows without files   → reported; --prune deletes them (registry rows
                           only; data files are NEVER touched)
  - metadata drift       → --repair updates (file size always; row counts
                           and the archived column set from Parquet footers,
                           which a local scan reads anyway and an S3 scan
                           reads only under --deep)

The archived column set is what lets the DuckDB schema bintrail views writes
read the layout one group per schema instead of opening every file's footer on
every query (#1535). On an S3 archive that means --deep --repair: without
--deep no remote footer is read, so the repair records nothing.

The default is a DRY-RUN that prints the drift and exits non-zero when any
exists; safe to run from cron as a drift monitor. Note the first run after
upgrading to a build that records the column set reports drift on every
partition that predates it — that is the backfill asking to be run, not a new
fault.

Safety rules:
  - a row is only a prune candidate when EVERY backend it references was
    scanned by this invocation and came up empty; a row referencing S3
    during a --archive-dir-only run is reported as unverified, never pruned
  - rows younger than --prune-min-age are never pruned (a concurrent
    rotate may still be mid-write)
  - a scanned backend whose scan finds ZERO layout files provides no
    testimony (a mistyped path looks identical to a real wipe), so its
    rows are reported unverified, never pruned; pass
    --trust-empty-scan=local|s3 NAMING the legitimately emptied backend
    to allow those prunes (the vouch is per-backend so it can never
    disarm the gate for the other, possibly misconfigured one; vouched
    prunes are marked in their reason). Note --repair's column clears
    deliberately keep trusting an empty scan; they are reversible and
    the other backend's file was verified present for that partition
  - repair is backend-scoped: a local-only run never touches S3 columns

Examples:

  # cron drift monitor (read-only; non-zero exit on drift)
  bintrail archive reconcile --index-dsn "$IDX" \
    --archive-dir /var/lib/bintrail/archives --archive-s3 s3://bkt/archives/

  # rebuild the registry after an index loss
  bintrail archive reconcile --index-dsn "$IDX" --archive-s3 s3://bkt/archives/ --repair

  # also drop registrations whose files are gone from BOTH backends
  bintrail archive reconcile --index-dsn "$IDX" \
    --archive-dir /var/lib/bintrail/archives --archive-s3 s3://bkt/archives/ \
    --repair --prune`,
	RunE: runArchiveReconcile,
}

var (
	arcIndexDSN    string
	arcDir         string
	arcS3          string
	arcRegion      string
	arcRepair      bool
	arcPrune       bool
	arcDeep        bool
	arcPruneMinAge time.Duration
	arcFormat      string

	arcTrustEmptyScan string
)

// parseTrustEmptyScan maps --trust-empty-scan's value onto the per-backend
// vouches. The value REQUIRES naming the backend(s): a bare boolean would make
// one vouch cover both backends, so a real S3 wipe plus a silently blind local
// scan (wrong dir, unmounted path) would prune healthy local registrations in
// the same invocation (#1280 review).
func parseTrustEmptyScan(v string) (local, s3 bool, err error) {
	if v == "" {
		return false, false, nil
	}
	for _, part := range strings.Split(v, ",") {
		switch strings.TrimSpace(part) {
		case "local":
			local = true
		case "s3":
			s3 = true
		default:
			return false, false, fmt.Errorf("--trust-empty-scan: unknown backend %q (want local, s3, or local,s3)", part)
		}
	}
	return local, s3, nil
}

// reconcileDiffOptions builds the Diff inputs from the reconcile flags. Split
// from runArchiveReconcile so the flag→field wiring is unit-testable: the
// swap mutation (the local vouch driving the S3 field) compiles, reads
// plausibly, and no engine-level test can see it (#1282 review). It also
// rejects an inert vouch — one naming a backend this invocation does not
// scan — instead of silently ignoring the operator's assertion.
func reconcileDiffOptions(now time.Time) (archive.DiffOptions, error) {
	trustLocal, trustS3, err := parseTrustEmptyScan(arcTrustEmptyScan)
	if err != nil {
		return archive.DiffOptions{}, err
	}
	if trustLocal && arcDir == "" {
		return archive.DiffOptions{}, fmt.Errorf("--trust-empty-scan=local requires --archive-dir (the vouch names a scanned backend)")
	}
	if trustS3 && arcS3 == "" {
		return archive.DiffOptions{}, fmt.Errorf("--trust-empty-scan=s3 requires --archive-s3 (the vouch names a scanned backend)")
	}
	return archive.DiffOptions{
		ScannedLocal:    arcDir != "",
		ScannedS3:       arcS3 != "",
		Deep:            arcDeep,
		PruneMinAge:     arcPruneMinAge,
		Now:             now,
		TrustEmptyLocal: trustLocal,
		TrustEmptyS3:    trustS3,
	}, nil
}

func init() {
	archiveReconcileCmd.Flags().StringVar(&arcIndexDSN, "index-dsn", "", "DSN for the index MySQL database (required)")
	archiveReconcileCmd.Flags().StringVar(&arcDir, "archive-dir", "", "Local archive root to scan (the directory given to rotate --archive-dir)")
	archiveReconcileCmd.Flags().StringVar(&arcS3, "archive-s3", "", "S3 archive root to scan (e.g. s3://bucket/prefix/); uses the standard AWS credential chain")
	archiveReconcileCmd.Flags().StringVar(&arcRegion, "region", "", "AWS region for --archive-s3 (default: the bucket's own region, found on its own; else AWS_REGION or ~/.aws/config)")
	archiveReconcileCmd.Flags().BoolVar(&arcRepair, "repair", false, "Execute inserts/updates that bring archive_state in line with the scanned files")
	archiveReconcileCmd.Flags().BoolVar(&arcPrune, "prune", false, "Delete registry rows whose every referenced backend was scanned and holds no file (data files are never touched)")
	archiveReconcileCmd.Flags().BoolVar(&arcDeep, "deep", false, "Also verify row counts (reads Parquet footers; one metadata GET per S3 object)")
	archiveReconcileCmd.Flags().DurationVar(&arcPruneMinAge, "prune-min-age", time.Hour, "Never prune rows whose archived_at is younger than this (concurrent-rotate safety margin)")
	archiveReconcileCmd.Flags().StringVar(&arcTrustEmptyScan, "trust-empty-scan", "", "Name a backend (local, s3, or local,s3) whose ZERO-file scan is a legitimate total wipe rather than a mistyped path; allows pruning THAT backend's rows (e.g. after S3 lifecycle expiry of the whole prefix). Per-backend on purpose; never overrides the unscanned-backend rule")
	archiveReconcileCmd.Flags().StringVar(&arcFormat, "format", "text", "Output format: text or json")
	_ = archiveReconcileCmd.MarkFlagRequired("index-dsn")
	BindCommandEnv(archiveReconcileCmd)
	archiveCmd.AddCommand(archiveReconcileCmd)
}

// reconcileLockWait is how long `archive reconcile --repair/--prune` waits
// for a rotation of the same index to finish. A var so tests can shorten it.
var reconcileLockWait = 2 * time.Minute

// reconcileAfterLock runs right after a repair or prune takes the rotation
// lock: a seam for tests. Nil in production.
var reconcileAfterLock func()

func runArchiveReconcile(cmd *cobra.Command, args []string) error {
	if !cliutil.IsValidOutputFormat(arcFormat) {
		return fmt.Errorf("invalid --format %q; must be text or json", arcFormat)
	}
	if arcDir == "" && arcS3 == "" {
		return fmt.Errorf("nothing to scan: pass --archive-dir and/or --archive-s3")
	}
	// Validated BEFORE any scan: a typo in the vouch (or a vouch naming a
	// backend this invocation does not scan) must not cost a full S3 LIST
	// to discover.
	diffOpts, err := reconcileDiffOptions(time.Now().UTC())
	if err != nil {
		return err
	}
	ctx := cmd.Context()

	// A repair or a prune writes archive_state, which rotation reads to
	// decide what it may drop: it runs under the index's rotation lock, so
	// no rotation runs between this scan and these writes. Taken BEFORE the
	// scan: rows and files read while a rotation re-archived a partition
	// would describe two different files. The dry run stays lock-free, so a
	// cron monitor never waits on a rotation, nor makes one wait.
	var db *sql.DB
	var lock *rotation.Lock
	if arcRepair || arcPrune {
		cfg, err := mysql.ParseDSN(arcIndexDSN)
		if err != nil {
			return fmt.Errorf("invalid --index-dsn: %w", err)
		}
		if cfg.DBName == "" {
			return fmt.Errorf("--index-dsn must include a database name (e.g. user:pass@tcp(host:3306)/binlog_index)")
		}
		db, err = config.Connect(arcIndexDSN)
		if err != nil {
			return fmt.Errorf("connect index database: %w", err)
		}
		defer db.Close()
		lock, err = rotation.AcquireLock(ctx, db, cfg.DBName, reconcileLockWait)
		if err != nil {
			return err
		}
		defer lock.Release()
		if reconcileAfterLock != nil {
			reconcileAfterLock()
		}
	}

	var files []archive.ScannedFile
	if arcDir != "" {
		local, err := scanLocalArchive(arcDir)
		if err != nil {
			return fmt.Errorf("scan --archive-dir: %w", err)
		}
		files = append(files, local...)
	}
	if arcS3 != "" {
		remote, err := scanS3Archive(ctx, arcS3, arcRegion, arcDeep)
		if err != nil {
			return fmt.Errorf("scan --archive-s3: %w", err)
		}
		files = append(files, remote...)
	}

	if db == nil {
		db, err = config.Connect(arcIndexDSN)
		if err != nil {
			return fmt.Errorf("connect index database: %w", err)
		}
		defer db.Close()
	}

	// reconcile reads and writes archive_state columns this build knows about,
	// so it migrates THAT TABLE first — the same rule the read paths adopted
	// when query_text/query_hash were added (#699): a SELECT naming a column
	// the index has not been migrated to is a hard 1054, not a degraded read.
	// column_set (#1535) is the current instance: without this, `archive
	// reconcile` against an index whose rotation is older than this binary
	// fails outright, which is exactly the operator most likely to run it.
	//
	// EnsureArchiveStateSchema, NOT EnsureSchema: this command's dry run is
	// documented as a read-only cron drift monitor, and the full migration also
	// adds columns to binlog_events — the largest table in the deployment.
	// Instant on a current MySQL, a rebuild on an older one, and either way not
	// something a monitor should start on its own.
	if err := indexer.EnsureArchiveStateSchema(db); err != nil {
		return fmt.Errorf("migrate archive_state schema: %w", err)
	}

	rows, err := loadArchiveStateRows(ctx, db)
	if err != nil {
		return fmt.Errorf("load archive_state: %w", err)
	}

	report := archive.Diff(files, rows, diffOpts)

	// deepUnverified counts scanned pairs --deep was asked to verify but whose
	// picked row_count came back Invalid — the footer read failed on the
	// backend pickMeta prefers, so the row_count drift check silently skipped
	// them (#469). Computed at the decision layer (internal/archive) so it
	// catches local footer failures AND the dual-backend prefer-local case,
	// and never false-positives when the OTHER backend deep-verified the pair.
	// Surfaced in the report and, on the dry-run path, made to fail the cron
	// monitor.
	deepUnverified := report.DeepUnverified

	if arcRepair {
		report.Actions = addInsertContent(ctx, report.Actions, arcDeep, arcRegion)
	}
	// The lock sat idle through the scan, which on a large S3 archive takes
	// minutes: every write confirms it first.
	var held func(context.Context) error
	if lock != nil {
		held = lock.Check
	}
	executed, execErrs := executeReconcileActions(ctx, db, report.Actions, arcRepair, arcPrune, held)

	if err := writeReconcileReport(os.Stdout, arcFormat, &report, deepUnverified, executed, execErrs, arcRepair, arcPrune); err != nil {
		return fmt.Errorf("write report: %w", err)
	}
	for _, err := range execErrs {
		if errors.Is(err, rotation.ErrLockLost) {
			return fmt.Errorf("stopped after %d action(s): %w", executed, err)
		}
	}
	if len(execErrs) > 0 {
		return fmt.Errorf("%d reconcile action(s) failed", len(execErrs))
	}
	if !arcRepair && !arcPrune {
		// Dry-run: non-zero exit on any drift (the cron monitor contract),
		// including objects --deep was asked to verify but couldn't (#469).
		return reconcileDryRunErr(&report, deepUnverified)
	}
	// Execute mode: same #469 contract, distinct drift rule (unaddressed
	// drift, not all drift). The shared helper guarantees deepUnverified is
	// checked on BOTH the dry-run and execute paths — never dropped on one.
	return reconcileExecuteErr(&report, deepUnverified, arcRepair, arcPrune)
}

// scanLocalArchive walks root for Hive-layout parquet files. Footer row
// counts are always read locally — a local footer read is cheap and makes
// repaired rows feed status totals correctly. A failed local footer read
// leaves RowCount Invalid (logged); under --deep that is surfaced by the
// decision-layer deep-unverified count (archive.Diff → Report.DeepUnverified),
// the same path that covers an unreadable S3 footer — see scanS3Archive.
func scanLocalArchive(root string) ([]archive.ScannedFile, error) {
	var out []archive.ScannedFile
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if path == root {
				return walkErr
			}
			slog.Warn("reconcile: skipping unreadable entry", "path", path, "error", walkErr)
			return nil
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".parquet") {
			return nil
		}
		id, part := archive.ParseArchivePath(path)
		if id == "" {
			slog.Debug("reconcile: parquet outside the archive layout, ignoring", "path", path)
			return nil
		}
		info, err := d.Info()
		if err != nil {
			slog.Warn("reconcile: cannot stat file, skipping", "path", path, "error", err)
			return nil
		}
		f := archive.ScannedFile{
			PartitionName: part, BintrailID: id, Backend: archive.BackendLocal,
			LocalPath: path, SizeBytes: info.Size(), LastModified: info.ModTime().UTC(),
		}
		if n, cols, err := localParquetFooter(path, info.Size()); err == nil {
			f.RowCount = sql.NullInt64{Int64: n, Valid: true}
			f.ColumnSet = cols
		} else {
			slog.Warn("reconcile: cannot read parquet footer, row_count and column set left unset", "path", path, "error", err)
		}
		out = append(out, f)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// localParquetFooter reads the row count AND the column set from one local
// footer. One function, one open: the column set is the #1535 backfill, and
// reading it in a second pass would double the file opens a repair costs on an
// archive with thousands of partitions.
func localParquetFooter(path string, size int64) (int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	pf, err := parquet.OpenFile(f, size)
	if err != nil {
		return 0, "", err
	}
	var names []string
	for _, fld := range pf.Schema().Fields() {
		names = append(names, fld.Name())
	}
	return pf.NumRows(), archive.ColumnSetOf(names), nil
}

// s3ClientForBucket is the client for one bucket that archive reconcile and
// restore-index read through: the bucket's own region unless region (their
// --region flag) is given (#2698). A variable so tests see which client a
// command built without a network.
var s3ClientForBucket = storage.NewS3ClientForBucket

// scanS3Archive lists the prefix for Hive-layout parquet objects. Size and
// LastModified come free with the listing; row counts cost one metadata
// read per object and are only fetched under --deep.
//
// A failed --deep footer read leaves RowCount Invalid (logged) — it is NOT
// counted here. The deep-unverified accounting lives at the decision layer
// (archive.Diff → Report.DeepUnverified), keyed on the PICKED row_count, so
// it catches local footer failures and the dual-backend prefer-local case
// too, and never over-counts an object the OTHER backend deep-verified (#469).
func scanS3Archive(ctx context.Context, s3URL, region string, deep bool) ([]archive.ScannedFile, error) {
	bucket, prefix, err := storage.ParseS3URL(s3URL)
	if err != nil {
		return nil, err
	}
	// The bucket's own client (#2698): it signs for the bucket's region
	// unless --region was given, so a bucket in another region than the
	// environment's is listed instead of answering 301.
	client, err := s3ClientForBucket(ctx, bucket, region)
	if err != nil {
		return nil, err
	}

	// ONE DuckDB session serves every --deep footer probe of the scan (#807):
	// extension install and credential-chain resolution happen once, not per
	// object (a year of hourly archives = thousands of sessions and IMDS
	// round-trips otherwise), and the chain secret pins the listing's resolved
	// region (#511) so probes on a cross-region bucket don't 301 every object
	// into DeepUnverified. A failed open degrades exactly like a failed probe:
	// row counts stay unset (warned) and the decision layer counts each object
	// deep-unverified (#469) — the scan itself still completes.
	//
	// The chain secret resolves credentials at CREATE time, not per request
	// (duckdbutil.EnableS3CredentialChain's docs explicitly warn against
	// reusing it on a long-lived session under expiring roles). A large scan
	// (thousands of hourly objects, 15-45min) can outlive an IMDS/STS role's
	// credential lifetime, so the secret is re-issued periodically
	// (s3FooterSecretRefreshInterval) instead of being frozen for the whole
	// session — otherwise every remaining probe would 403 once the original
	// credentials expire, degrading into the exact DeepUnverified symptom
	// #807 was filed to fix.
	footerRegion := client.Options().Region // the listing's, so footers sign the same way
	var footerDB *sql.DB
	var secretIssuedAt time.Time
	if deep {
		fdb, err := openS3FooterSession(ctx, footerRegion)
		if err != nil {
			slog.Warn("reconcile: cannot open DuckDB session for --deep footer reads; row counts left unset", "error", err)
		} else {
			footerDB = fdb
			secretIssuedAt = time.Now()
			defer footerDB.Close()
		}
	}

	var out []archive.ScannedFile
	var token *string
	for {
		page, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket: &bucket, Prefix: &prefix, ContinuationToken: token,
		})
		if err != nil {
			return nil, fmt.Errorf("list s3://%s/%s: %w", bucket, prefix, err)
		}
		for _, obj := range page.Contents {
			if obj.Key == nil || !strings.HasSuffix(*obj.Key, ".parquet") {
				continue
			}
			id, part := archive.ParseArchivePath(*obj.Key)
			if id == "" {
				slog.Debug("reconcile: s3 parquet outside the archive layout, ignoring", "key", *obj.Key)
				continue
			}
			f := archive.ScannedFile{
				PartitionName: part, BintrailID: id, Backend: archive.BackendS3,
				S3Bucket: bucket, S3Key: *obj.Key,
			}
			if obj.Size != nil {
				f.SizeBytes = *obj.Size
			}
			if obj.LastModified != nil {
				f.LastModified = obj.LastModified.UTC()
			}
			if deep && footerDB != nil {
				if dueForS3SecretRefresh(secretIssuedAt, time.Now(), s3FooterSecretRefreshInterval) {
					if err := duckdbutil.EnableS3CredentialChainRegion(ctx, footerDB, footerRegion); err != nil {
						return nil, err
					}
					secretIssuedAt = time.Now()
				}
				if n, cols, err := duckdbParquetFooter(ctx, footerDB, "s3://"+bucket+"/"+*obj.Key); err == nil {
					f.RowCount = sql.NullInt64{Int64: n, Valid: true}
					f.ColumnSet = cols
				} else {
					slog.Warn("reconcile: cannot read s3 parquet footer, row_count left unset",
						"key", *obj.Key, "error", err)
				}
			}
			out = append(out, f)
		}
		if page.IsTruncated == nil || !*page.IsTruncated {
			break
		}
		token = page.NextContinuationToken
	}
	return out, nil
}

// s3FooterSecretRefreshInterval bounds how long the shared --deep session's
// AWS credential-chain secret is trusted before being re-issued. Chosen well
// under the shortest common STS/IMDS credential lifetime (IMDS role
// credentials ~6h, default STS session minimum 15min) so a rotation mid-scan
// is caught before the original credentials expire — assuming the chain was
// resolved from a session with at least that much life left when the scan
// started; a knob, not a hard guarantee for every possible role config.
var s3FooterSecretRefreshInterval = 10 * time.Minute

// dueForS3SecretRefresh reports whether the shared footer session's
// credential-chain secret, last (re)issued at last, is due for re-issuing at
// now given interval. Split out from the scan loop so the threshold logic is
// testable without a live DuckDB/AWS session.
func dueForS3SecretRefresh(last, now time.Time, interval time.Duration) bool {
	return !now.Before(last.Add(interval))
}

// openS3FooterSession opens the DuckDB session shared by all --deep S3 footer
// probes of one scan: httpfs loaded and the credential-chain secret created
// with the scan's region pinned (duckdbutil.EnableS3CredentialChainRegion,
// #511 — the chain otherwise resolves region from the AWS SDK config, not the
// bucket, and a mismatch 301s every probe). The scan loop re-issues the same
// secret periodically (dueForS3SecretRefresh) as credentials age.
func openS3FooterSession(ctx context.Context, region string) (*sql.DB, error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, fmt.Errorf("open duckdb: %w", err)
	}
	// Probes run sequentially; a single connection guarantees each one sees
	// the loaded extension and the secret regardless of pool scoping.
	db.SetMaxOpenConns(1)
	if err := duckdbutil.LoadHTTPFS(ctx, db); err != nil {
		db.Close()
		return nil, fmt.Errorf("load httpfs extension: %w", err)
	}
	if err := duckdbutil.EnableS3CredentialChainRegion(ctx, db, region); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// duckdbParquetFooter reads num_rows and the column set from a Parquet footer
// on the given session (the ReadParquetMetadataAny pattern in
// internal/baseline). path is an s3:// URI on the reconcile path; local paths
// work too (tests).
//
// Two statements, one remote footer: DuckDB caches the metadata it just read
// for parquet_file_metadata, and parquet_schema over the same path answers
// from it. Splitting them keeps each SELECT single-column, which is what the
// scan-into-one-value shape here needs.
//
// parquet_schema returns the FULL schema tree, whose root is the message itself
// and carries a child count; a LEAF carries NULL there, not 0 (verified against
// the pinned DuckDB — filtering on `= 0` selects nothing at all and would
// record every archive as having no columns). The archive layout is flat, so
// "leaf" and "column" are the same set here.
func duckdbParquetFooter(ctx context.Context, db *sql.DB, path string) (int64, string, error) {
	safe := strings.ReplaceAll(path, "'", "''")
	var n int64
	if err := db.QueryRowContext(ctx,
		fmt.Sprintf("SELECT num_rows FROM parquet_file_metadata('%s')", safe)).Scan(&n); err != nil {
		return 0, "", err
	}
	rows, err := db.QueryContext(ctx,
		fmt.Sprintf("SELECT name FROM parquet_schema('%s') WHERE num_children IS NULL", safe))
	if err != nil {
		return 0, "", err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return 0, "", err
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return 0, "", err
	}
	return n, archive.ColumnSetOf(names), nil
}

func loadArchiveStateRows(ctx context.Context, db *sql.DB) ([]archive.StateRow, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT partition_name, bintrail_id, local_path, file_size_bytes,
		       row_count, s3_bucket, s3_key, s3_uploaded_at, column_set, archived_at
		FROM archive_state
		WHERE bintrail_id IS NOT NULL`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []archive.StateRow
	for rows.Next() {
		var r archive.StateRow
		if err := rows.Scan(&r.PartitionName, &r.BintrailID, &r.LocalPath, &r.FileSizeBytes,
			&r.RowCount, &r.S3Bucket, &r.S3Key, &r.S3UploadedAt, &r.ColumnSet, &r.ArchivedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// reconcileColumns is the allowlist of archive_state columns an action may
// write — the FieldChange column names come from internal/archive, never
// from user input, but the allowlist makes that contract explicit.
var reconcileColumns = map[string]bool{
	"local_path": true, "file_size_bytes": true, "row_count": true,
	"s3_bucket": true, "s3_key": true, "s3_uploaded_at": true,
	"column_set": true,
	// Written on INSERT only, by addInsertContent (#2152). The newest-change
	// columns (max_event_id, max_binlog_file, max_start_pos) are deliberately
	// NOT here: see addInsertContent.
	"min_event_ts": true, "max_event_ts": true,
}

// addInsertContent reads each file a --repair is about to REGISTER and adds
// its content time range (min_event_ts / max_event_ts), as rotation records
// it: a first-partition archive holds rows older than its hour, and a time
// range read from the file is what lets a fetch reach them (#1037).
//
// It does NOT record the file's newest change (#2152), although rotation
// does. A snapshot update skips an archive whose newest change is before the
// cut it last searched through, because that search already saw it. A row
// that went missing from archive_state was seen by no search, so recording a
// position below the later cuts would hide it from every update for good.
// Left unrecorded, with archived_at = now, it is read by every update of a
// snapshot taken before it was registered, or less than an hour after
// (query's archiveWrittenMargin): the next update of each older snapshot, and
// of any snapshot under an hour newer.
//
// Inserts only. A row that already exists keeps what it has: filling it would
// report every archive written before as drift and fail the dry run
// documented as a cron drift monitor. A local file is always read, as its
// footer already is; an S3 object only under --deep, the flag that allows S3
// reads. A file that cannot be read is registered as before, with a warning.
func addInsertContent(ctx context.Context, actions []archive.Action, deep bool, region string) []archive.Action {
	var s3db *sql.DB
	defer func() {
		if s3db != nil {
			s3db.Close()
		}
	}()
	for i, a := range actions {
		if a.Kind != archive.ActionInsert {
			continue
		}
		var local, bucket, key string
		for _, c := range a.Changes {
			v, _ := c.Value.(string)
			switch c.Column {
			case "local_path":
				local = v
			case "s3_bucket":
				bucket = v
			case "s3_key":
				key = v
			}
		}
		var content archive.Content
		var err error
		switch {
		case local != "":
			content, err = archive.ReadContent(ctx, local)
		case deep && bucket != "" && key != "":
			if s3db == nil {
				if s3db, err = openS3FooterSession(ctx, region); err != nil {
					s3db = nil
					slog.Warn("reconcile: cannot open DuckDB session to read the archives it registers; their time range is left unrecorded", "error", err)
					return actions
				}
			}
			content, err = archive.ReadContentWith(ctx, s3db, "s3://"+bucket+"/"+key)
		default:
			continue
		}
		if err != nil {
			slog.Warn("reconcile: cannot read the archive it registers; its time range is left unrecorded",
				"partition", a.PartitionName, "error", err)
			continue
		}
		if !content.MinEventTS.IsZero() {
			a.Changes = append(a.Changes, archive.FieldChange{Column: "min_event_ts", Value: content.MinEventTS})
		}
		if !content.MaxEventTS.IsZero() {
			a.Changes = append(a.Changes, archive.FieldChange{Column: "max_event_ts", Value: content.MaxEventTS})
		}
		actions[i] = a
	}
	return actions
}

// executeReconcileActions applies insert/update actions under --repair and
// prune actions under --prune. Returns the number executed and any errors
// (one entry per failed action; execution continues past failures so a
// single bad row doesn't abort a large repair).
//
// held, when not nil, confirms the rotation lock before each write; a lock
// that is gone ends the run there, with that error last in the list, since
// a rotation may be changing the rows the remaining actions were computed
// from.
func executeReconcileActions(ctx context.Context, db *sql.DB, actions []archive.Action, repair, prune bool, held func(context.Context) error) (int, []error) {
	executed := 0
	var errs []error
	confirm := func() bool {
		if held == nil {
			return true
		}
		if err := held(ctx); err != nil {
			errs = append(errs, err)
			return false
		}
		return true
	}
	for _, a := range actions {
		switch a.Kind {
		case archive.ActionInsert, archive.ActionUpdate, archive.ActionArchiveShort:
			if len(a.Changes) == 0 {
				continue // an archive-short with nothing read to record
			}
			if !repair {
				continue
			}
			if !confirm() {
				return executed, errs
			}
			if err := applyUpsert(ctx, db, a); err != nil {
				errs = append(errs, fmt.Errorf("%s %s/%s: %w", a.Kind, a.PartitionName, a.BintrailID, err))
				continue
			}
			executed++
		case archive.ActionPrune:
			if !prune {
				continue
			}
			if !confirm() {
				return executed, errs
			}
			if _, err := db.ExecContext(ctx,
				`DELETE FROM archive_state WHERE partition_name = ? AND bintrail_id = ?`,
				a.PartitionName, a.BintrailID); err != nil {
				errs = append(errs, fmt.Errorf("prune %s/%s: %w", a.PartitionName, a.BintrailID, err))
				continue
			}
			executed++
		}
	}
	return executed, errs
}

// applyUpsert writes one action's field changes. Inserts and updates share
// the INSERT … ON DUPLICATE KEY UPDATE shape (rotate's upsert model) so a
// concurrent rotate inserting the same key never races us into a duplicate
// error; only the action's own columns are written (backend-scoped).
func applyUpsert(ctx context.Context, db *sql.DB, a archive.Action) error {
	cols := []string{"partition_name", "bintrail_id"}
	vals := []any{a.PartitionName, a.BintrailID}
	var updates, guard []string
	var guardArgs []any
	for _, c := range a.Changes {
		if !reconcileColumns[c.Column] {
			return fmt.Errorf("column %q is not reconcile-writable", c.Column)
		}
		cols = append(cols, c.Column)
		vals = append(vals, c.Value)
		if c.Column == "s3_uploaded_at" && c.Value != nil && a.StampGuarded {
			// The stamp holds only if the row still records the file
			// size Diff read (archive.Action.StampGuarded). FIRST in the
			// list: assignments run left to right and file_size_bytes may
			// be rewritten by this same statement.
			guard = append(guard, "s3_uploaded_at = IF(file_size_bytes <=> ?, VALUES(s3_uploaded_at), s3_uploaded_at)")
			var size any
			if a.StampGuardSize.Valid {
				size = a.StampGuardSize.Int64
			}
			guardArgs = append(guardArgs, size)
			continue
		}
		updates = append(updates, fmt.Sprintf("%s = VALUES(%s)", c.Column, c.Column))
	}
	q := fmt.Sprintf(
		"INSERT INTO archive_state (%s) VALUES (%s) ON DUPLICATE KEY UPDATE %s",
		strings.Join(cols, ", "),
		strings.TrimSuffix(strings.Repeat("?, ", len(cols)), ", "),
		strings.Join(append(guard, updates...), ", "),
	)
	_, err := db.ExecContext(ctx, q, append(vals, guardArgs...)...)
	return err
}

// reconcileDryRunErr is the dry-run cron-monitor exit decision: non-zero on
// any archive_state drift (report.Err()) OR on any scanned pair that --deep
// was asked to verify but whose picked row_count came back Invalid (#469).
// report.Err() itself stays unchanged — the deep-unverified count is a
// distinct signal (Report.DeepUnverified) that can't ride the pure diff
// actions, since a silently-skipped row_count check produces no action.
func reconcileDryRunErr(rep *archive.Report, deepUnverified int) error {
	if err := rep.Err(); err != nil {
		return err
	}
	if deepUnverified > 0 {
		return fmt.Errorf("%d file(s) could not be deep-verified (Parquet footer probe failed)", deepUnverified)
	}
	return nil
}

// reconcileExecuteErr is the execute-mode (--repair/--prune) exit decision,
// the sibling of reconcileDryRunErr. Exit 0 ⟺ no UNADDRESSED drift remains:
// EVERY action this invocation's flags didn't execute counts — --prune
// without --repair must not silently mask insert/update drift the dry-run
// would have flagged (and vice versa). The deepUnverified guard mirrors the
// dry-run path (#469): --deep/--repair/--prune are independent flags, so
// `reconcile --deep --repair` is exercisable, and --repair cannot fix a
// footer it cannot read — a failed deep probe is unaddressed drift that must
// fail the exit code, or a scheduled --deep --repair auto-remediation keyed
// on the exit code reintroduces the green-run-hides-unverifiable-files bug.
// (The drift rule differs from the dry-run's rep.Err(): dry-run fails on ALL
// drift, execute only on what its flags left unaddressed — so this stays a
// sibling, not a single shared helper.)
func reconcileExecuteErr(rep *archive.Report, deepUnverified int, repair, prune bool) error {
	pendingRepairs, pendingPrunes := 0, 0
	if !repair {
		pendingRepairs = rep.Inserts + rep.Updates
	}
	if !prune {
		pendingPrunes = rep.Prunes
	}
	// An archive-short is never addressed: --repair records what the object
	// holds, after which every later run is in sync, so this run's exit code
	// is the one signal a cron sees of rows that are in no archive. A
	// stamp-withheld is not addressed either, until the upload happens.
	if pendingRepairs+pendingPrunes+rep.SkippedUnverified+rep.SkippedRecent+rep.StampWithheld+rep.ArchiveShort > 0 {
		return fmt.Errorf("drift remains: %d insert/update(s) (need --repair), %d prune candidate(s) (need --prune), %d unverified, %d too recent, %d upload(s) not of this file, %d archive(s) whose S3 object is not the file the row describes (see the report: it is the only record once --repair has run)",
			pendingRepairs, pendingPrunes, rep.SkippedUnverified, rep.SkippedRecent, rep.StampWithheld, rep.ArchiveShort)
	}
	if deepUnverified > 0 {
		return fmt.Errorf("%d file(s) could not be deep-verified (Parquet footer probe failed)", deepUnverified)
	}
	return nil
}

// reconcileReportJSON is the --format json shape.
type reconcileReportJSON struct {
	Actions        []reconcileActionJSON `json:"actions"`
	Inserts        int                   `json:"inserts"`
	Updates        int                   `json:"updates"`
	Prunes         int                   `json:"prune_candidates"`
	Skipped        int                   `json:"skipped"`
	StampWithheld  int                   `json:"stamp_withheld"`
	ArchiveShort   int                   `json:"archive_short"`
	DeepUnverified int                   `json:"deep_unverified"`
	InSync         int                   `json:"in_sync"`
	Executed       int                   `json:"executed"`
	Errors         []string              `json:"errors,omitempty"`
}

type reconcileActionJSON struct {
	Kind       string `json:"kind"`
	Partition  string `json:"partition"`
	BintrailID string `json:"bintrail_id"`
	Reason     string `json:"reason,omitempty"`
	// Changes are the column writes the action carries (executed under
	// --repair), so a consumer keeps what an archive-short recorded.
	Changes map[string]any `json:"changes,omitempty"`
}

func writeReconcileReport(w io.Writer, format string, rep *archive.Report, deepUnverified, executed int, execErrs []error, repair, prune bool) error {
	if format == "json" {
		j := reconcileReportJSON{
			Inserts: rep.Inserts, Updates: rep.Updates, Prunes: rep.Prunes,
			Skipped: rep.SkippedUnverified + rep.SkippedRecent, DeepUnverified: deepUnverified,
			StampWithheld: rep.StampWithheld, ArchiveShort: rep.ArchiveShort,
			InSync: rep.InSync, Executed: executed,
		}
		for _, a := range rep.Actions {
			ja := reconcileActionJSON{
				Kind: string(a.Kind), Partition: a.PartitionName, BintrailID: a.BintrailID, Reason: a.Reason,
			}
			if len(a.Changes) > 0 {
				ja.Changes = make(map[string]any, len(a.Changes))
				for _, c := range a.Changes {
					ja.Changes[c.Column] = c.Value
				}
			}
			j.Actions = append(j.Actions, ja)
		}
		for _, e := range execErrs {
			j.Errors = append(j.Errors, e.Error())
		}
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(j)
	}

	mode := "dry-run"
	if repair || prune {
		mode = "execute"
	}
	fmt.Fprintf(w, "archive reconcile (%s): %d in sync, %d to insert, %d to update, %d prune candidate(s), %d skipped",
		mode, rep.InSync, rep.Inserts, rep.Updates, rep.Prunes, rep.SkippedUnverified+rep.SkippedRecent)
	// Named only when present, so the line every existing report prints is
	// unchanged.
	if rep.StampWithheld > 0 {
		fmt.Fprintf(w, ", %d S3 object(s) not the upload of their file", rep.StampWithheld)
	}
	if rep.ArchiveShort > 0 {
		fmt.Fprintf(w, ", %d archive(s) whose S3 object is not the file the row describes", rep.ArchiveShort)
	}
	fmt.Fprintln(w)
	for _, a := range rep.Actions {
		fmt.Fprintf(w, "  [%s] %s / %s: %s\n", a.Kind, a.PartitionName, a.BintrailID, a.Reason)
	}
	if deepUnverified > 0 {
		fmt.Fprintf(w, "WARNING: %d file(s) could not be deep-verified (Parquet footer probe failed)\n", deepUnverified)
	}
	if repair || prune {
		fmt.Fprintf(w, "executed: %d action(s)\n", executed)
	}
	for _, e := range execErrs {
		fmt.Fprintf(w, "ERROR: %v\n", e)
	}
	return nil
}
