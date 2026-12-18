package cliapp

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	mysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/duckdbext"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/rotation"
)

var doctorCmd = &cobra.Command{
	Use:   "doctor",
	Short: "Diagnose source MySQL prerequisites and emit copy-pasteable remediation",
	Long: `Runs preflight checks against the source MySQL server and (optionally)
the index database. Reports each check as PASS, FAIL, WARN, or SKIP with
copy-pasteable remediation SQL when a check fails.

Run this before 'bintrail up', 'bintrail stream', 'bintrail index', or
'bintrail agent' to catch the common onboarding gotchas (wrong binlog_format,
missing GRANTs, missing log_bin) before they cost you a debugging cycle.

Exit code is 0 only when every required check passes. Warnings do not affect
the exit code so 'doctor' is safe to run in CI as a smoke test. Optional
improvements (marked "~ ... [optional]", "optional": true in JSON, still
status "warn") are counted apart from warnings and never affect it either.

Examples:

  bintrail doctor --source-dsn "user:pass@tcp(source:3306)/"
  bintrail doctor --source-dsn "$SRC" --index-dsn "$IDX" --schemas mydb
  bintrail doctor --source-dsn "$SRC" --proxysql-admin "admin:admin@tcp(127.0.0.1:6032)/"
  bintrail doctor --source-dsn "$SRC" --archive-s3 s3://my-bucket/archives/
  bintrail doctor --source-dsn "$SRC" --baseline-s3 s3://my-bucket/backups/ --snapshot-every 6h`,
	RunE: runDoctor,
}

var (
	docSourceDSN     string
	docIndexDSN      string
	docSchemas       string
	docFormat        string
	docRetain        string
	docProxySQLAdmin string
	docArchiveS3     string
	docArchiveS3Reg  string
	docBaselineS3    string
	docBaselineS3Reg string
	docSnapshotEvery string
	docStagingDir    string
)

func init() {
	doctorCmd.Flags().StringVar(&docSourceDSN, "source-dsn", "", "DSN for the source MySQL server (required)")
	doctorCmd.Flags().StringVar(&docIndexDSN, "index-dsn", "", "DSN for the index MySQL database (optional; verifies write access when provided)")
	doctorCmd.Flags().StringVar(&docSchemas, "schemas", "", "Comma-separated schemas to check (default: all user schemas)")
	doctorCmd.Flags().StringVar(&docFormat, "format", "text", "Output format: text or json")
	doctorCmd.Flags().StringVar(&docRetain, "retain", indexer.DefaultRotateRetain, "Retention window assumed by the index capacity projection and the --archive-s3 Object Lock retention comparison (Nd/Nh; \"off\" if you don't rotate)")
	doctorCmd.Flags().StringVar(&docProxySQLAdmin, "proxysql-admin", "", "ProxySQL admin DSN, e.g. admin:pass@tcp(127.0.0.1:6032)/ (optional; verifies the DBTrail time-travel routing rules are live; advisory WARN only)")
	doctorCmd.Flags().StringVar(&docArchiveS3, "archive-s3", "", "S3 archive destination, e.g. s3://bucket/prefix (optional; reports the bucket's Object Lock ransomware posture; advisory WARN only)")
	doctorCmd.Flags().StringVar(&docArchiveS3Reg, "archive-s3-region", "", "AWS region for --archive-s3 (optional; default: the bucket's own region, found automatically; AWS_REGION or ~/.aws/config with a custom S3 endpoint)")
	doctorCmd.Flags().StringVar(&docBaselineS3, "baseline-s3", "", "S3 snapshot destination, e.g. s3://bucket/backups (optional; reports whether a rule in the bucket expires old snapshots; advisory WARN only, needs s3:GetBucketLifecycleConfiguration)")
	doctorCmd.Flags().StringVar(&docBaselineS3Reg, "baseline-s3-region", "", "AWS region for --baseline-s3 (optional; default: the bucket's own region, found automatically; AWS_REGION or ~/.aws/config with a custom S3 endpoint)")
	doctorCmd.Flags().StringVar(&docSnapshotEvery, "snapshot-every", "", "How often snapshots are taken, e.g. 6h or 1d (optional; with --baseline-s3, warns when the bucket rule expires snapshots sooner than that)")
	doctorCmd.Flags().StringVar(&docStagingDir, "staging-dir", "", "Working folder of full reads, on this machine (optional; compares its free space with the size of the tables --schemas selects; advisory WARN only)")
	_ = doctorCmd.MarkFlagRequired("source-dsn")
	bindCommandEnv(doctorCmd)
	rootCmd.AddCommand(doctorCmd)
}

// doctorOut is where the command writes its report; a test replaces it.
var doctorOut io.Writer = os.Stdout

func runDoctor(cmd *cobra.Command, args []string) error {
	if !cliutil.IsValidOutputFormat(docFormat) {
		return fmt.Errorf("invalid --format %q; must be text or json", docFormat)
	}
	retain, err := parseDocRetain(docRetain)
	if err != nil {
		return err
	}
	// With no --retain of their own, the projection must assume the window the
	// index ACTUALLY rotates on, which each index records when it is created
	// (#1709) — not this flag's default. Asking the index costs one row and
	// keeps the number on screen from describing a window nothing uses.
	note := ""
	var paused *rotation.Guard
	if !cmd.Flags().Changed("retain") && docIndexDSN != "" {
		retain, note, paused = assumedRetain(cmd.Context(), docIndexDSN, retain)
	}
	every, err := parseDocSnapshotEvery(docSnapshotEvery)
	if err != nil {
		return err
	}
	return runDoctorTo(cmd.Context(), doctorOut, docFormat, docSourceDSN, docIndexDSN, docSchemas, retain, note, paused, docProxySQLAdmin, docArchiveS3, docArchiveS3Reg,
		doctorOptInChecks(docBaselineS3, docBaselineS3Reg, every, docStagingDir, docSourceDSN, docSchemas)...)
}

// doctorOptInChecks are the checks `bintrail doctor` adds after the built-in
// ones, in the order they print: the snapshot expiry check when
// --baseline-s3 is given, then the full-read disk check, which is always
// there (one skipped line without --staging-dir), then the line about
// DuckDB's spatial extension file on this machine (#3683).
func doctorOptInChecks(baselineS3, baselineRegion string, every time.Duration, stagingDir, sourceDSN, schemasCSV string) []func(context.Context) doctor.CheckResult {
	return append(snapshotExpiryChecks(baselineS3, baselineRegion, every), fullReadDiskCheck(stagingDir, sourceDSN, schemasCSV), spatialExtensionCheck)
}

// spatialExtensionCheck is informational (#3683): PASS when the file is
// there, SKIP otherwise, never a warning. It is added here and not in
// doctor.Build, which also feeds `bintrail up` and the web interface, for the
// same reason as the disk check: it describes the machine doctor runs on.
func spatialExtensionCheck(context.Context) doctor.CheckResult {
	return doctor.CheckSpatialExtension(duckdbext.Probe("spatial"))
}

// fullReadDiskCheck is the disk a full read needs (#2259; advisory, never
// affects the exit code): the free space of --staging-dir beside the tables
// --schemas selects, or with no folder one skipped line that says where the
// check runs. It is added here and not in doctor.Build, which also feeds
// `bintrail up` and the web interface: there the line would point at itself.
func fullReadDiskCheck(stagingDir, sourceDSN, schemasCSV string) func(context.Context) doctor.CheckResult {
	return func(ctx context.Context) doctor.CheckResult {
		return doctor.CheckFullReadDisk(ctx, stagingDir, sourceDSN, cliutil.ParseSchemaList(schemasCSV))
	}
}

// parseDocSnapshotEvery reads --snapshot-every; empty means the schedule was
// not given, and the expiry check then compares no age against it.
func parseDocSnapshotEvery(s string) (time.Duration, error) {
	if s == "" {
		return 0, nil
	}
	every, err := cliutil.ParseInterval(s)
	if err != nil {
		return 0, fmt.Errorf("--snapshot-every: %w", err)
	}
	if every <= 0 {
		return 0, fmt.Errorf("--snapshot-every: %q is not a positive interval", s)
	}
	return every, nil
}

// snapshotExpiryChecks is the snapshot expiry check (#1680; advisory, never
// affects the exit code) when --baseline-s3 names a destination, and nothing
// without it: snapshots kept in a local folder have no bucket rule to read.
func snapshotExpiryChecks(baselineS3, region string, every time.Duration) []func(context.Context) doctor.CheckResult {
	if baselineS3 == "" {
		return nil
	}
	return []func(context.Context) doctor.CheckResult{func(ctx context.Context) doctor.CheckResult {
		return doctor.CheckSnapshotExpiry(ctx, baselineS3, region, every)
	}}
}

// parseDocRetain maps doctor's --retain value to the capacity projection's
// window: "off", "0", and "" mean no rotation (0 — the check reports
// unbounded growth); anything else must parse as Nd/Nh.
func parseDocRetain(s string) (time.Duration, error) {
	switch s {
	case "off", "0", "":
		return 0, nil
	}
	retain, err := cliutil.ParseRetain(s)
	if err != nil {
		return 0, fmt.Errorf("--retain: %w (or \"off\" if you don't rotate)", err)
	}
	return retain, nil
}

// runDoctorTo is the testable core of the doctor command. It runs every check
// against sourceDSN (and optionally indexDSN), renders the report to w using
// format ("text" or "json"), and returns a non-nil error iff any required
// check failed. indexRetain is the rotation window the capacity projection
// assumes (0 = no rotation). proxysqlAdminDSN, when non-empty, appends the
// opt-in ProxySQL routing-rules check (#820; advisory, never affects the exit
// code). Callers wanting to route output (e.g. `bintrail
// up` sending preflight output to stderr to keep stdout clean for streaming)
// pass their own writer here instead of going through the cobra entry point.
// more are further opt-in checks, run in order after the Object Lock one.
func runDoctorTo(parent context.Context, w io.Writer, format, sourceDSN, indexDSN, schemasCSV string, indexRetain time.Duration, retainNote string, paused *rotation.Guard, proxysqlAdminDSN, archiveS3, archiveS3Region string, more ...func(context.Context) doctor.CheckResult) error {
	opts := []doctor.BuildOption{doctor.WithRetainNote(retainNote)}
	if paused != nil && paused.Blocked {
		opts = append(opts, doctor.WithDropsPaused(paused.Oldest))
	}
	report := doctor.Build(parent, sourceDSN, indexDSN, schemasCSV, indexRetain, opts...)
	if proxysqlAdminDSN != "" {
		report.Add(doctor.CheckProxySQLRules(parent, proxysqlAdminDSN))
	}
	if archiveS3 != "" {
		report.Add(doctor.CheckArchiveObjectLock(parent, archiveS3, archiveS3Region, indexRetain))
	}
	for _, check := range more {
		report.Add(check(parent))
	}
	appendExtDoctorChecks(parent, report, sourceDSN, indexDSN)
	if err := report.Write(w, format); err != nil {
		return fmt.Errorf("write report: %w", err)
	}
	return report.Err()
}

// extDoctorBudget bounds all registered extension checks together, matching
// doctor.Build's internal 30-second budget for the built-in checks — a
// hanging registered check must not stall the report indefinitely.
const extDoctorBudget = 30 * time.Second

// appendExtDoctorChecks appends the checks contributed by registered
// extension check functions (ext.RegisterDoctorCheck) to report. No-op in
// the stock binary, where nothing is registered. Both preflight surfaces —
// `bintrail doctor` (runDoctorTo) and `bintrail up` phase 1 — call it, so a
// registered check appears wherever the built-in checks do, with the same
// FAIL-blocks-boot semantics.
//
// The registered checks run under a 30s timeout (extDoctorBudget), and a
// panicking check function is converted into a FAIL entry on the report —
// the already-computed built-in checks must still render either way.
func appendExtDoctorChecks(ctx context.Context, report *doctor.Report, sourceDSN, indexDSN string) {
	ctx, cancel := context.WithTimeout(ctx, extDoctorBudget)
	defer cancel()
	checks, panicked := runExtDoctorChecks(ctx, sourceDSN, indexDSN)
	for _, c := range checks {
		report.Add(extCheckResult(c))
	}
	if panicked != nil {
		report.Add(doctor.CheckResult{
			Name:   doctor.ExtensionPanicCheckName,
			Status: doctor.StatusFail,
			Detail: fmt.Sprintf("registered check panicked: %v", panicked),
		})
	}
}

// runExtDoctorChecks runs the registered extension check functions,
// converting a panic into a returned value instead of letting it unwind
// through the caller's report rendering. On panic the returned checks slice
// is nil (the in-flight concatenation is lost); the report keeps its
// built-in checks either way and gains a FAIL entry naming the battery.
func runExtDoctorChecks(ctx context.Context, sourceDSN, indexDSN string) (checks []ext.DoctorCheck, panicked any) {
	defer func() {
		if p := recover(); p != nil {
			panicked = p
		}
	}()
	return ext.RunDoctorChecks(ctx, sourceDSN, indexDSN), nil
}

// extCheckResult converts an ext.DoctorCheck (Status as a plain string) to a
// doctor.CheckResult. The status is normalized (trimmed, lowercased) before
// matching, so "PASS" / " Fail " count as their canonical forms. A truly
// unknown status string is coerced to WARN with a note appended to Detail —
// Report.Add would otherwise log the malformed entry and leave it out of
// every counter, silently weakening the report — and logged so the downgrade
// is greppable.
func extCheckResult(c ext.DoctorCheck) doctor.CheckResult {
	status := doctor.CheckStatus(strings.ToLower(strings.TrimSpace(c.Status)))
	detail := c.Detail
	switch status {
	case doctor.StatusPass, doctor.StatusFail, doctor.StatusWarn, doctor.StatusSkip:
	default:
		note := fmt.Sprintf("registered check reported unknown status %q; treated as warn", c.Status)
		detail = strings.TrimSpace(detail + " (" + note + ")")
		status = doctor.StatusWarn
		slog.Warn("ext: doctor check reported unknown status",
			"check", c.Name, "status", c.Status)
	}
	return doctor.CheckResult{Name: c.Name, Status: status, Detail: detail, Remediation: c.Remediation}
}

// assumedRetain asks the index which window it rotates on while nobody sets
// one, and returns it with the sentence that names where it came from. Any
// failure keeps the flag's value: a projection over a slightly wrong window is
// still useful, and a doctor that refuses to run because it could not read one
// row would be worse than the number it protects.
//
// The third answer is the loop's upgrade guard for that same window (#2323):
// an index the loop refuses to drop on it must not be projected over it. nil
// whenever the window was not read from the index, or the guard could not be
// evaluated — "not known to be paused", never paused.
func assumedRetain(ctx context.Context, indexDSN string, fallback time.Duration) (time.Duration, string, *rotation.Guard) {
	cfg, err := mysql.ParseDSN(indexDSN)
	if err != nil || cfg.DBName == "" {
		return fallback, "", nil
	}
	db, err := config.Connect(indexDSN)
	if err != nil {
		return fallback, "", nil
	}
	defer db.Close()
	eff := rotation.ResolveEffective(ctx, db, cfg.DBName)
	if eff.Retain <= 0 {
		return fallback, "", nil
	}
	g, err := rotation.UpgradeGuard(ctx, db, cfg.DBName, eff)
	if err != nil {
		slog.Debug("doctor: could not evaluate the rotation upgrade guard", "db", cfg.DBName, "error", config.ScrubDSNText(err.Error(), indexDSN))
		return eff.Retain, eff.DescribeSource(), nil
	}
	return eff.Retain, eff.DescribeSource(), &g
}
