package pgstreamrun

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
)

// doctorTimeout bounds the whole health report so `bintrail-pg doctor` can't hang for
// the OS TCP timeout against a black-holed host (it is a connectivity-diagnosis tool).
// Mirrors the MySQL doctor.Build 30s budget.
const doctorTimeout = 30 * time.Second

// dependentCheckNames are the checks BuildPGReport skips when wal_level is genuinely
// not 'logical' — logical decoding is impossible, so they cannot meaningfully run.
var dependentCheckNames = []string{"Publication coverage", replicaIdentityCheck, identityKeyCheck, "No UNLOGGED tables", "FK cascade-child coverage", "max_slot_wal_keep_size", "Replication slot health", commitTimestampCheckName, generatedColumnsCheck, deferrableKeysCheck}

// PGDoctorConfig is the subset of stream settings a health check needs: a normal
// (non-replication) connection to the source, the slot to inspect, and the
// publication + filters to validate coverage/replica-identity against.
type PGDoctorConfig struct {
	QueryDSN    string
	SlotName    string
	Publication string
	Schemas     string // comma-separated; restricts the publication-coverage check
	Tables      string // comma-separated; restricts the publication-coverage check
	// LoopbackRetry, when set, is where a failed connection to a loopback
	// host (127.0.0.1, localhost, ::1) looks for a PostgreSQL once, with an
	// SSLRequest and nothing else (doctor.PGLoopbackSuggest): the console
	// passes it, since it may run in a container, where that address is the
	// container itself. nil (bintrail-pg doctor): the address as given only.
	LoopbackRetry func(host, port string) string
}

// BuildPGReport runs the bintrail-pg preflight + WAL-retention health checks against
// a live PostgreSQL source and returns a doctor.Report.
//
// Health-only: this connects to the live source, but that does NOT cross the
// offline-recovery invariant — recovery is index-only and never touches the source;
// a health/doctor check legitimately does. It REPORTS every check and never mutates
// anything (no slot create/drop, no config change). A connection failure short-
// circuits (nothing else can run); a wal_level failure skips the dependent checks.
//
// It lives in pgstreamrun (not internal/doctor) because the report builder links
// pgx/pgcapture, which internal/doctor must stay free of (cmd/bintrail's pgfree ban).
func BuildPGReport(ctx context.Context, cfg PGDoctorConfig) *doctor.Report {
	r, _ := buildPGReport(ctx, cfg, false)
	return r
}

// BuildPGReportWithFix is BuildPGReport and, when a check failed, the one
// block that fixes what the checks found (FixBlock), read over the same
// connection. Nothing more is read when every check passed.
func BuildPGReportWithFix(ctx context.Context, cfg PGDoctorConfig) (*doctor.Report, FixBlock) {
	return buildPGReport(ctx, cfg, true)
}

func buildPGReport(ctx context.Context, cfg PGDoctorConfig, withFix bool) (*doctor.Report, FixBlock) {
	ctx, cancel := context.WithTimeout(ctx, doctorTimeout)
	defer cancel()

	r := &doctor.Report{
		ReadyFooter: "All checks passed. Run `bintrail-pg stream` to start (or resume) capture.",
		FixFooter:   "Fix the failures above, then re-run `bintrail-pg doctor` to verify.",
	}

	conn, err := pgx.Connect(ctx, cfg.QueryDSN)
	if err != nil {
		c := doctor.CheckResult{
			Name:        doctor.PGSourceConnectionCheckName,
			Status:      doctor.StatusFail,
			Detail:      err.Error(),
			Remediation: "Check --query-dsn (or BINTRAIL_PG_QUERY_DSN) is reachable and the credentials are valid.",
		}
		pgLoopbackFinding(&c, cfg, err)
		r.Add(c)
		return r, FixBlock{} // nothing else can run without a connection
	}
	defer conn.Close(context.Background())
	r.Add(doctor.CheckResult{Name: doctor.PGSourceConnectionCheckName, Status: doctor.StatusPass})

	// wal_level is the prerequisite for everything else. A genuine misconfiguration
	// (readable, but not 'logical') skips the dependent checks — they can't run. A
	// query FAILURE, by contrast, must NOT skip them: the slot-health check runs its
	// own query and would report the dangerous state honestly, so a transient blip must
	// never silently suppress it.
	walErr := pgcapture.CheckWALLevel(ctx, conn)
	walRes, skipDependents := walLevelResult(walErr)
	r.Add(walRes)
	filters := cliutil.BuildIndexFilters(cfg.Schemas, cfg.Tables)
	fix := func() FixBlock {
		if !withFix || r.Failed == 0 {
			return FixBlock{}
		}
		failed, warned := map[string]bool{}, map[string]bool{}
		for _, c := range r.Checks {
			switch c.Status {
			case doctor.StatusFail:
				failed[c.Name] = true
			case doctor.StatusWarn:
				warned[c.Name] = true
			}
		}
		return fixFor(ctx, conn, cfg, filters, errors.Is(walErr, pgcapture.ErrWALLevelNotLogical), failed, warned)
	}
	if skipDependents {
		for _, name := range dependentCheckNames {
			r.Add(doctor.CheckResult{Name: name, Status: doctor.StatusSkip, Detail: "requires wal_level=logical"})
		}
		// Not dependents: what the role may read, and what the publication
		// publishes, do not hang on wal_level.
		addTruncateCheck(ctx, r, conn, cfg.Publication)
		addReadAccessCheck(ctx, r, conn, cfg.Publication, filters)
		addCaptureRoleCheck(ctx, r, conn)
		return r, fix()
	}

	if err := pgcapture.CheckPublication(ctx, conn, cfg.Publication, filters); err != nil {
		r.Add(doctor.CheckResult{
			Name:        "Publication coverage",
			Status:      doctor.StatusFail,
			Detail:      err.Error(),
			Remediation: "Create or extend the publication so it covers every table you index (CREATE PUBLICATION ... FOR TABLE ...; or FOR ALL TABLES).",
		})
	} else {
		r.Add(doctor.CheckResult{Name: "Publication coverage", Status: doctor.StatusPass})
	}
	addTruncateCheck(ctx, r, conn, cfg.Publication)

	addReplicaIdentityChecks(ctx, r, conn, cfg.Publication, filters)

	addReadAccessCheck(ctx, r, conn, cfg.Publication, filters)
	addCaptureRoleCheck(ctx, r, conn)
	addGeneratedColumnsCheck(ctx, r, conn, cfg.Publication, filters)
	addDeferrableKeysCheck(ctx, r, conn, cfg.Publication)
	addUnloggedCheck(ctx, r, conn, cfg.Publication, filters)
	addCascadeCoverageCheck(ctx, r, conn, cfg.Publication)
	addKeepSizeCheck(ctx, r, conn)
	addSlotHealthCheck(ctx, r, conn, cfg.SlotName)
	addCommitTimestampCheck(ctx, r, conn)
	return r, fix()
}

const commitTimestampCheckName = "track_commit_timestamp"

// addCommitTimestampCheck reports whether inferred schema changes can carry
// their exact commit time (#2441). Informational: on or off, it passes, and a
// read failure is a warning. The mapping is the pure commitTimestampResult.
func addCommitTimestampCheck(ctx context.Context, r *doctor.Report, conn *pgx.Conn) {
	var setting string
	if err := conn.QueryRow(ctx, "SELECT current_setting('track_commit_timestamp')").Scan(&setting); err != nil {
		r.Add(doctor.CheckResult{Name: commitTimestampCheckName, Status: doctor.StatusWarn, Detail: "could not read: " + err.Error()})
		return
	}
	r.Add(commitTimestampResult(setting))
}

func commitTimestampResult(setting string) doctor.CheckResult {
	if setting == "on" {
		return doctor.CheckResult{Name: commitTimestampCheckName, Status: doctor.StatusPass,
			Detail: "on: a schema change inferred from the stream carries its exact commit time where the catalog shows it"}
	}
	return doctor.CheckResult{Name: commitTimestampCheckName, Status: doctor.StatusPass,
		Detail: setting + ": a schema change inferred from the stream is dated at or before the first change that shows it. " +
			"Optional: track_commit_timestamp = on (a restart; settable in RDS and Aurora parameter groups) dates it exactly where the catalog shows it"}
}

// walLevelResult maps the CheckWALLevel outcome to its CheckResult and whether the
// dependent checks must be SKIPped. It is pure (takes the error) so both branches —
// value-wrong (skip) and query-failed (don't skip) — are unit-testable without a live
// non-logical server. A genuine wal_level!=logical config error fails AND skips
// (logical decoding is impossible); a query error fails but does NOT skip, so a
// transient blip never suppresses the load-bearing slot-health check.
func walLevelResult(err error) (doctor.CheckResult, bool) {
	const name = "wal_level = logical"
	switch {
	case err == nil:
		return doctor.CheckResult{Name: name, Status: doctor.StatusPass}, false
	case errors.Is(err, pgcapture.ErrWALLevelNotLogical):
		return doctor.CheckResult{
			Name:        name,
			Status:      doctor.StatusFail,
			Detail:      err.Error(),
			Remediation: "Set wal_level=logical in postgresql.conf and restart the server (this setting is not reloadable).",
		}, true
	default:
		return doctor.CheckResult{
			Name:        name,
			Status:      doctor.StatusFail,
			Detail:      err.Error(),
			Remediation: "Could not read wal_level. Retry once (a transient connection drop or timeout is the common cause); if it persists, check the role's privileges on the source.",
		}, false
	}
}

// addKeepSizeCheck reads max_slot_wal_keep_size and adds its result (a query failure
// is a WARN — keep-size is advisory). The mapping is the pure keepSizeResult.
func addKeepSizeCheck(ctx context.Context, r *doctor.Report, conn *pgx.Conn) {
	var setting string
	if err := conn.QueryRow(ctx, "SELECT current_setting('max_slot_wal_keep_size')").Scan(&setting); err != nil {
		r.Add(doctor.CheckResult{Name: "max_slot_wal_keep_size", Status: doctor.StatusWarn, Detail: "could not read: " + err.Error()})
		return
	}
	r.Add(keepSizeResult(setting))
}

// keepSizeResult maps the max_slot_wal_keep_size setting — the production red line
// (#532). -1 (unlimited) means a stalled slot can pin WAL until the source disk fills,
// with no in-database bound; that is a WARN, not a FAIL (it is a recommendation, and a
// running consumer keeps it safe), so it does not fail the command.
func keepSizeResult(setting string) doctor.CheckResult {
	const name = "max_slot_wal_keep_size"
	if setting == "-1" {
		return doctor.CheckResult{
			Name:   name,
			Status: doctor.StatusWarn,
			Detail: "-1 (unlimited retention)",
			Remediation: "Unlimited WAL retention: if this stream stalls, its replication slot can pin WAL until the source disk fills — an outage. " +
				"Set a bound (e.g. max_slot_wal_keep_size = '10GB') so PostgreSQL invalidates the slot instead; bintrail-pg then fails loud and you re-baseline. " +
				"This is the single GA-gating operational risk (#532).",
		}
	}
	return doctor.CheckResult{Name: name, Status: doctor.StatusPass, Detail: setting}
}

// addUnloggedCheck reports UNLOGGED tables in the publication (#555). The mapping is
// the pure unloggedResult; a query failure is a WARN (the guard is advisory).
func addUnloggedCheck(ctx context.Context, r *doctor.Report, conn *pgx.Conn, publication string, filters event.Filters) {
	unlogged, err := pgcapture.ListUnloggedCaptureTables(ctx, conn, publication, filters)
	if err != nil {
		r.Add(doctor.CheckResult{Name: "No UNLOGGED tables", Status: doctor.StatusWarn, Detail: "could not check: " + err.Error()})
		return
	}
	r.Add(unloggedResult(unlogged))
}

// unloggedResult maps the UNLOGGED-table list (#555). UNLOGGED tables write no WAL, so
// logical decoding captures NONE of their changes — a silent recovery hole. It is a
// WARN, not a FAIL: an operator may keep ephemeral data UNLOGGED on purpose, so this
// surfaces the gap loudly without failing the command. Pure (no I/O) for unit testing.
func unloggedResult(unlogged []string) doctor.CheckResult {
	const name = "No UNLOGGED tables"
	if len(unlogged) == 0 {
		return doctor.CheckResult{Name: name, Status: doctor.StatusPass}
	}
	return doctor.CheckResult{
		Name:   name,
		Status: doctor.StatusWarn,
		Detail: strings.Join(unlogged, ", "),
		Remediation: "These tables are UNLOGGED: PostgreSQL writes no WAL for them, so logical decoding captures NONE of their changes and they cannot be recovered. " +
			"If they hold recoverable data, convert them with ALTER TABLE <t> SET LOGGED. If they are intentionally ephemeral, this is expected.",
	}
}

// addCascadeCoverageCheck reports FK cascade children whose parent is published but the
// child is not (#556). The mapping is the pure cascadeCoverageResult; a query failure
// is a WARN (the guard is advisory).
func addCascadeCoverageCheck(ctx context.Context, r *doctor.Report, conn *pgx.Conn, publication string) {
	children, err := pgcapture.ListUncoveredCascadeChildren(ctx, conn, publication)
	if err != nil {
		r.Add(doctor.CheckResult{Name: "FK cascade-child coverage", Status: doctor.StatusWarn, Detail: "could not check: " + err.Error()})
		return
	}
	r.Add(cascadeCoverageResult(children))
}

// cascadeCoverageResult maps the uncovered-cascade-child list (#556). On PostgreSQL an
// ON DELETE CASCADE/SET NULL rewrites the child via real WAL ops, so `recover` works IF
// the child is captured; a published parent with an unpublished cascade child means
// those cascade rewrites are silently lost. WARN (not FAIL): the child may be
// intentionally out of recovery scope. Pure (no I/O) for unit testing.
func cascadeCoverageResult(children []pgcapture.CascadeChild) doctor.CheckResult {
	const name = "FK cascade-child coverage"
	if len(children) == 0 {
		return doctor.CheckResult{Name: name, Status: doctor.StatusPass}
	}
	parts := make([]string, len(children))
	for i, ch := range children {
		parts[i] = fmt.Sprintf("%s (%s from %s)", ch.Child, ch.Action, ch.Parent)
	}
	return doctor.CheckResult{
		Name:   name,
		Status: doctor.StatusWarn,
		Detail: strings.Join(parts, "; "),
		Remediation: "These cascade child tables are not in the publication while their parent is: a delete on the parent fires ON DELETE CASCADE/SET NULL/SET DEFAULT, rewriting the child — and that change is not captured, so it cannot be recovered. " +
			"Add each child to the publication (ALTER PUBLICATION ... ADD TABLE ...), and set it to REPLICA IDENTITY FULL so that the cascade can be undone.",
	}
}

// addSlotHealthCheck queries the slot's live state and adds its CheckResult. A query
// failure is itself a FAIL; otherwise the (pure) slotHealthResult maps the state.
func addSlotHealthCheck(ctx context.Context, r *doctor.Report, conn *pgx.Conn, slotName string) {
	h, err := pgcapture.QuerySlotHealth(ctx, conn, slotName)
	if err != nil {
		r.Add(doctor.CheckResult{Name: "Replication slot health", Status: doctor.StatusFail, Detail: "could not query slot: " + err.Error()})
		return
	}
	r.Add(slotHealthResult(h, slotName))
}

// slotHealthResult maps a SlotHealth into a CheckResult. It is pure (no I/O) so the
// surfacing logic — especially the load-bearing lost→FAIL path — is unit-testable
// with a stubbed SlotHealth, without driving a real slot to invalidation. A lost slot
// is a loud FAIL with the re-baseline recovery path; extended/unreserved is a WARN
// (approaching invalidation); reserved is a PASS; an absent slot is a SKIP (normal
// before the first stream run).
func slotHealthResult(h pgcapture.SlotHealth, slotName string) doctor.CheckResult {
	const name = "Replication slot health"
	if !h.Exists {
		return doctor.CheckResult{
			Name:        name,
			Status:      doctor.StatusSkip,
			Detail:      fmt.Sprintf("slot %q does not exist yet", slotName),
			Remediation: "Normal before the first `bintrail-pg stream` run (the slot is created then). If you were resuming an existing slot, it was dropped or invalidated — re-baseline.",
		}
	}

	detail := fmt.Sprintf("wal_status=%s, active=%t, retained_wal=%s", h.WalStatus, h.Active, formatBytes(h.RetainedBytes))
	if h.SafeWalSize.Valid {
		detail += ", safe_wal=" + formatBytes(h.SafeWalSize.Int64)
	}

	switch h.WalStatus {
	case pgcapture.WalStatusLost:
		return doctor.CheckResult{Name: name, Status: doctor.StatusFail, Detail: detail, Remediation: lostSlotRemediation(slotName)}
	case pgcapture.WalStatusExtended, pgcapture.WalStatusUnreserved:
		return doctor.CheckResult{
			Name:   name,
			Status: doctor.StatusWarn,
			Detail: detail,
			Remediation: "The slot is retaining WAL beyond max_wal_size and is approaching the max_slot_wal_keep_size limit. " +
				"If it crosses, PostgreSQL invalidates the slot (wal_status=lost) and capture cannot resume — you must re-baseline. " +
				"Make sure `bintrail-pg stream` is running and keeping up with the source's write rate.",
		}
	case pgcapture.WalStatusReserved, "":
		// reserved = healthy; "" = a just-created slot that hasn't reserved WAL yet
		// (restart_lsn NULL) — both benign.
		return doctor.CheckResult{Name: name, Status: doctor.StatusPass, Detail: detail}
	default:
		// An unrecognized, non-empty status (e.g. a future PostgreSQL value) must not
		// be silently shown as healthy — WARN so a new dangerous state can't slip through.
		return doctor.CheckResult{
			Name:        name,
			Status:      doctor.StatusWarn,
			Detail:      detail,
			Remediation: fmt.Sprintf("Unrecognized wal_status %q — treating as non-fatal; verify the slot manually against your PostgreSQL version's pg_replication_slots docs.", h.WalStatus),
		}
	}
}

// lostSlotRemediation frames the lost-slot recovery path: capture is broken, but the
// index (and therefore recovery) is not. It points at `bintrail-pg reset`, which does
// the dual-plane teardown (drop slot + clear checkpoint), with the manual SQL kept as
// the under-the-hood explanation.
func lostSlotRemediation(slotName string) string {
	return "The replication slot is invalidated — the WAL it needs is gone, so capture cannot resume.\n" +
		"The index is still fully usable for recovery (recovery never needs the slot).\n" +
		"To resume capture you must re-baseline:\n" +
		fmt.Sprintf("  1. bintrail-pg reset --query-dsn <pg> --index-dsn <idx> --slot %s --force\n", slotName) +
		"     (drops the slot on the source + clears the index checkpoint; --index-only if the slot is already gone)\n" +
		"  2. re-seed the baseline, then re-run `bintrail-pg stream`\n" +
		"Prevent recurrence: raise max_slot_wal_keep_size and keep the consumer running."
}

// formatBytes renders a byte count as a human-readable size (operator-facing detail).
func formatBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}

// generatedColumnsCheck is the name of the check below.
const generatedColumnsCheck = "Generated columns (PostgreSQL 18)"

// addGeneratedColumnsCheck reports the PostgreSQL 18 condition under which
// the setup capture needs stops the source's own application from updating
// or deleting rows (pgcapture.CheckGeneratedColumns). A failure, not a
// warning: it is damage on the source, and it is there whether or not capture
// ever starts. Passes on PostgreSQL 17 and older, which have no such rule.
//
// Only of the tables the server captures (filters), as the replica-identity
// checks: a table it does not capture does not keep it from being added.
func addGeneratedColumnsCheck(ctx context.Context, r *doctor.Report, conn *pgx.Conn, publication string, filters event.Filters) {
	all, err := pgcapture.QueryUnpublishedGenerated(ctx, conn, publication)
	found := generatedInScope(all, filters)
	switch {
	case err != nil:
		r.Add(doctor.CheckResult{Name: generatedColumnsCheck, Status: doctor.StatusWarn, Detail: "could not check: " + err.Error()})
	case len(found) > 0:
		r.Add(doctor.CheckResult{
			Name:        generatedColumnsCheck,
			Status:      doctor.StatusFail,
			Detail:      pgcapture.GeneratedColumnsProblem(found),
			Remediation: "Run the statements above. The first ones let the application write again; the others decide whether the table can be captured.",
		})
	default:
		r.Add(doctor.CheckResult{Name: generatedColumnsCheck, Status: doctor.StatusPass})
	}
}

// generatedInScope keeps the generated columns of the tables filters accepts.
// Pure.
func generatedInScope(all []pgcapture.UnpublishedGenerated, filters event.Filters) []pgcapture.UnpublishedGenerated {
	var out []pgcapture.UnpublishedGenerated
	for _, g := range all {
		if filters.Matches(g.Schema, g.Table) {
			out = append(out, g)
		}
	}
	return out
}

// deferrableKeysCheck is the name of the check below.
const deferrableKeysCheck = "Primary keys are not deferrable"

// addDeferrableKeysCheck reports a table of the publication whose primary key
// is declared DEFERRABLE (pgcapture.CheckDeferrableKeys): the copy is kept by
// key, and such a key lets two rows share one inside a transaction. A
// failure, so a server is not added or started with one; a capture that is
// running, or that restarts, skips the table and captures the others.
func addDeferrableKeysCheck(ctx context.Context, r *doctor.Report, conn *pgx.Conn, publication string) {
	found, err := pgcapture.QueryDeferrableKeys(ctx, conn, publication)
	switch {
	case err != nil:
		r.Add(doctor.CheckResult{Name: deferrableKeysCheck, Status: doctor.StatusWarn, Detail: "could not check: " + err.Error()})
	case len(found) > 0:
		r.Add(doctor.CheckResult{
			Name:        deferrableKeysCheck,
			Status:      doctor.StatusFail,
			Detail:      pgcapture.DeferrableKeysProblem(found),
			Remediation: "Make the key not deferrable, or take the table out of the publication.",
		})
	default:
		r.Add(doctor.CheckResult{Name: deferrableKeysCheck, Status: doctor.StatusPass})
	}
}
