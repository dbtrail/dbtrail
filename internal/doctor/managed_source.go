package doctor

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/status"
)

// FullReadLock is the lock the next full read of an Amazon RDS or Aurora
// source takes and what its account lacks for it. The caller that runs full
// reads works it out (WithFullReadLock); this package words it.
type FullReadLock struct {
	// Mode is the lock mode as configured: ftwrl, lock-all, safe-no-lock or
	// no-lock.
	Mode string
	// Missing and Unsure: the schemas lock-all's LOCK TABLES does not cover,
	// and those the grants do not decide. Object: how the account's grants
	// already spell a schema.
	Missing, Unsure []string
	Object          map[string]string
	// Everywhere: every schema is recorded and LOCK TABLES is granted on none.
	Everywhere bool
	// NoTables: every schema is recorded and the account sees no table.
	NoTables bool
	// ModeErr is why the configured lock mode cannot be read; the rest is
	// then empty. It stops copies and never capture.
	ModeErr string
}

// WithFullReadLock makes the "Full read lock permissions" check of a source on
// Amazon RDS or Aurora ask for the lock the next full read of it really takes,
// instead of guessing from the account's grants. Only for a process that takes
// full reads: f reads the source on db for schemas (none: all of them). A
// source anywhere else is checked as without it.
func WithFullReadLock(f func(ctx context.Context, db *sql.DB, schemas []string) (FullReadLock, error)) BuildOption {
	return func(c *buildConfig) { c.fullReadLock = f }
}

// fullReadLockGrants is the check with WithFullReadLock: the source's own when
// it is on Amazon RDS or Aurora, checkFullReadLockGrants otherwise.
//
// A missing privilege fails only for a server not saved yet, where nothing is
// lost by fixing it first. On one that is saved it warns: capture does not
// need it, and a failure would keep a stopped capture from being started.
func (c *buildConfig) fullReadLockGrants(ctx context.Context, db *sql.DB, host string, schemas []string) CheckResult {
	if c.fullReadLock == nil {
		return checkFullReadLockGrants(ctx, db)
	}
	managed, err := sourceIsRDS(ctx, db, host)
	if err != nil {
		// Reached by a name of its own or by its IP address, an RDS source
		// is told by the server alone: not asked is not "no". A warning the
		// check has anyway stays.
		if c := checkFullReadLockGrants(ctx, db); c.Status == StatusWarn {
			return c
		}
		return CheckResult{Name: FullReadLockGrantsCheckName, Status: StatusWarn,
			Detail: "not checked: could not tell whether this source is on Amazon RDS or Aurora, where full reads need LOCK TABLES: " + err.Error()}
	}
	if !managed {
		return checkFullReadLockGrants(ctx, db)
	}
	bad := StatusWarn
	if c.sourceOnly {
		bad = StatusFail
	}
	l, err := c.fullReadLock(ctx, db, schemas)
	if err != nil {
		return CheckResult{Name: FullReadLockGrantsCheckName, Status: bad,
			Detail: "could not check what the first copy needs: " + err.Error(), Remediation: queryErrorRemediation("SHOW GRANTS and the lock settings")}
	}
	if l.ModeErr != "" {
		return CheckResult{Name: FullReadLockGrantsCheckName, Status: StatusWarn,
			Detail: "not checked: the lock mode of the copies cannot be read, so no copy is taken until it is fixed (changes are recorded all the same): " + l.ModeErr,
			Remediation: "Set BINTRAIL_CONSOLE_BASELINE_LOCK_MODE to one of the lock modes, or remove it: " +
				"DBTrail then picks lock-all for this source by itself. Restart DBTrail after."}
	}
	switch l.Mode {
	case "lock-all":
	case "ftwrl":
		return CheckResult{Name: FullReadLockGrantsCheckName, Status: bad,
			Detail: "lock mode ftwrl is set, and no account on Amazon RDS or Aurora may take its lock: the copy would fail",
			Remediation: "Set lock mode lock-all, or clear the setting: DBTrail then picks lock-all for this source by itself " +
				"(BINTRAIL_CONSOLE_BASELINE_LOCK_MODE, or the lock mode saved in the web interface)."}
	default:
		return CheckResult{Name: FullReadLockGrantsCheckName, Status: StatusSkip,
			Detail: "not needed: full reads use lock mode " + l.Mode + ", which takes no lock on this source"}
	}
	if l.NoTables {
		return CheckResult{Name: FullReadLockGrantsCheckName, Status: StatusWarn,
			Detail: "not checked: the account sees no table, so it is not known where full reads need LOCK TABLES"}
	}
	if !l.Everywhere && len(l.Missing) == 0 && len(l.Unsure) == 0 {
		return CheckResult{Name: FullReadLockGrantsCheckName, Status: StatusPass,
			Detail: "LOCK TABLES: full reads of an Amazon RDS or Aurora source use lock mode lock-all"}
	}
	on := func(schemas []string) (lines string) {
		acct := currentAccount(ctx, db)
		for _, s := range schemas {
			obj := l.Object[s]
			if obj == "" || strings.ContainsAny(obj, "\r\n") {
				obj = grantObject(s)
			}
			lines += "  GRANT LOCK TABLES ON " + obj + " TO " + acct + ";\n"
		}
		return lines
	}
	const why = "Full reads of an Amazon RDS or Aurora source lock the tables they read (lock mode lock-all). Without it the copy cannot be taken."
	res := CheckResult{Name: FullReadLockGrantsCheckName, Status: bad, Kind: KindMissingPrivilege, Subjects: []string{"LOCK TABLES"}}
	switch {
	case l.Everywhere:
		res.Detail = "missing: LOCK TABLES"
		res.Remediation = grantIntro + "\n\n  GRANT LOCK TABLES ON *.* TO " + currentAccount(ctx, db) + ";\n\n" + why
	case len(l.Missing) > 0:
		res.Detail = "missing: LOCK TABLES on " + strings.Join(l.Missing, ", ")
		res.Remediation = grantIntro + "\n\n" + on(l.Missing) + "\n" + why
	default:
		// Not known to be missing: the kind would have the Connect screen
		// say that it is.
		res.Status, res.Kind, res.Subjects = StatusWarn, "", nil
		res.Detail = "could not tell whether the account's grants give LOCK TABLES on " + strings.Join(l.Unsure, ", ") +
			": a grant with a wildcard or other capitals may or may not reach it"
		res.Remediation = grantIntro + "\n\n" + on(l.Unsure) + "\n" + why
	}
	return res
}

const grantIntro = "Run on the source as a user that can grant privileges (the master user on RDS and Aurora):"

// grantObject is a schema as a GRANT names it. A name that would break the
// line it is printed on is left for the person to write.
func grantObject(schema string) string {
	if strings.ContainsAny(schema, "\r\n") {
		return "<schema>.*"
	}
	return status.QuoteIdentifier(schema) + ".*"
}

// sourceIsRDS reports whether the source runs on Amazon RDS or Aurora: by the
// endpoint's name, or, reached by IP address, through a tunnel or under a name
// of the operator's own, by the paths the server runs from (serverPathsQuery).
// The error is that the paths could not be read, or came back empty, as a
// proxy that answers for the server may do.
func sourceIsRDS(ctx context.Context, db *sql.DB, host string) (bool, error) {
	if managed, _ := ManagedFromHost(host); managed != "" {
		return true, nil
	}
	var basedir, datadir sql.NullString
	if err := db.QueryRowContext(ctx, serverPathsQuery).Scan(&basedir, &datadir); err != nil {
		return false, err
	}
	if strings.TrimSpace(basedir.String) == "" || strings.TrimSpace(datadir.String) == "" {
		return false, errors.New("the server did not say where it runs from")
	}
	return isRDSPath(basedir.String) || isRDSPath(datadir.String), nil
}

func isRDSPath(p string) bool {
	p = strings.ToLower(p)
	return strings.Contains(p, "/rdsdbbin") || strings.Contains(p, "/rdsdbdata")
}

// rdsBinlogFix replaces the fix of a failed binary log setting on an Amazon
// RDS or Aurora source, where there is no my.cnf to edit and SET PERSIST is
// not allowed. Any other result, and any other source, is returned as it is.
// The kind is dropped with the fix: the Connect screen's words for it are
// about a configuration file.
func rdsBinlogFix(ctx context.Context, db *sql.DB, sourceDSN string, c CheckResult) CheckResult {
	if c.Status != StatusFail || c.Kind != KindBinlogSettings || len(c.Subjects) == 0 {
		return c
	}
	host := config.DSNHost(sourceDSN)
	onRDS, err := sourceIsRDS(ctx, db, host)
	if err != nil {
		slog.Debug("doctor: could not read the server's paths; the fix is the one of a server that is not RDS", "error", err)
	}
	if !onRDS {
		return c
	}
	rds, aurora := rdsBinlogSteps(c.Subjects[0])
	steps := rds + "\n\n" + aurora
	switch isAurora(ctx, db) {
	case ManagedAurora:
		steps = aurora
	case ManagedRDS:
		steps = rds
	}
	c.Kind, c.Subjects, c.Remediation = "", nil, steps
	return c
}

// isAurora is ManagedAurora or ManagedRDS as @@aurora_version says: only
// Aurora has that variable. "" when it could not be asked.
func isAurora(ctx context.Context, db *sql.DB) string {
	var v string
	err := db.QueryRowContext(ctx, "SELECT @@aurora_version").Scan(&v)
	var me *mysql.MySQLError
	switch {
	case err == nil && v != "":
		return ManagedAurora
	case errors.As(err, &me) && me.Number == 1193:
		return ManagedRDS
	}
	slog.Debug("doctor: could not ask whether this is Aurora; the fix covers both", "error", err)
	return ""
}

// rdsBinlogSteps is how a binary log setting is changed on RDS and on Aurora.
func rdsBinlogSteps(setting string) (rds, aurora string) {
	value := "ROW"
	if setting == "binlog_row_image" {
		value = "full"
	}
	if setting == "log_bin" {
		return "On Amazon RDS, binary logging is on while automated backups are: set the instance's backup retention period to at least 1 day.",
			"On Amazon Aurora, set binlog_format to ROW in the DB cluster parameter group (a custom one, not the default), then reboot the writer instance."
	}
	// binlog_format is a static parameter on Aurora; the others are dynamic.
	reboot := ""
	if setting == "binlog_format" {
		reboot = ", then reboot the writer instance"
	}
	return fmt.Sprintf("On Amazon RDS, set %s to %s in the instance's DB parameter group (a custom one, not the default).", setting, value),
		fmt.Sprintf("On Amazon Aurora, set %s to %s in the DB cluster parameter group (a custom one, not the default)%s.", setting, value, reboot)
}

// schemaGrantsRemediation is the "bintrail sees no tables at all" advice,
// shared by the two outcomes checkSchemaVisibility reaches with it: a schema
// that is verifiably invisible, and one where the probe that would have told
// "empty" from "invisible" failed, still the likeliest cause and not a
// verified one. It grants on the schemas to record, never on *.* when they
// are named: that one also covers MySQL's own account tables.
func schemaGrantsRemediation(ctx context.Context, db *sql.DB, schemas []string) string {
	acct := currentAccount(ctx, db)
	lines := ""
	for _, s := range schemas {
		lines += "  GRANT SELECT, SHOW VIEW ON " + grantObject(s) + " TO " + acct + ";\n"
	}
	if lines == "" {
		lines = "  GRANT SELECT, SHOW VIEW ON <schema>.* TO " + acct + ";\n"
	}
	return "DBTrail needs SELECT on the tables it records, and SHOW VIEW to copy their views. Grant both on the schemas to record:\n\n" + lines +
		"\nAlso double-check the schema names for typos."
}
