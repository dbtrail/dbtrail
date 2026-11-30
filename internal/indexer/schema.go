package indexer

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/serverid"
)

// CreateIndexTables creates every index table (idempotent — all DDL is
// CREATE TABLE IF NOT EXISTS). Shared by `bintrail init` and the control-plane
// supervisor, which provisions a per-source index database with the same set.
// logTable is invoked per table for progress output; nil is allowed (no output).
func CreateIndexTables(ctx context.Context, db *sql.DB, partitions int, encrypt bool, logTable func(string)) error {
	if logTable == nil {
		logTable = func(string) {}
	}

	// The retention record comes before binlog_events: see
	// recordInitialRetainIfNew for why the order matters.
	if _, err := db.ExecContext(ctx, DDLRotationPolicy); err != nil {
		return fmt.Errorf("failed to create rotation_policy: %w", err)
	}
	if err := recordInitialRetainIfNew(ctx, db); err != nil {
		return err
	}
	logTable("rotation_policy")

	// The partition history comes before binlog_events too, and its first
	// partition is built from the same instant (#2606): recorded first, so
	// an index never exists without it (recordPartitionHistoryIfNew), and
	// from one now, so the record's hour is the first partition's even when
	// the two straddle an hour.
	now := time.Now()
	if _, err := db.ExecContext(ctx, DDLPartitionHistory); err != nil {
		return fmt.Errorf("failed to create partition_history: %w", err)
	}
	if err := recordPartitionHistoryIfNew(ctx, db, now); err != nil {
		return err
	}
	logTable("partition_history")

	// Create binlog_events with dynamic hourly partitions.
	if err := createBinlogEventsTable(db, partitions, encrypt, now); err != nil {
		return fmt.Errorf("failed to create binlog_events: %w", err)
	}
	logTable("binlog_events")

	// If encryption was requested, verify that the table actually has it
	// enabled. CREATE TABLE IF NOT EXISTS is a no-op when the table already
	// exists, so a pre-existing unencrypted table will silently remain
	// unencrypted. Warn the operator so they can encrypt it manually.
	if encrypt {
		var createOpts string
		row := db.QueryRowContext(ctx,
			`SELECT COALESCE(CREATE_OPTIONS, '') FROM information_schema.TABLES
			 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'binlog_events'`)
		if err := row.Scan(&createOpts); err == nil &&
			!strings.Contains(strings.ToUpper(createOpts), "ENCRYPTION=Y") {
			fmt.Fprintf(os.Stderr, "Warning: binlog_events already exists without encryption.\n"+
				"To encrypt it, run: ALTER TABLE binlog_events ENCRYPTION='Y'\n")
		}
	}

	ddls := []struct {
		name string
		ddl  string
	}{
		{"schema_snapshots", ddlSchemaSnapshots},
		{"index_state", ddlIndexState},
		{"stream_state", ddlStreamState},
		{"bintrail_servers", serverid.DDLBintrailServers},
		{"bintrail_server_changes", serverid.DDLBintrailServerChanges},
		{"table_flags", ddlTableFlags},
		{"profiles", ddlProfiles},
		{"access_rules", ddlAccessRules},
		{"archive_state", ddlArchiveState},
		{"schema_changes", ddlSchemaChanges},
		{"fk_constraints", ddlFKConstraints},
		{"snapshot_id_seq", metadata.DDLSnapshotIDSeq},
		{"capture_owner", ddlCaptureOwner},
		{"capture_losses", ddlCaptureLosses},
	}
	for _, t := range ddls {
		if _, err := db.Exec(t.ddl); err != nil {
			return fmt.Errorf("failed to create %s: %w", t.name, err)
		}
		logTable(t.name)
	}
	return nil
}

// buildPartitionDefs returns numPartitions hourly partition clauses starting at
// the current hour (truncated from now), followed by a p_future catch-all.
//
// Partitions span forward from the current hour so that incoming events
// land in named partitions rather than accumulating in p_future.
// With numPartitions=48 (the
// default), the range covers the current hour through the next 47 hours.
// New events arriving beyond that range fall into p_future until rotate adds
// more named partitions.
func buildPartitionDefs(now time.Time, numPartitions int) []string {
	now = now.UTC().Truncate(time.Hour)
	start := now

	parts := make([]string, 0, numPartitions+1)
	for i := range numPartitions {
		hour := start.Add(time.Duration(i) * time.Hour)
		nextHour := hour.Add(time.Hour)
		parts = append(parts, fmt.Sprintf(
			"    PARTITION p_%s VALUES LESS THAN (TO_SECONDS('%s'))",
			hour.Format("2006010215"),
			nextHour.UTC().Format("2006-01-02 15:04:05"),
		))
	}
	parts = append(parts, "    PARTITION p_future VALUES LESS THAN MAXVALUE")
	return parts
}

// buildBinlogEventsDDL assembles the full CREATE TABLE statement for
// binlog_events. When encrypt is true, ENCRYPTION='Y' is added to the table
// options so MySQL uses InnoDB tablespace encryption (requires a keyring
// plugin on the server).
func buildBinlogEventsDDL(parts []string, encrypt bool) string {
	encryptClause := ""
	if encrypt {
		encryptClause = " ENCRYPTION='Y'"
	}
	return `CREATE TABLE IF NOT EXISTS binlog_events (
    event_id        BIGINT UNSIGNED AUTO_INCREMENT,
    binlog_file     VARCHAR(255)     NOT NULL,
    start_pos       BIGINT UNSIGNED  NOT NULL,
    end_pos         BIGINT UNSIGNED  NOT NULL,
    event_timestamp DATETIME         NOT NULL,
    gtid            VARCHAR(255)     DEFAULT NULL,
    connection_id   INT UNSIGNED     DEFAULT NULL COMMENT 'MySQL connection ID (pseudo_thread_id) that produced this event',
    schema_name     VARCHAR(64)      NOT NULL,
    table_name      VARCHAR(64)      NOT NULL,
    event_type      TINYINT UNSIGNED NOT NULL COMMENT '1=INSERT, 2=UPDATE, 3=DELETE',
    pk_values       VARCHAR(512)     NOT NULL COMMENT 'PK values in ordinal order, pipe-delimited. e.g. 12345 or 12345|2',
    pk_hash         VARCHAR(64)      AS (SHA2(pk_values, 256)) STORED,
    changed_columns JSON             DEFAULT NULL COMMENT 'list of columns that changed (UPDATEs only)',
    row_before      JSON             DEFAULT NULL COMMENT 'full row before image (UPDATE, DELETE)',
    row_after       JSON             DEFAULT NULL COMMENT 'full row after image (INSERT, UPDATE)',
    schema_version  INT UNSIGNED     NOT NULL DEFAULT 0 COMMENT 'snapshot_id from schema_snapshots at index time; enables per-row resolver lookup for recovery',
    query_text      MEDIUMTEXT       DEFAULT NULL COMMENT 'original SQL statement from ROWS_QUERY/ANNOTATE_ROWS; NULL unless binlog_rows_query_log_events (MySQL) / binlog_annotate_row_events (MariaDB) is ON at the source (#699)',
    query_hash      CHAR(64)         DEFAULT NULL COMMENT 'STATEMENT_DIGEST(query_text) computed on the index connection at index time; groups statements by normalized shape (#699)',
    commit_ts_us    BIGINT UNSIGNED  DEFAULT NULL COMMENT 'transaction commit time in microseconds since epoch, from the GTID event immediate_commit_timestamp (MySQL 8.0.1+, anonymous GTID events included); NULL on MariaDB and pre-8.0.1 MySQL',
    PRIMARY KEY (event_id, event_timestamp),
    INDEX idx_row_lookup (schema_name, table_name, event_timestamp),
    INDEX idx_pk_hash    (schema_name, table_name, pk_hash, event_timestamp),
    INDEX idx_type_lookup (event_type, schema_name, table_name, event_timestamp),
    INDEX idx_gtid       (gtid)
) ENGINE=InnoDB` + encryptClause + `
  PARTITION BY RANGE (TO_SECONDS(event_timestamp)) (
` + strings.Join(parts, ",\n") + `
)`
}

// createBinlogEventsTable generates the CREATE TABLE with N hourly partitions
// spanning from the current hour (UTC) forward through the next N-1 hours, plus
// a p_future catch-all partition for any events arriving beyond that range.
//
// Each partition p_YYYYMMDDHH covers events where TO_SECONDS(event_timestamp)
// is less than TO_SECONDS of the following hour (timezone-independent).
// When encrypt is true, ENCRYPTION='Y' is added to enable InnoDB tablespace
// encryption (requires a keyring plugin on the MySQL server).
func createBinlogEventsTable(db *sql.DB, numPartitions int, encrypt bool, now time.Time) error {
	parts := buildPartitionDefs(now, numPartitions)
	ddl := buildBinlogEventsDDL(parts, encrypt)
	_, err := db.Exec(ddl)
	return err
}

const ddlSchemaSnapshots = `CREATE TABLE IF NOT EXISTS schema_snapshots (
    id               INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    snapshot_id      INT UNSIGNED NOT NULL,
    snapshot_time    DATETIME     NOT NULL,
    schema_name      VARCHAR(64)  NOT NULL,
    table_name       VARCHAR(64)  NOT NULL,
    column_name      VARCHAR(64)  NOT NULL,
    ordinal_position INT UNSIGNED NOT NULL,
    column_key       VARCHAR(3)   NOT NULL COMMENT 'PRI, UNI, MUL, or empty',
    data_type        VARCHAR(64)  NOT NULL,
    column_type      TEXT         DEFAULT NULL COMMENT 'full type from information_schema.COLUMNS.COLUMN_TYPE, e.g. "datetime(6)" or "enum(...)"; needed by full-table reconstruct (DATETIME precision) and shim ENUM/SET label mapping. TEXT not VARCHAR: a realistic ENUM declaration easily exceeds 128 chars and the 1406 aborts the whole snapshot transaction',
    character_set_name VARCHAR(32) DEFAULT NULL COMMENT 'information_schema.COLUMNS.CHARACTER_SET_NAME; NULL for BINARY/VARBINARY/numeric columns; enables safe latin1-to-UTF8 transcoding of CHAR/VARCHAR values at index time instead of silent U+FFFD corruption (#756)',
    is_nullable      VARCHAR(3)   NOT NULL,
    column_default   TEXT         DEFAULT NULL,
    is_generated     TINYINT(1)   NOT NULL DEFAULT 0 COMMENT '1 if STORED or VIRTUAL generated column',
    pg_type_oid      INT UNSIGNED DEFAULT NULL COMMENT 'PostgreSQL pg_type OID (pgoutput RelationMessage); NULL for MySQL snapshots (#533)',
    pg_type_mod      INT          DEFAULT NULL COMMENT 'PostgreSQL atttypmod (pgoutput RelationMessage); NULL for MySQL snapshots (#533)',
    is_identity_always TINYINT(1) NOT NULL DEFAULT 0 COMMENT '1 if PostgreSQL GENERATED ALWAYS AS IDENTITY; 0 for MySQL (#557)',
    pg_relation_oid  INT UNSIGNED DEFAULT NULL COMMENT 'PostgreSQL pg_class OID of the relation (pgoutput RelationID), stable across a rename; NULL for MySQL snapshots and PostgreSQL snapshots written before #2441',
    pg_seen_lsn      BIGINT UNSIGNED DEFAULT NULL COMMENT 'commit LSN of the PostgreSQL transaction the shape was described in; NULL for MySQL snapshots and older PostgreSQL ones',
    pg_seen_at       DATETIME(6)  DEFAULT NULL COMMENT 'commit time of that transaction (UTC); NULL with pg_seen_lsn',
    INDEX idx_snapshot_id    (snapshot_id),
    INDEX idx_snapshot_table (snapshot_id, schema_name, table_name),
    INDEX idx_table_snapshot (schema_name, table_name, snapshot_id)
) ENGINE=InnoDB`

const ddlStreamState = `CREATE TABLE IF NOT EXISTS stream_state (
    id               INT UNSIGNED    PRIMARY KEY DEFAULT 1,
    mode             ENUM('position','gtid') NOT NULL,
    binlog_file      VARCHAR(255)    NOT NULL DEFAULT '',
    binlog_position  BIGINT UNSIGNED NOT NULL DEFAULT 0,
    gtid_set         TEXT            DEFAULT NULL,
    flavor           VARCHAR(16)     NOT NULL DEFAULT 'mysql' COMMENT 'source flavor: mysql or mariadb; selects the GTID parser on resume',
    events_indexed   BIGINT UNSIGNED NOT NULL DEFAULT 0,
    last_event_time  DATETIME        DEFAULT NULL,
    last_checkpoint  DATETIME        NOT NULL,
    server_id        INT UNSIGNED    NOT NULL,
    bintrail_id      CHAR(36)        NULL DEFAULT NULL,
    source_identity  VARCHAR(64)     DEFAULT NULL COMMENT 'server the checkpoint binlog coordinates belong to: MySQL @@server_uuid, MariaDB server_id:<n> (#2171); binlog file numbers are compared only between checkpoints of one identity; NULL = unknown (older build)',
    binlog_file_identity VARCHAR(64) DEFAULT NULL COMMENT 'identity of the binlog file the checkpoint names (#2172): fde:<creation time>:<server_id> from its FORMAT_DESCRIPTION event; a position-mode resume reads the file under that name again and treats a different identity as a renumbered binary log; NULL = unknown (older build, or not seen yet)',
    gap_lost_at      DATETIME        DEFAULT NULL COMMENT 'when capture permanently lost events (an unfillable binlog gap forced an auto-advance, or a replication slot was lost); never cleared: an operator acknowledges it in gap_acked_at; --reset re-stamps or preserves it',
    gap_lost_detail  TEXT            DEFAULT NULL COMMENT 'human-readable description of the lost gap',
    gap_acked_at     DATETIME        DEFAULT NULL COMMENT 'when an operator acknowledged the loss in gap_lost_at (stopping the source in the console); silences the alarm only: gap_lost_at stays and still refuses a snapshot update or reconstruction whose window spans it; every loss stamp sets this back to NULL; acknowledged iff gap_acked_at >= gap_lost_at',
    source_health    JSON            DEFAULT NULL COMMENT 'latest source-side health snapshot (PostgreSQL: replication-slot wal_status/lag + REPLICA IDENTITY coverage) with an embedded checked_at; serialized payload, source-agnostic column',
    capture_skips    JSON            DEFAULT NULL COMMENT 'per-reason monotonic counters of events the daemon read and chose to drop (#1034): {"<reason>":{"count":N,"last_at":"RFC3339"}}; {} = evaluated and clean; NULL = no skip-aware daemon has written yet',
    caught_up_at     DATETIME(6)     DEFAULT NULL COMMENT 'when capture last had read every change the server it reads from had sent, with every row it keeps from them indexed (#2556), from replication heartbeats; that server is a replica when capture reads a replica; index clock (UTC); NULL = never seen caught up, or an older build',
    dedup_floor_event_id BIGINT UNSIGNED DEFAULT NULL COMMENT 'lower bound on the event_id of every row the next resume-time dedup must delete (#1690), so that DELETE is a PRIMARY range instead of a full scan of binlog_events. Advanced at the same event that advances the coordinate this row persists: the statement/commit/DDL boundary in position mode, the commit in GTID mode. NULL = no floor, which is what an older build wrote and what --reset and the gap auto-advance stamp leave behind; both passes then run unbounded, exactly as before',
    capture_skips_ack JSON           DEFAULT NULL COMMENT 'operator acknowledgement of capture_skips (#1314): {"<reason>":{"count":N,"at":"RFC3339"}}. Written ONLY by an explicit acknowledgement, never by the capture daemon — which is why it cannot live inside capture_skips, a column every checkpoint overwrites. A reason is acknowledged while ack.count >= skips.count, so a new skip raises the alarm again on its own',
    pg_sent_through_lsn BIGINT UNSIGNED DEFAULT NULL COMMENT 'walsender position below which every PostgreSQL commit is indexed (#2746): the newest keepalive position the capture received, saved after every change received before it was indexed; proves coverage on a quiet database; 0 = this run has received none yet; NULL = MySQL, or a capture built before #2746; trusted only while pg_sent_through_at equals last_checkpoint',
    pg_sent_through_at DATETIME DEFAULT NULL COMMENT 'last_checkpoint of the save that wrote pg_sent_through_lsn (#2746), set in the same statement; the position is trusted only while this equals last_checkpoint, so a save by any other writer (an older capture, bintrail-pg reset) makes it stale; NULL with pg_sent_through_lsn',
    pg_capture_from_lsn BIGINT UNSIGNED DEFAULT NULL COMMENT 'where this PostgreSQL capture started reading its source from (#2843): the replication slot position at its first run, so every commit at or after it was delivered to the index unless a loss is on record; written once, kept by every later checkpoint, removed by bintrail-pg reset; lets a fold prove that capture was attached before a snapshot was taken; NULL = MySQL, a capture built before #2843, or a start that could not be read',
    pg_caught_up_source_at DATETIME(6) DEFAULT NULL COMMENT 'the source''s own clock when this PostgreSQL capture was last caught up with it: every change not yet captured then committed after it (the source''s time on a primary, the commit time of the last replayed transaction on a standby)',
    pg_checkpoint_event_id BIGINT UNSIGNED DEFAULT NULL COMMENT 'the newest event at or before binlog_position when a PostgreSQL capture saved it after a transaction ended (#2756): every event up to this one whose position is at or before binlog_position belongs to a transaction delivered whole; rows above it may be a transaction still arriving, or one delivered again after a restart; NULL = none yet, or a MySQL/MariaDB capture',
    loss_record_incomplete_from  DATETIME DEFAULT NULL COMMENT 'when capture permanently lost events that could not be recorded in capture_losses (the account that writes the index may not write it): the start of the oldest such loss; NULL with loss_record_incomplete_until set = unknown, it may reach back to the start of the index. Every reader refuses a window that overlaps from..until as not evaluable. Cleared only by an operator (docs/streaming.md)',
    loss_record_incomplete_until DATETIME DEFAULT NULL COMMENT 'the newest detection of a capture loss that could not be recorded in capture_losses; NULL = every loss was recorded. See loss_record_incomplete_from',
    CONSTRAINT single_row CHECK (id = 1)
) ENGINE=InnoDB`

const ddlIndexState = `CREATE TABLE IF NOT EXISTS index_state (
    binlog_file    VARCHAR(255) PRIMARY KEY,
    file_size      BIGINT UNSIGNED NOT NULL,
    last_position  BIGINT UNSIGNED NOT NULL COMMENT 'last parsed position',
    events_indexed BIGINT UNSIGNED NOT NULL DEFAULT 0,
    status         ENUM('in_progress','completed','failed') NOT NULL,
    started_at     DATETIME NOT NULL,
    completed_at   DATETIME DEFAULT NULL,
    error_message  TEXT     DEFAULT NULL,
    bintrail_id    CHAR(36) NULL DEFAULT NULL,
    INDEX idx_bintrail_id (bintrail_id)
) ENGINE=InnoDB`

// ─── Archive tracking ─────────────────────────────────────────────────────────

const ddlArchiveState = `CREATE TABLE IF NOT EXISTS archive_state (
    id              INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    partition_name  VARCHAR(20) NOT NULL,
    bintrail_id     VARCHAR(36),
    local_path      VARCHAR(1024),
    file_size_bytes BIGINT UNSIGNED,
    row_count       BIGINT UNSIGNED,
    s3_bucket       VARCHAR(255),
    s3_key          VARCHAR(1024),
    s3_uploaded_at  DATETIME,
    min_event_ts    DATETIME DEFAULT NULL COMMENT 'MIN(event_timestamp) of the archived rows; NULL for archives written before #1037 or registered by upload/reconcile. Content-derived pruning: may precede the partition hour label when backfilled events landed in the partition',
    max_event_ts    DATETIME DEFAULT NULL COMMENT 'MAX(event_timestamp) of the archived rows; see min_event_ts (#1037)',
    column_set      VARCHAR(4096) DEFAULT NULL COMMENT 'the archived Parquet file own column set: lowercase, sorted, comma-joined (#1535). NULL = unknown (written before this column, or registered without a footer read); archive reconcile --repair records it, needing --deep on an S3-only archive',
    max_event_id BIGINT UNSIGNED DEFAULT NULL COMMENT 'highest event_id in the archived file, 0 for a file with no rows (#2152). NULL = not recorded (written before this column, or registered without reading the file): a snapshot update then treats the archive as one that may hold a later change',
    max_binlog_file VARCHAR(255) DEFAULT NULL COMMENT 'with max_start_pos: the highest binlog coordinate in the archived file, file by length then name then position (#2152). NULL with max_event_id set = no row carries a coordinate',
    max_start_pos BIGINT UNSIGNED DEFAULT NULL COMMENT 'see max_binlog_file (#2152)',
    archived_at     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uq_partition (partition_name, bintrail_id),
    KEY idx_archived_at (archived_at)
) ENGINE=InnoDB`

// ─── RBAC tables ─────────────────────────────────────────────────────────────

// ddlTableFlags stores named flags on tables or individual columns.
// column_name = ” means the flag applies to the whole table; a non-empty
// value names the specific column that carries the flag.
// This two-level design lets access_rules express both "deny the billing
// table" (table-level flag) and "redact the amount column" (column-level flag)
// using the same flag name with different column_name values.
const ddlTableFlags = `CREATE TABLE IF NOT EXISTS table_flags (
    id          INT UNSIGNED  AUTO_INCREMENT PRIMARY KEY,
    schema_name VARCHAR(64)   NOT NULL,
    table_name  VARCHAR(64)   NOT NULL,
    column_name VARCHAR(64)   NOT NULL DEFAULT '' COMMENT 'empty = table-level flag; non-empty = column-level flag',
    flag        VARCHAR(255)  NOT NULL,
    created_at  DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY idx_unique (schema_name, table_name, column_name, flag),
    INDEX idx_flag (flag)
) ENGINE=InnoDB`

// ddlProfiles stores named access profiles (e.g. "dev", "marketing").
// Profiles are referenced by access_rules to define what flags each profile
// may or may not access. Management is typically done from the web panel;
// the CLI provides the 'bintrail flag' command for DBA use.
const ddlProfiles = `CREATE TABLE IF NOT EXISTS profiles (
    id          INT UNSIGNED  AUTO_INCREMENT PRIMARY KEY,
    name        VARCHAR(255)  NOT NULL,
    description TEXT          DEFAULT NULL,
    created_at  DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY idx_name (name)
) ENGINE=InnoDB`

// ddlAccessRules maps a profile to a flag with an allow/deny permission.
// Combined with table_flags this enables RBAC:
//   - profile "dev" DENY flag "billing"  → dev users cannot see billing table events
//   - profile "marketing" DENY flag "pii" → marketing users see events but pii columns are redacted
const ddlAccessRules = `CREATE TABLE IF NOT EXISTS access_rules (
    id          INT UNSIGNED  AUTO_INCREMENT PRIMARY KEY,
    profile_id  INT UNSIGNED  NOT NULL,
    flag        VARCHAR(255)  NOT NULL,
    permission  ENUM('allow','deny') NOT NULL,
    created_at  DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY idx_profile_flag (profile_id, flag),
    CONSTRAINT fk_access_rules_profile FOREIGN KEY (profile_id) REFERENCES profiles (id) ON DELETE CASCADE
) ENGINE=InnoDB`

// ─── FK constraints ───────────────────────────────────────────────────────────

// schema_name is binary (metadata.FKConstraintsNameCollation, #1839) so two
// source schemas that differ only in case or accent, each with a foreign key
// of the same name, are two keys. Readers that match a typed schema name fold
// it themselves.
const ddlFKConstraints = `CREATE TABLE IF NOT EXISTS fk_constraints (
    snapshot_id              INT UNSIGNED NOT NULL,
    constraint_name          VARCHAR(64)  NOT NULL,
    schema_name              VARCHAR(64)  COLLATE utf8mb4_bin NOT NULL,
    table_name               VARCHAR(64)  NOT NULL,
    column_name              VARCHAR(64)  NOT NULL,
    ordinal_position         INT          NOT NULL,
    referenced_schema_name   VARCHAR(64)  NOT NULL,
    referenced_table_name    VARCHAR(64)  NOT NULL,
    referenced_column_name   VARCHAR(64)  NOT NULL,
    delete_rule              VARCHAR(16)  NOT NULL DEFAULT '' COMMENT 'ON DELETE rule (CASCADE/RESTRICT/SET NULL/NO ACTION); empty for pre-cascade-recovery snapshots',
    update_rule              VARCHAR(16)  NOT NULL DEFAULT '' COMMENT 'ON UPDATE rule; empty for pre-cascade-recovery snapshots',
    PRIMARY KEY (snapshot_id, schema_name, constraint_name, ordinal_position)
) ENGINE=InnoDB`

// ─── DDL tracking ─────────────────────────────────────────────────────────────

const ddlSchemaChanges = `CREATE TABLE IF NOT EXISTS schema_changes (
    id              INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    detected_at     DATETIME NOT NULL,
    binlog_file     VARCHAR(255) NOT NULL,
    binlog_pos      BIGINT UNSIGNED NOT NULL,
    gtid            VARCHAR(255) DEFAULT NULL,
    schema_name     VARCHAR(64) NOT NULL,
    table_name      VARCHAR(64) NOT NULL,
    ddl_type        VARCHAR(50) NOT NULL,
    ddl_query       TEXT NOT NULL,
    snapshot_id     INT UNSIGNED DEFAULT NULL COMMENT 'auto-snapshot after DDL; NULL when not taken (file mode or snapshot failure)',
    INDEX idx_detected_at (detected_at),
    INDEX idx_schema_table (schema_name, table_name)
) ENGINE=InnoDB`

// ─── Capture ownership ────────────────────────────────────────────────────────

// ddlCaptureOwner is the run of a capture that may save the position in
// stream_state (#3114). A capture run writes a new token here when it starts,
// before it reads the saved position, and a position save checks the token in
// the same index transaction, holding this row, so a save that an earlier run
// sent and that reaches the index after a newer run started changes nothing.
// One row, like stream_state, and source-neutral: the PostgreSQL capture uses
// it today, and any capture that writes stream_state can.
const ddlCaptureOwner = `CREATE TABLE IF NOT EXISTS capture_owner (
    id         TINYINT UNSIGNED NOT NULL PRIMARY KEY,
    owner      CHAR(32) NOT NULL COMMENT 'the token of the capture run that may save the position in stream_state (#3114); each run writes a new one when it starts, and a save that names another changes nothing',
    claimed_at DATETIME(6) NOT NULL COMMENT 'when that run claimed it (UTC)',
    CONSTRAINT capture_owner_one_row CHECK (id = 1)
) ENGINE=InnoDB`

// ─── Capture losses ───────────────────────────────────────────────────────────

// ddlCaptureLosses keeps every permanent capture loss, each with the stretch of
// time its events can lie in. stream_state.gap_lost_at holds one moment, the
// newest detection, which a later loss overwrites; the readers that decide
// whether a time window is complete (reconstruct, verify, export, the MCP
// tool, the console) read this table instead, next to that register.
//
// One row per incident. incident_key is the hash of lost_from and detail, so a
// capture that detects the same loss again (a lost PostgreSQL replication slot,
// retried by the supervisor; a gap re-detected after the checkpoint save
// failed) extends lost_at on the same row instead of adding one. Source-neutral:
// every source family writes it.
const ddlCaptureLosses = `CREATE TABLE IF NOT EXISTS capture_losses (
    id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    lost_from    DATETIME        DEFAULT NULL COMMENT 'where the lost events can start: the oldest of stream_state.last_event_time, last_checkpoint and (MySQL) the oldest event the index held past the saved position when the loss was recorded; NULL = unknown, so the loss may reach back to the start of the index',
    lost_at      DATETIME        NOT NULL COMMENT 'when the loss was last detected (index clock, UTC), or for a bintrail-pg reset when the next capture started; the lost events come before it',
    detected_at  DATETIME        NOT NULL COMMENT 'when the loss was first detected (index clock, UTC); never moved by a later detection of the same loss',
    detail       TEXT            DEFAULT NULL COMMENT 'human-readable description of the loss, as stream_state.gap_lost_detail had it',
    closed_at    DATETIME        DEFAULT NULL COMMENT 'for a bintrail-pg reset''s loss: when the capture after the reset started reading its new slot, which is where the loss ends; a closed row is never extended again; NULL for every other loss',
    incident_key CHAR(64)        NOT NULL COMMENT 'SHA-256 of lost_from and detail: a repeated detection of one loss updates its row',
    UNIQUE KEY uk_incident (incident_key),
    INDEX idx_lost_at (lost_at)
) ENGINE=InnoDB`
