package console

import (
	"context"
	"errors"
)

// This file defines the seam between the console (which renders and gates the
// monitoring surface) and the control-plane supervisor (which actually runs
// streams). The supervisor lives in cmd/bintrail and is wired in ONLY by
// `bintrail-console watch` — the write-capable daemon. The standalone
// read-only console never constructs one, so every monitor verb refuses
// there at the endpoint, mirroring how reconstruct gates on
// baselineConfigured.

// DoctorCheck is one preflight check result, JSON-shaped for the UI's
// remediation cards. Status is pass|fail|warn|skip.
type DoctorCheck struct {
	Name        string `json:"name"`
	Status      string `json:"status"`
	Detail      string `json:"detail,omitempty"`
	Remediation string `json:"remediation,omitempty"`
	// Kind, Subjects and Statements are the doctor's typed finding (#1803):
	// a fixed word a screen switches on, the things it names (privileges,
	// tables, a setting), and for tables without a key one statement each.
	// See internal/doctor/kind.go for the set. Empty on a pass.
	Kind       string   `json:"kind,omitempty"`
	Subjects   []string `json:"subjects,omitempty"`
	Statements []string `json:"statements,omitempty"`
	// Light is the question the Connect screen's step 3 draws this check
	// under (doctor.Lights: reach, login, rows, permissions, keys, other).
	Light string `json:"light,omitempty"`
	// Optional marks a warn about something capture works fine without
	// (doctor.CheckResult.Optional). The screens fold it under "Optional
	// improvements", outside the warning count.
	Optional bool `json:"optional,omitempty"`
}

// DoctorReport aggregates the preflight checks for one source.
type DoctorReport struct {
	Checks   []DoctorCheck `json:"checks"`
	Passed   int           `json:"passed"`
	Failed   int           `json:"failed"`
	Warnings int           `json:"warnings"`
	Skipped  int           `json:"skipped"`
	// Optional counts the optional warns, which are NOT in Warnings: a start
	// with only these is not a start "with warnings".
	Optional int `json:"optional"`
	// FixBlock is, for a PostgreSQL source with a failed check, one block to
	// paste in a terminal (pgstreamrun.FixBlock), and FixNotes what is left
	// to the person. DBTrail runs none of it.
	FixBlock string   `json:"fix_block,omitempty"`
	FixNotes []string `json:"fix_notes,omitempty"`
}

// MonitorStatus is the supervisor's view of one entry's stream.
type MonitorStatus struct {
	// State: "stopped" | "pending" | "running" | "stalled" | "lost_position"
	// | "failed".
	//   - "pending" covers launch through the stream's first checkpoint —
	//     connecting, snapshotting, discovering the start position. Only a
	//     saved checkpoint (or indexed batch) flips it to "running" (#407).
	//   - "stalled" and "lost_position" are running variants derived at read
	//     time: the stream goroutine is alive, but it has made no progress
	//     for several minutes (stalled) or an unfillable binlog gap forced
	//     it to skip permanently lost events (lost_position — durable,
	//     persisted in stream_state, re-hydrated on Start, cleared only by
	//     an explicit Stop).
	//   - "failed" carries LastError; the supervisor keeps retrying with
	//     backoff — "unhealthy, recovering", not terminal — unless the
	//     circuit breaker gave up after hours of continuous crash-looping
	//     (the message says so; Start re-arms it). A MySQL or MariaDB stream
	//     that has received nothing from its source for two heartbeat periods
	//     also reads "failed" with Retrying, derived at read time (#3549): its
	//     run is alive and its replication client reconnects by itself, so
	//     the stored state stays running (or pending), and Since is when the
	//     stream last received anything.
	State     string `json:"state"`
	LastError string `json:"last_error,omitempty"`
	// Since is when the underlying STORED state was entered (RFC3339), empty
	// for stopped. For the derived stalled/lost_position presentations it
	// still reflects the running transition, not when the stream stalled or
	// lost its position. For the derived "failed" of a stream cut off from
	// its source it is when the stream last received anything.
	Since string `json:"since,omitempty"`
	// SourceConnected: the latest run's stream opened the source connection
	// (#1606). It resets when a run starts, and keeps that run's value while
	// the run waits to retry or after it stops.
	SourceConnected bool `json:"source_connected,omitempty"`
	// CaptureConnected: the latest run's stream opened the connection it
	// captures with. For the MySQL family that is the replication
	// connection, which opens after the one behind SourceConnected and can
	// be refused on its own; for PostgreSQL the two are set together. Not
	// in the API: a change of the source login reads it.
	CaptureConnected bool `json:"-"`
	// Retrying: a failed state the supervisor will retry on its own after a
	// backoff. False for a failure it gave up on and for a Start that failed
	// while setting up, which both wait for Start (#1606).
	Retrying bool `json:"retrying,omitempty"`
	// Phase names a long startup step the stream is inside right now, so
	// "pending" can say WHICH part of starting up it is stuck on (#1690).
	// "resume_cleanup": the pre-capture delete of events a replayed window
	// would re-index, minutes of work on a large index.
	// "resume_cleanup_waiting": that delete has not started, because one from
	// an earlier run is still executing on the index server (#1708).
	// Empty whenever no such step is running — including between retries and
	// for a stream that never reached one.
	Phase string `json:"phase,omitempty"`
	// PhaseDetail qualifies Phase in a few words, for display only. For
	// "resume_cleanup_waiting" (#1708) it names the earlier cleanup being
	// waited on: "connection 812, running for 14m0s". Empty with Phase.
	PhaseDetail string `json:"phase_detail,omitempty"`
	// ErrorCode names the cause of a "failed" state for the causes a screen
	// acts on (MonitorErr*). Empty for every other failure, which LastError
	// describes. A screen decides on this and never on LastError's text.
	ErrorCode string `json:"error_code,omitempty"`
	// FlavorWarning, when set, says the server contradicts the Source type
	// saved with its entry. Capture follows the server; this is a warning to
	// show, never a failure.
	FlavorWarning string `json:"flavor_warning,omitempty"`
}

// MonitorErrEarlierCleanup is the ErrorCode of a start that waited its whole
// ceiling for a cleanup an earlier run left executing on the index server
// (#1708).
const MonitorErrEarlierCleanup = "earlier_cleanup_running"

// MonitorErrSameReplicationID is the ErrorCode of a stream the source dropped
// because another reader connected with the same replication server id. The
// source keeps one reader per id, so two of them disconnect each other in
// turn for as long as both run.
const MonitorErrSameReplicationID = "same_replication_id"

// MonitorErrSourceLost is the ErrorCode of a MySQL or MariaDB stream that has
// received nothing from its source for two heartbeat periods (#3549). Its run
// is alive and its replication client reconnects by itself, so the stored
// state stays running: Start does nothing for it, and Stop is what ends it.
const MonitorErrSourceLost = "source_lost"

// MonitorErrSourceLogin is the ErrorCode of a stream the source refused for
// its user or its permissions: a wrong password, a user that does not exist,
// or a missing privilege (MySQL and MariaDB 1044, 1045 and 1227 when the
// capture opens its connections to the source, never the index's;
// PostgreSQL 28P01, 28000 and 42501, which is also a role without
// REPLICATION).
const MonitorErrSourceLogin = "source_login_refused"

// ErrCaptureStillStopping is RestartCapture's answer when the stream did not end
// in time: capture starts again by itself, with what is saved, once it has.
var ErrCaptureStillStopping = errors.New("the capture is still stopping; it starts again by itself, with the login saved now, once it has")

// ErrCaptureLockWaiting is RestartCapture's answer for a capture that waits for
// its capture lock on the index: the run that holds it is the one capturing,
// so nothing is restarted.
var ErrCaptureLockWaiting = errors.New("this server's capture is waiting for its lock on the index, which another run holds, so it was not restarted; it starts by itself, with the login saved now, once it holds the lock")

// MonitorController is the control-plane supervisor as the console sees it.
// All methods must be safe for concurrent use. Errors returned to handlers
// are written into HTTP responses — implementations must pre-scrub DSN
// secrets out of them.
type MonitorController interface {
	// DeriveIndexDSN returns the index DSN a monitored entry should use — a
	// dedicated per-source database on the daemon's index MySQL server. It
	// does not create anything; Start does.
	DeriveIndexDSN(entryID string) (string, error)
	// Doctor runs the preflight checks against the entry's source (and its
	// index DSN, which may not exist yet — that is a pass, init creates it).
	Doctor(ctx context.Context, e ServerEntry) (*DoctorReport, error)
	// DoctorUnsaved runs the source half of those checks for a server that is
	// not saved yet (#1767), the web interface's Test connection on a new
	// server. It writes nothing anywhere: the index checks are left out (the
	// write-access one creates a probe database), and the first schema
	// snapshot counts as pending, since a new server's index does not exist.
	DoctorUnsaved(ctx context.Context, e ServerEntry) (*DoctorReport, error)
	// Start provisions the entry's index database (CREATE DATABASE + tables +
	// schema migration — the supervisor is a WRITER, the same role the cmd
	// layer plays for the boot DSN, so the console's never-migrates invariant
	// holds) and launches the supervised stream. Idempotent for an already
	// running entry. ctx bounds only the synchronous provisioning; the stream
	// itself lives on the daemon's lifecycle.
	Start(ctx context.Context, e ServerEntry) error
	// Stop cancels the entry's stream and releases its advisory lock.
	// Idempotent for an already stopped entry.
	Stop(ctx context.Context, entryID string) error
	// RestartCapture ends entry id's stream and starts it again with what the
	// registry holds, from its saved position. Unlike Stop it acknowledges no
	// recorded capture loss. It does nothing for an entry whose capture is not
	// wanted. After an error it keeps trying to start in the background.
	RestartCapture(ctx context.Context, id string) error
	// Status reports the entry's current monitor state.
	Status(entryID string) MonitorStatus
}

// NewEntryDiscarder is implemented by a supervisor that can take back what a
// failed first Start provisioned for an entry created in the same request:
// its job slot and the per-server index database Start may already have
// created. Optional, and checked with a type assertion, so MonitorController
// does not grow a method every implementation must carry; only the Connect
// check's rollback calls it (#1803).
type NewEntryDiscarder interface {
	DiscardNew(ctx context.Context, e ServerEntry) error
}
