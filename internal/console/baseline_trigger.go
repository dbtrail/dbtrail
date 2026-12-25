package console

import (
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// ErrBaselineRunning is returned by BaselineController.Trigger when a baseline
// for that server is already in flight (one at a time per server). The handler
// maps it to 409 Conflict.
var ErrBaselineRunning = errors.New("a baseline is already running for this server")

// BaselineController runs a baseline snapshot for a monitored server entirely
// in-process — dump → convert → upload — so the console never shells a sibling
// container and never mounts the docker socket (#613). It is wired in ONLY by
// `bintrail-console watch` when the operator opts in
// (BINTRAIL_CONSOLE_BASELINE_TRIGGER=1); nil on the standalone read-only
// console, where the endpoint refuses with 403 — mirroring how MonitorController
// gates the monitor verbs.
type BaselineController interface {
	// Trigger starts a baseline in the background and returns immediately.
	// Returns ErrBaselineRunning if one is already running for req.ServerID.
	Trigger(req BaselineRequest) error
	// Status reports the latest known state for a server (idle if never run in
	// this process — the durable record is the snapshot itself, listed by
	// /api/baselines).
	Status(serverID string) BaselineStatus
}

// BaselineRefreshReporter reports the daemon's periodic baseline refresh
// (#1171). Deliberately a SEPARATE interface from BaselineController, wired from
// a separate Config field, because the two features are independently opt-in:
// the manual dump needs mydumper and BINTRAIL_CONSOLE_BASELINE_TRIGGER=1, while
// a refresh needs neither — it exists precisely so a fresher baseline does not
// require a dump. Folding the report into BaselineController would gate the
// refresh behind the dump's opt-in, or (worse) un-gate the Create-baseline
// button for anyone who enabled only the refresh.
//
// nil when the daemon runs no refresh loop.
type BaselineRefreshReporter interface {
	// RefreshStatus reports the latest periodic refresh for a server, or state
	// "idle" when none has run here. Kept apart from BaselineController.Status
	// because the two answer different questions — "did my dump work" and "is my
	// baseline still moving forward on its own" — and one shared slot would let
	// a manual dump erase the evidence that the automatic refresh has been
	// failing for a week.
	RefreshStatus(serverID string) BaselineStatus
}

// BaselineRequest is the in-process job description the endpoint hands the
// controller. The source DSN (a secret) stays inside the process — it is never
// written to disk or serialized to any HTTP response.
type BaselineRequest struct {
	ServerID   string
	ServerName string
	SourceDSN  string
	// SourceSSL is how the full read connects to the source, its pre-checks
	// and mydumper alike: the entry's SourceSSL, the TLS capture uses (#1996).
	SourceSSL config.SSL
	Schemas   []string
	// LocalDir is the per-server baseline directory (entry.BaselineDir): the
	// snapshot is written there. Required since #2431; empty is refused.
	LocalDir string
	// S3 is the per-server baseline S3 prefix (entry.BaselineS3, s3://…). When
	// set, the snapshot is uploaded there too. Region/credentials come from
	// the ambient AWS chain (env / ~/.aws / IAM role), like the rest of the
	// console's S3 access.
	S3 string
	// Flavor selects the baseline producer: "postgres" runs internal/pgbaseline
	// (COPY + the slot's pgoutput anchor); anything else runs mydumper. Plain
	// strings keep internal/console pgx-free (the read-layer dependency guard).
	Flavor string
	// Slot / Publication are the PostgreSQL replication slot and publication
	// (postgres flavor only); the producer stamps the snapshot at the slot's
	// consistent-point LSN so Time-travel/reconstruct can replay deltas from it.
	// Empty for MySQL/MariaDB.
	Slot        string
	Publication string
	// Trigger is stamped onto the run's history record:
	// BaselineRunTriggerScheduled when the backup schedule started this job,
	// empty for the Create backup button.
	Trigger string
	// Why is the reason the backup schedule chose a FULL backup for this
	// run (#1604), persisted on the run record so the page can say what was
	// missing; empty for a manual backup.
	Why string
	// IndexDSN is the server's index. The dump reads its high-water mark
	// before it starts, so the update that follows this full backup is
	// measured (#1737); empty means no mark is read.
	IndexDSN string
	// Journal, when set, is told about every directory the run creates,
	// after it is known to be the run's own and before data goes into it
	// (#2180), so a daemon that starts after this one was killed can find and
	// remove it. Set by the supervisor for the run; nil means no journal.
	Journal BaselineDirJournal
}

// BaselineDirJournal receives the directories a snapshot run creates: name,
// directly under root. Implementations are nil-safe and never fail the run.
type BaselineDirJournal interface {
	Created(root, name string)
}

// BaselineRequestFor builds the in-process job description for a registry
// entry. One constructor for the button and the schedule, so the two can
// never dump a different schema set or destination for the same server.
func BaselineRequestFor(e ServerEntry) BaselineRequest {
	return BaselineRequest{
		ServerID:    e.ID,
		ServerName:  e.Name,
		SourceDSN:   e.SourceDSN,
		SourceSSL:   e.SourceSSL(),
		Schemas:     splitSchemas(e.Schemas),
		LocalDir:    e.BaselineDir,
		S3:          e.BaselineS3,
		Flavor:      e.SourceFlavor(),
		Slot:        e.SourceSlot,
		Publication: e.SourcePublication,
		IndexDSN:    e.DSN,
	}
}

// baselineTriggerPrecheck is the per-server validation a full backup needs
// before it can start: a source to read, a destination for the snapshot, and
// for PostgreSQL the slot and publication the producer anchors on. Shared by
// the Create backup endpoint and the schedule checker, so a schedule is
// refused (and later reported) with exactly the words the button would use.
func baselineTriggerPrecheck(e ServerEntry) error {
	if e.SourceDSN == "" {
		return errors.New("this server has no source configured; set the source connection first")
	}
	if !hasOwnBackupLocation(e) {
		return NoLocalFolderError()
	}
	if pgSourceIncomplete(e) {
		return errors.New("this PostgreSQL server has no replication slot/publication configured; set them first (Edit → Source)")
	}
	return nil
}

// hasOwnBackupLocation: the server has a local snapshot folder of its own,
// the one a console-created snapshot writes to. Since #2431 an S3 location
// alone is not one: every server keeps its snapshots on this machine, with
// S3 beside it. Since #1684 no daemon-wide default fills it in (a server that
// relied on one was given it as its own at upgrade). The precheck and the
// Getting started list's reason call it, and the Snapshots page strip
// (snapshotHero in app.js) repeats the same emptiness test, so change them
// together.
func hasOwnBackupLocation(e ServerEntry) bool {
	return strings.TrimSpace(e.BaselineDir) != ""
}

// NoLocalFolderError refuses a snapshot for a server with no local folder
// (#2431). The same words for the button, the schedule and the daemon.
func NoLocalFolderError() error {
	return errors.New("this server has no local snapshot folder: every server keeps its snapshots on this machine, " +
		"with S3 beside it when set, so give it a Local folder first" + onPage(PageSnapshots))
}

// pgSourceIncomplete: a PostgreSQL server with no replication slot or
// publication, which the server form refuses to save. Neither capture nor a
// backup can run for it.
func pgSourceIncomplete(e ServerEntry) bool {
	return e.IsPostgres() && (e.SourceSlot == "" || e.SourcePublication == "")
}

// BaselineStatus is the pollable state of a server's most recent baseline job.
// BaselineRestorer runs an operator-chosen point-in-time restore: fold the
// snapshot at-or-before At forward through the index's deltas and publish the
// result as a NEW discoverable snapshot in the same baseline store (the
// backups page's PITR action). Deliberately a separate interface from
// BaselineController and BaselineRefreshReporter: the three features are
// independently wired, and deriving one from another has already produced a
// daemon that refused to start (#1171's lesson).
type BaselineRestorer interface {
	// TriggerRestore starts the restore asynchronously. ErrBaselineRunning
	// when another baseline job for the server is in flight.
	TriggerRestore(req BaselineRestoreRequest) error
	// RestoreStatus reports the last restore for a server (idle if none).
	RestoreStatus(serverID string) BaselineStatus
}

// BaselineRestoreRequest identifies the server and the instant to restore to.
type BaselineRestoreRequest struct {
	ServerID   string
	ServerName string
	IndexDSN   string
	// BaselineDir is the server's own local directory: where the fold WRITES,
	// and where it reads the backup to fold from when BaselineS3 is empty.
	BaselineDir string
	// BaselineS3 is the server's configured S3 destination, or empty. When
	// set, the backup to fold from is looked for in the bucket (the
	// BaselineFoldSource rule) and the finished snapshot is uploaded there, so the restore
	// behaves like the scheduled update on the same server (#1541). Before it
	// was carried, the restore listed the local directory alone, which on an
	// S3-backed server holds only what this daemon folded since it started,
	// and refused with "no snapshot exists" while the bucket held dozens.
	BaselineS3 string
	At         time.Time
	// CarryForwardUnchanged is the effective setting the console resolved for
	// this restore. A restore is the same fold the refresh performs, into the
	// same store, so it honours the same operator choice; leaving it out is
	// how the two silently diverged.
	CarryForwardUnchanged bool
}

type BaselineStatus struct {
	// State: idle | running | succeeded | failed, plus two terminal states
	// only a sql-export build reaches once its staged files are gone —
	// downloaded (the archive reached a client) and expired (the download
	// deadline passed, or the files were removed from under it).
	State      string `json:"state"`
	Since      string `json:"since,omitempty"`
	FinishedAt string `json:"finished_at,omitempty"`
	LastError  string `json:"last_error,omitempty"`
	// Failure is why a full read failed, as data, when it is a cause the page
	// can explain in plain words (#1986); nil otherwise and on success.
	Failure *SnapshotFailure `json:"failure,omitempty"`
	// Published: this run left a complete snapshot in the server's local
	// directory. Normally that is just State == "succeeded", but the two
	// diverge on one failure — the fold finished and marked the snapshot and
	// only the upload to the backup destination failed (#1539) — and that is
	// exactly the case where asking "did it fail?" gives the wrong answer to
	// "is a snapshot still owed?".
	Published bool `json:"published,omitempty"`
	// Uploading: the snapshot is published locally and its copy to the backup
	// destination is still in flight (#1725). The server's job slot is
	// already free; Uploaded is filled in when the copy completes.
	Uploading bool `json:"uploading,omitempty"`
	// SendingHeld: the refresh slot is held only to send to S3 a snapshot
	// the upload interval (#2596) kept on this machine. No update is
	// running and none will publish: a quiet cycle, or a slot the schedule
	// skipped (#2659), found that snapshot's upload due. The page says that
	// instead of "refresh running"; the slot is busy all the same.
	SendingHeld bool `json:"sending_held,omitempty"`
	// Swept counts OTHER local snapshots a full backup sent to the destination
	// because the destination lacked them (a refresh whose upload failed).
	Swept  int `json:"swept,omitempty"`
	Tables int `json:"tables,omitempty"`
	// ViewsSkipped counts the views the source held when it was read in full.
	// A view has no rows of its own, so it is not in the snapshot; the daemon
	// log names each one.
	ViewsSkipped int `json:"views_skipped,omitempty"`
	// LeftOutTables names the tables a full read left out of its snapshot
	// because their real name cannot be read back from the dump or stored
	// (#2006), up to RefusedTablesCap, with why (Verdict "left-out");
	// LeftOutTablesOmitted counts the rest, and every name withheld from a
	// session with a data profile.
	LeftOutTables        []RefusedTable `json:"left_out_tables,omitempty"`
	LeftOutTablesOmitted int            `json:"left_out_tables_omitted,omitempty"`
	// Carried counts tables published by reusing the previous snapshot's file
	// rather than folding them again (refresh and restore only). It is the
	// ONLY confirmation the operator gets that the reuse setting did anything:
	// without it a run that reused every file and a run that rewrote every
	// file report identically.
	Carried int `json:"carried,omitempty"`
	// ChainFaults: see BaselineRunRecord.ChainFaults.
	ChainFaults int `json:"chain_faults,omitempty"`
	// StagedRewrites (refresh only, #3681) counts the tables this run took
	// from a rewrite the background job prepared, in place of rewriting
	// them itself. They are among the refreshed tables, not the reused ones.
	StagedRewrites int `json:"staged_rewrites,omitempty"`
	// CarriedCopied narrows Carried to the reuses that fell back to a full
	// byte copy (no hard link, so no disk saved). Without the split the UI
	// confirmed a disk saving the daemon log denied (#1578).
	// S3Copied counts tables copied inside S3 from the previous snapshot
	// instead of being written (#2212, a server whose snapshots go only to
	// S3). Apart from Carried: nothing was written, and no disk is involved.
	S3Copied      int   `json:"s3_copied,omitempty"`
	CarriedCopied int   `json:"carried_copied,omitempty"`
	Rows          int64 `json:"rows,omitempty"`
	// Bytes is the finished artifact's on-disk weight (sql-export builds
	// only) — the UI's download confirm and Ready line read it.
	Bytes    int64 `json:"bytes,omitempty"`
	Uploaded int   `json:"uploaded,omitempty"`
	// SourceNote (restore only, #2691) says the restore started from this
	// server's local folder instead of its S3 location, and why: the bucket
	// held no snapshot at or before the moment, or could not be read. Empty
	// when the restore read where it normally reads.
	SourceNote string `json:"source_note,omitempty"`
	// At is the anchor instant of a refresh or restore run (RFC3339 UTC): the
	// moment the published snapshot represents, which is also its directory
	// name. A sql-export build stamps it too (the instant the dump
	// represents; it publishes no snapshot). Empty on dump jobs (the anchor
	// is chosen mid-run).
	At string `json:"at,omitempty"`
	// CheckedAt (periodic refresh only, RFC3339 UTC) is when a refresh cycle
	// for this server last ended, whether it produced a snapshot or found
	// nothing to fold. A cycle with nothing to fold writes no status and no
	// run record, so without this a quiet server and a refresh loop that
	// stopped report the same last run. It describes the loop, not the run:
	// every other field here still belongs to the last run that happened.
	CheckedAt string `json:"checked_at,omitempty"`
	// ExpiresAt (sql-export builds only, RFC3339 UTC) is when a finished
	// build is removed from the daemon's disk unless downloaded first; the
	// Snapshots page shows it as the download deadline.
	ExpiresAt string `json:"expires_at,omitempty"`
	// DownloadedAt (sql-export builds only, RFC3339 UTC) stamps the
	// download that consumed the build.
	DownloadedAt string `json:"downloaded_at,omitempty"`
	// StagingError (sql-export builds only) says why the staged files are
	// still on disk when they should not be (a removal that failed and is
	// retried every minute) or why they could not be read. Empty when fine.
	StagingError string `json:"staging_error,omitempty"`
	// RemovalOwed (sql-export builds only) is true while THIS build's own
	// removal has been decided and has not succeeded yet: its files are
	// still on disk but it is no longer downloadable. A StagingError about
	// a previous build (one this build's start could not clear) leaves it
	// false, and the build stays downloadable.
	RemovalOwed bool `json:"removal_owed,omitempty"`
	// Refused counts tables a refresh declined to fold (gap / schema change).
	// A refresh that refuses every table is not a failure of the daemon — it is
	// a correct fail-closed verdict — so it reports succeeded=false with this
	// count rather than an opaque error.
	Refused int `json:"refused,omitempty"`
	// RefusedTables names the tables behind Refused, each with its verdict and
	// reason (#1653), up to RefusedTablesCap; RefusedTablesOmitted counts the
	// ones past the cap. Both are empty on a run whose failure was not a
	// table's (no snapshot to start from, an index that did not answer), and
	// for a session with a data profile. Refused stays the count either way.
	RefusedTables        []RefusedTable `json:"refused_tables,omitempty"`
	RefusedTablesOmitted int            `json:"refused_tables_omitted,omitempty"`
	// NewTables (#1993, refresh only) names the tables in the source's scope
	// that the PUBLISHED snapshot does not hold, because they were created
	// after the snapshot the update started from: an update folds changes
	// onto the tables it already has, so a new table has nothing to fold
	// onto. Up to RefusedTablesCap names; NewTablesOmitted counts the rest.
	// Empty on a run that published nothing (its fallback full read holds
	// every table) and for a session with a data profile.
	//
	// NewTablesUnchecked says why the source could not be asked for its
	// tables. A non-empty value means "not known", never "none": an empty
	// list beside it is not a finding.
	NewTables          []string `json:"new_tables,omitempty"`
	NewTablesOmitted   int      `json:"new_tables_omitted,omitempty"`
	NewTablesUnchecked string   `json:"new_tables_unchecked,omitempty"`
	// NewTablesAction is what the daemon decided to do about NewTables, so
	// the page never promises a full read that is not coming (one of the
	// NewTablesAction* values; empty on a record from before it, or on an
	// update whose snapshot did not reach its destination).
	// NewTablesActionReason carries the gate's refusal for
	// NewTablesActionNotPossible.
	NewTablesAction       string `json:"new_tables_action,omitempty"`
	NewTablesActionReason string `json:"new_tables_action_reason,omitempty"`
	// NewTablesSnapshot (live status only, RFC3339) is the snapshot the list
	// describes: the last update that published. A later update that fails
	// keeps the list, because the newest copy still lacks those tables.
	NewTablesSnapshot string `json:"new_tables_snapshot,omitempty"`
	// TooManyChanges: the run refused for too many changed rows
	// (reconstruct.ErrTouchedRowBudget, #1107): one of a table's on-disk groups
	// of changes passed the per-table limit, or a table with no backup passed
	// the limit itself. The next automatic
	// refresh starts from the same backup over a longer window and would be
	// refused again, so the page asks for a full backup instead of promising
	// a retry.
	TooManyChanges bool `json:"too_many_changes,omitempty"`
	// DiskRefused: the run stopped for disk space (#1614), refused before a
	// file it could not hold, or a write that found the disk full. A scheduled update refused this way must NOT
	// fall back to a full backup: that one writes into the same directory.
	DiskRefused bool `json:"disk_refused,omitempty"`
	// DiskCheck and DiskNote (full reads of MySQL/MariaDB only, #1938): the
	// free-space check taken before mydumper starts. DiskCheck is "ok",
	// "low" (room for the dump, maybe not for the dump plus its Parquet copy;
	// the read ran anyway), "tight" (a "low" whose read wrote its snapshot:
	// it fit, and the note is about the next read) or "unchecked" (the check could not run, or could
	// not vouch for its sizes because some tables are stored compressed; the
	// read went ahead). DiskNote is the sentence to show. A refusal is a
	// failed run with DiskRefused set and the reason in LastError, and
	// carries neither. Set while the read is still running.
	DiskCheck string `json:"disk_check,omitempty"`
	DiskNote  string `json:"disk_note,omitempty"`
	// TransportNote (full reads of MySQL/MariaDB only, #1996): set when the
	// read reached the source WITHOUT encryption, saying why ("read without
	// encryption: the source offers no TLS (TLS mode preferred)"); empty
	// for an encrypted read. Set while the read is still running.
	TransportNote string `json:"transport_note,omitempty"`
	// ForeignSource: the job was refused because the snapshot it would build
	// on was written by another writer, or its writer could not be told
	// (#1684). The schedule does not answer it with a full read: that would
	// publish into the same shared location.
	ForeignSource bool `json:"foreign_source,omitempty"`
	// Progress (full reads only, #3442) is how far the read has got, while it
	// runs; nil before the first measurement and once it has ended.
	Progress *ReadProgress `json:"progress,omitempty"`
}

// handleBaselineTrigger enqueues an in-process baseline for the selected server.
// Gating, in order: the feature must be enabled (control-plane + opt-in), the
// entry must be a real registry server with a source configured AND a local
// snapshot folder (since #2431 an S3 location alone is not one; it is kept
// beside the folder, not instead of it). Every refusal carries a code
// (registration_copy.go).
//
// With the registration token, two more rules: the source must be inside the
// cluster, checked right after the server is found (as on PUT
// /api/servers/{id}/route), and the server must have no snapshot yet
// (registrationSnapshotRefusal), checked last, after everything that reads
// nothing. Each of its refusals is logged (registrationRefused), and its 202
// is a short view of the read's state.
func (s *Server) handleBaselineTrigger(w http.ResponseWriter, r *http.Request) {
	registration := authKindFrom(r.Context()) == authKindRegistration
	id := r.PathValue("id")
	name := ""
	refuse := func(status int, msg, code string) {
		if registration {
			registrationRefused(w, r, status, msg, code, name, id)
			return
		}
		writeJSONErrorCode(w, status, msg, code)
	}
	if s.baselineCtrl == nil {
		refuse(http.StatusForbidden,
			"snapshot creation from the web interface is not enabled; start the DBTrail service with BINTRAIL_CONSOLE_BASELINE_TRIGGER=1", codeBaselineTriggerOff)
		return
	}
	// requireMonitorEntry's checks, with codes.
	if s.monitorCtrl == nil {
		refuse(http.StatusForbidden, readOnlyConsoleRefusal, codeReadOnlyConsole)
		return
	}
	if id == bootServerID {
		refuse(http.StatusConflict,
			"the command-line server is already streamed by this process; monitor verbs apply to registry servers", codeBootServer)
		return
	}
	e, ok := s.cm.reg.Get(id)
	if !ok {
		refuse(http.StatusNotFound, ErrUnknownServer.Error(), codeUnknownServer)
		return
	}
	name = e.Name
	// The registration token reads into the copy only a source it could have
	// added: one inside the cluster (registration_token.go). A server with no
	// source goes on to the precheck's 400 no_source.
	if registration && e.SourceDSN != "" && !registrationMayUseSource(w, r, e) {
		return
	}
	if err := baselineTriggerPrecheck(e); err != nil {
		refuse(http.StatusBadRequest, err.Error(), baselinePrecheckCode(e))
		return
	}
	// A location another server writes too is refused (#1684): the snapshot
	// would land beside theirs with nothing saying whose it is.
	if err := s.cm.reg.WriteRefusal(e); err != nil {
		refuse(http.StatusConflict, err.Error(), codeSharedLocation)
		return
	}
	req := BaselineRequestFor(e)
	if registration {
		if status, msg, reason := s.registrationSnapshotRefusal(r.Context(), e); status != 0 {
			refuse(status, msg, reason)
			return
		}
		req.Trigger = BaselineRunTriggerRegistration
	}

	if err := s.baselineCtrl.Trigger(req); err != nil {
		if errors.Is(err, ErrBaselineRunning) {
			refuse(http.StatusConflict, err.Error(), baselineBusyCode(err))
			return
		}
		msg := err.Error()
		if registration {
			// The real error is for the log: it can name the source or a
			// setting the token has no part in.
			slog.Warn("console: full read could not start (registration token)", "server", name, "id", id, "error", msg)
			msg = registrationStartFailedMessage
		}
		refuse(http.StatusInternalServerError, msg, codeBaselineStartFailed)
		return
	}
	st := s.baselineCtrl.Status(e.ID)
	var view any = withholdRefusedTables(r, st)
	if registration {
		view = registrationBaselineDTO{State: st.State, Since: st.Since}
		slog.Info("console: full read into the copy started with the registration token", "actor", registrationTokenActor, "server", e.Name, "id", e.ID, "remote", r.RemoteAddr)
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"baseline": view})
}

// handleBaselineStatus reports the latest baseline job state for the selected
// server (for the frontend to poll while a run is in flight).
func (s *Server) handleBaselineStatus(w http.ResponseWriter, r *http.Request) {
	if s.baselineCtrl == nil {
		writeJSONError(w, http.StatusForbidden,
			"snapshot creation from the web interface is not enabled; start the DBTrail service with BINTRAIL_CONSOLE_BASELINE_TRIGGER=1")
		return
	}
	e, ok := s.requireMonitorEntry(w, r.PathValue("id"))
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"baseline": withholdRefusedTables(r, s.baselineCtrl.Status(e.ID))})
}

// splitSchemas parses a comma-separated schema filter into a trimmed,
// empty-free slice (nil for an empty string = all schemas).
func splitSchemas(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if t := strings.TrimSpace(part); t != "" {
			out = append(out, t)
		}
	}
	return out
}

// handleBaselineRestore enqueues a point-in-time restore for the selected
// server: POST /api/servers/{id}/baseline/restore {"at": "YYYY-MM-DD HH:MM:SS"}.
// The result is a NEW snapshot in the server's own baseline store, anchored
// at the chosen instant; nothing is handed to the requester, which is why
// this is not an audited data hand-off (the download endpoint is).
func (s *Server) handleBaselineRestore(w http.ResponseWriter, r *http.Request) {
	if s.baselineRestore == nil {
		writeJSONError(w, http.StatusForbidden,
			"point-in-time restore from the web interface is not enabled; it needs the DBTrail service with baseline creation or refresh turned on")
		return
	}
	e, ok := s.requireMonitorEntry(w, r.PathValue("id"))
	if !ok {
		return
	}
	if e.BaselineDir == "" {
		// Same constraint as the periodic refresh: the fold WRITES the new
		// snapshot on disk (it reads the previous one from the bucket when the
		// server has one, #1541), so it needs the SERVER'S OWN local
		// directory. The daemon-level --baseline-dir backs no registry server
		// since #1684.
		if e.BaselineS3 != "" {
			writeJSONError(w, http.StatusBadRequest,
				"this server keeps its snapshots only in S3; point-in-time restore needs a local snapshot directory"+onPage(PageSnapshots))
			return
		}
		writeJSONError(w, http.StatusBadRequest,
			"this server has no snapshot directory of its own; set one first"+onPage(PageSnapshots))
		return
	}
	// The fold writes into this folder and reads the newest snapshot there,
	// which in a shared folder may be another server's (#1684).
	if err := s.cm.reg.WriteRefusal(e); err != nil {
		writeJSONError(w, http.StatusConflict, err.Error())
		return
	}
	var body struct {
		At string `json:"at"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	at, ok2 := parseSnapshotAt(body.At)
	if !ok2 {
		writeJSONError(w, http.StatusBadRequest,
			"at must be a UTC time, YYYY-MM-DD HH:MM:SS")
		return
	}
	if at.After(time.Now().UTC()) {
		writeJSONError(w, http.StatusBadRequest, "at is in the future; pick a past moment")
		return
	}
	snapDir := filepath.Join(e.BaselineDir, reconstruct.SnapshotDirName(at))
	if _, err := os.Stat(snapDir); err == nil {
		// Refuse only a COMPLETE snapshot: an _INCOMPLETE leftover from a
		// failed fold is the retry-the-same-instant case the engine supports
		// on purpose (reconstruct's leftover rule), and the listing hides it,
		// so "use that snapshot" would name something the operator cannot see.
		if baseline.SnapshotComplete(snapDir) {
			// The fold WRITES here whatever it reads from, so this is a
			// collision either way; "use that snapshot" is only advice when the
			// restore would read it, which on an S3-backed server it does not
			// (a local-only snapshot is the leftover of a failed upload).
			if e.BaselineS3 != "" {
				writeJSONError(w, http.StatusConflict,
					"a snapshot already exists on this host at exactly "+at.Format(consoleTSFormat)+"; pick another second")
				return
			}
			writeJSONError(w, http.StatusConflict,
				"a snapshot already exists at exactly "+at.Format(consoleTSFormat)+"; pick another second, or use that snapshot")
			return
		}
		// The engine's retry rule tolerates ONLY the marker: a failed fold
		// that also left converted tables behind makes it refuse, so a 202
		// here would promise work that cannot happen. An unreadable listing
		// refuses too — the fold's own ReadDir would die the same way, and a
		// 202 whose failure arrives by polling is the outcome this whole
		// check exists to avoid.
		ents, rerr := os.ReadDir(snapDir)
		if rerr != nil {
			writeJSONError(w, http.StatusBadGateway, "cannot read the snapshot directory: "+rerr.Error())
			return
		}
		for _, ent := range ents {
			if ent.Name() == baseline.IncompleteMarker {
				continue
			}
			writeJSONError(w, http.StatusConflict,
				"a failed snapshot at exactly "+at.Format(consoleTSFormat)+" left files behind; delete that snapshot folder and retry, or pick another second")
			return
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		// A backup directory that cannot even be stat'ed predicts the fold
		// will fail; refuse now with the real reason instead of a 202 whose
		// failure the operator must poll for.
		writeJSONError(w, http.StatusBadGateway, "cannot read the snapshot directory: "+err.Error())
		return
	}
	req := BaselineRestoreRequest{
		ServerID:    e.ID,
		ServerName:  e.Name,
		IndexDSN:    e.DSN,
		BaselineDir: e.BaselineDir,
		// The server's OWN destination, as the scheduled update carries it
		// (baseline_schedule_loop.go). Not the daemon-wide --baseline-s3: that
		// is a shared store, for the reason BaselineDir above is not defaulted.
		BaselineS3:            e.BaselineS3,
		At:                    at,
		CarryForwardUnchanged: s.baselineRefreshDefaults.CarryForwardUnchanged,
	}
	if err := s.baselineRestore.TriggerRestore(req); err != nil {
		if errors.Is(err, ErrBaselineRunning) {
			writeJSONError(w, http.StatusConflict, err.Error())
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"restore": withholdRefusedTables(r, s.baselineRestore.RestoreStatus(e.ID))})
}

// handleBaselineRestoreStatus reports the latest restore job state for the
// selected server (for the frontend to poll while a run is in flight).
func (s *Server) handleBaselineRestoreStatus(w http.ResponseWriter, r *http.Request) {
	if s.baselineRestore == nil {
		writeJSONError(w, http.StatusForbidden,
			"point-in-time restore from the web interface is not enabled; it needs the DBTrail service with baseline creation or refresh turned on")
		return
	}
	e, ok := s.requireMonitorEntry(w, r.PathValue("id"))
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"restore": withholdRefusedTables(r, s.baselineRestore.RestoreStatus(e.ID))})
}
