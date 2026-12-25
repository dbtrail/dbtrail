package console

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// The codes of the answers of POST /api/servers/{id}/baseline and PUT
// /api/servers/{id}/route: a word a program decides by, beside the sentence
// a person reads. Every caller gets them.
const (
	codeBaselineTriggerOff  = "baseline_trigger_off"
	codeReadOnlyConsole     = "read_only_console"
	codeBootServer          = "boot_server"
	codeUnknownServer       = "unknown_server"
	codeNoSource            = "no_source"
	codeNoLocalFolder       = "no_local_folder"
	codePGNoSlotPublication = "pg_no_slot_publication"
	codeSharedLocation      = "shared_location"
	codeBaselineRunning     = "baseline_running"
	codeBaselineBusy        = "baseline_busy"
	codeBaselineStartFailed = "baseline_start_failed"
	codeSourceUnreadable    = "source_unreadable"
	codeRegistryReadOnly    = "registry_read_only"
	codeSaveFailed          = "save_failed"
	codeBodyTooLarge        = "body_too_large"
	codeBodyUnreadable      = "body_unreadable"
	codeInvalidBody         = "invalid_body"
	// The forwarding user path of PUT /api/servers/{id}/route.
	codeForwardingLoginFailed = "forwarding_login_failed"
	codeInvalidForwardingUser = "invalid_forwarding_user"
	codeServerChanged         = "server_changed"
	// The registration token's 403 for a route it may not call (auth.go).
	reasonRegistrationTokenRoute = "registration_token_route"
)

// The registration token's own refusals of a full read.
const (
	reasonRegistrationSnapshotExists  = "registration_snapshot_exists"
	reasonRegistrationSnapshotUnknown = "registration_snapshot_unknown"
	reasonRegistrationReadFailed      = "registration_read_failed"
)

var (
	registrationSnapshotExistsMessage  = "this server already has a snapshot, so the registration token does not start another full read: a new full read is started by a person" + onPage(PageSnapshots) + " or by the server's schedule"
	registrationSnapshotUnknownMessage = "DBTrail could not read this server's snapshot locations to tell whether it already has a snapshot, so the registration token does not start a full read: a person can start one" + onPage(PageSnapshots)
	registrationReadFailedMessage      = "the earlier full read of this server failed, so the registration token does not start another: a person sees why and starts the next one" + onPage(PageSnapshots)
	registrationReadUnfinishedMessage  = "an earlier full read of this server did not record how it ended (it runs in another DBTrail process, or its process died and what it left is still on disk), so the registration token does not start another: a person checks and starts the next one" + onPage(PageSnapshots)
)

const registrationBodyUnreadableMessage = "the request body could not be read"

// The registration token's sentences for a 500: the real error goes to
// the log, since it can name the source or a setting.
const (
	registrationStartFailedMessage = "the full read could not start; the reason is in the DBTrail service's log"
	registrationSaveFailedMessage  = "the answer could not be saved; the reason is in the DBTrail service's log"
)

// registrationCaptureWarning stands, in the answer to the registration
// token, for any warning DBTrail has about the capture account: the warning
// itself names the role and can carry the driver's error text, which the
// short view of a server keeps from this token.
const registrationCaptureWarning = "DBTrail could not confirm that the account it captures with is limited to what the copy needs; a person with full access sees why when saving this setting in the web interface"

// baselinePrecheckCode is the code of baselineTriggerPrecheck's refusal of e,
// in the precheck's own order. Called only when the precheck refused.
func baselinePrecheckCode(e ServerEntry) string {
	switch {
	case e.SourceDSN == "":
		return codeNoSource
	case !hasOwnBackupLocation(e):
		return codeNoLocalFolder
	}
	return codePGNoSlotPublication
}

// baselineBusyCode tells a full read of this server that already runs from
// another job of the server that holds it (an update of the copy, a restore,
// an export, a merge): the controller's refusal says which with OtherJob.
func baselineBusyCode(err error) string {
	var other interface{ OtherJob() bool }
	if errors.As(err, &other) && other.OtherJob() {
		return codeBaselineBusy
	}
	return codeBaselineRunning
}

// registrationSnapshotRefusal holds the registration token to the FIRST full
// read of a server: refused when this process's last read of it published a
// snapshot or succeeded, or when one of the server's own snapshot locations
// holds a complete one (checkOwnSnapshot, the first-run list's check, with
// its cache). A location that cannot be read refuses too: a full read takes
// the source's global read lock and can push older snapshots out of a folder
// that keeps a count, so it is not started on a guess. A full read that
// failed is not started again either, so a person reads why and starts the
// next one: this process's last read failed, or the newest full read in the
// run history on disk ended with an error, which covers a read whose process
// died (the start-up cleanup records it as interrupted). A full read in the
// run journal that has not recorded how it ended (another process's, or a dead
// one the cleanup could not settle) refuses the same way, with its own
// message; this process's own running read is left to Trigger's busy answer.
// With no run history
// (it could not be opened) the answer is unknown, so refused. status 0: let
// through.
func (s *Server) registrationSnapshotRefusal(ctx context.Context, e ServerEntry) (status int, msg, reason string) {
	st := s.baselineCtrl.Status(e.ID)
	in := firstRunInput{Backup: &st}
	if st.Published || st.State == "succeeded" {
		in.SnapshotExists = true
	} else {
		s.checkOwnSnapshot(ctx, e, &in)
	}
	switch {
	case in.SnapshotExists:
		return http.StatusConflict, registrationSnapshotExistsMessage, reasonRegistrationSnapshotExists
	case s.baselineHistory == nil:
		return http.StatusServiceUnavailable, registrationSnapshotUnknownMessage, reasonRegistrationSnapshotUnknown
	case st.State == "failed" || s.baselineHistory.LastFullReadFailed(e.ID):
		return http.StatusConflict, registrationReadFailedMessage, reasonRegistrationReadFailed
	case st.State != "running" && s.baselineHistory.UnfinishedFullRead(e.ID):
		return http.StatusConflict, registrationReadUnfinishedMessage, reasonRegistrationReadFailed
	case in.SnapshotCheckError != "":
		return http.StatusServiceUnavailable, registrationSnapshotUnknownMessage, reasonRegistrationSnapshotUnknown
	}
	return 0, "", ""
}

// registrationBaselineDTO is the state of a full read the registration token
// is answered with: built field by field, so a field added to BaselineStatus
// later (table names, an error text) does not reach this token.
type registrationBaselineDTO struct {
	State string `json:"state"`
	Since string `json:"since,omitempty"`
}

// registrationForwarding says, from the saved entry, what the ports do with
// it after the answer yes, in words that name no account and no address:
// "capture_account", "forwarding_user" (an account of its own is used
// instead) or "off", with why when off.
func registrationForwarding(e ServerEntry) (state, note string) {
	if !e.IsPostgres() {
		if e.RouteDSN != "" {
			return "forwarding_user", "the port forwards with this server's own forwarding user"
		}
		return "off", "the MySQL port does not forward with the capture account; it forwards only with a forwarding user of the server's own"
	}
	t := pgForwardTargetOf(e)
	switch {
	case t.CaptureAccount:
		return "capture_account", ""
	case t.DSN != "":
		return "forwarding_user", "the port forwards with this server's own forwarding user, not the capture account"
	case t.Refused == PGRouteRefusedUnreadable:
		return "off", "the forwarding account saved on this server cannot be read"
	}
	return "off", "the source address is not one the port can forward with as the capture account"
}

// writeRouteBodyError is writeBodyDecodeError with a code, for PUT
// /api/servers/{id}/route.
func writeRouteBodyError(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeJSONErrorCode(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("request body too large (limit %d bytes)", tooLarge.Limit), codeBodyTooLarge)
		return
	}
	writeJSONErrorCode(w, http.StatusBadRequest, "invalid JSON body: "+err.Error(), codeInvalidBody)
}

// registryErrCode is the code of a registry error that registryErrStatus
// maps.
func registryErrCode(err error) string {
	switch {
	case errors.Is(err, ErrRegistryReadOnly):
		return codeRegistryReadOnly
	case errors.Is(err, ErrUnknownServer):
		return codeUnknownServer
	}
	return codeSaveFailed
}

// reasonRegistrationSourceExists is the registration token's refusal of a
// create whose source is one a registered server already reads.
const reasonRegistrationSourceExists = "registration_source_exists"

// sourceExistsError is that refusal: it names the server already reading the
// source, which the token can list (GET /api/servers), and never the host.
type sourceExistsError struct{ name, id string }

func (e *sourceExistsError) Error() string {
	return fmt.Sprintf("server %q (id %s) already reads this database, so the registration token does not add it again: a second server for one database would start a second first full read of it", e.name, e.id)
}

// normalizeSourceHost is the form two spellings of one host compare in: lower
// case, without a final dot, and <service>.<namespace>.svc.cluster.local as
// <service>.<namespace>.svc, the two names the token accepts for one service.
func normalizeSourceHost(host string) string {
	h := strings.TrimSuffix(strings.ToLower(host), ".")
	if strings.HasSuffix(h, ".svc.cluster.local") {
		h = strings.TrimSuffix(h, ".cluster.local")
	}
	return h
}

// registrationSourceKey is the family, normalised host and port of e's
// source, and for PostgreSQL its database too: a full read of a PostgreSQL
// source reads one database, so a second database on one server is another
// first read, while a MySQL or MariaDB full read locks the whole server. The
// database is the URL's path less its leading slash, or the user when it is
// empty, as pgconn reads it; a dbname or database parameter, or a path with
// more than one leading slash, makes the key unreadable. False when e
// has no source or it cannot be read.
func registrationSourceKey(e ServerEntry) (string, bool) {
	if e.SourceDSN == "" {
		return "", false
	}
	host, port, err := registrationSourceAddr(e.SourceFlavor(), e.SourceDSN)
	if err != nil {
		return "", false
	}
	n, _ := strconv.ParseUint(port, 10, 16) // checked by registrationSourceAddr
	key := e.Family() + "|" + normalizeSourceHost(host) + "|" + strconv.FormatUint(n, 10)
	if e.SourceFlavor() == FlavorPostgres {
		u, err := url.Parse(e.SourceDSN)
		if err != nil {
			return "", false
		}
		if q := u.Query(); q.Has("dbname") || q.Has("database") {
			return "", false
		}
		// pgconn trims every leading slash; a path with more than one (a
		// source_database sent as "/app") would read as "app" there and as
		// something else here, so it is not compared.
		if strings.HasPrefix(u.Path, "//") {
			return "", false
		}
		db := strings.TrimLeft(u.Path, "/")
		if db == "" && u.User != nil {
			db = u.User.Username()
		}
		key += "|" + db
	}
	return key, true
}

// reasonRegistrationSourceUnknown is the registration token's refusal of a
// create when a server of the same family is registered under an address the
// rule above cannot compare: it refuses rather than guess.
const reasonRegistrationSourceUnknown = "registration_source_unknown"

// errSourceNotComparable is that refusal. Fixed: it names no server and no
// address.
var errSourceNotComparable = errors.New("a database is registered here under an address the registration token cannot compare with this one, so it does not add it: a person adds it on the Servers page")

// registrationDuplicateSource refuses a create by the registration token of
// e when a stored server, or the server this process captures from the
// command line (boot, empty SourceDSN when none), of e's family already
// reads e's database: a *sourceExistsError naming it.
//
// Only an address the token itself could send is compared: one host, a
// Kubernetes service name, no host or port parameters
// (registrationSourceRefusal, the check on the token's own source). Any
// other same-family address (an IP, a short name, parameters, several hosts,
// one that does not parse) refuses with errSourceNotComparable: the rule
// does not guess whether two spellings reach one database. Servers of the
// other family and servers with no source are not compared. The create runs
// it before it connects and again under the registry's lock
// (Registry.AddAutoNamedIf), so two creates at once cannot both pass.
func registrationDuplicateSource(servers []ServerEntry, boot ServerEntry, e ServerEntry) error {
	if e.SourceDSN == "" {
		return nil
	}
	key, ok := registrationSourceKey(e)
	if !ok {
		return errSourceNotComparable
	}
	all := append([]ServerEntry(nil), servers...)
	if boot.SourceDSN != "" {
		all = append(all, boot)
	}
	var unknown error
	for _, o := range all {
		if o.SourceDSN == "" || o.Family() != e.Family() {
			continue
		}
		k, ok := registrationSourceKey(o)
		if !ok || registrationSourceRefusal(o.SourceFlavor(), o.SourceDSN) != nil {
			unknown = errSourceNotComparable
			continue
		}
		if k == key {
			return &sourceExistsError{name: o.Name, id: o.ID}
		}
	}
	return unknown
}

// bootSourceEntry is the server given on the command line as
// registrationDuplicateSource compares it: its source and family, and its id.
func (s *Server) bootSourceEntry() ServerEntry {
	if s.bootSourceDSN == "" {
		return ServerEntry{}
	}
	flavor := FlavorMySQL
	if s.bootFamily() == FamilyPostgres || strings.HasPrefix(s.bootSourceDSN, "postgres://") || strings.HasPrefix(s.bootSourceDSN, "postgresql://") {
		flavor = FlavorPostgres
	}
	return ServerEntry{ID: bootServerID, Name: "the command-line server", Flavor: flavor, SourceDSN: s.bootSourceDSN}
}

// registrationExpectedRefusal: a refusal a program meets in normal use (a read
// that runs, a snapshot already there), logged at Info rather than Warn.
func registrationExpectedRefusal(reason string) bool {
	switch reason {
	case codeBaselineRunning, codeBaselineBusy, reasonRegistrationSnapshotExists,
		reasonRegistrationReadFailed, reasonRegistrationSourceExists:
		return true
	}
	return false
}

// registrationDuplicateCode is the reason of a registrationDuplicateSource
// refusal; false for any other error.
func registrationDuplicateCode(err error) (string, bool) {
	var exists *sourceExistsError
	switch {
	case errors.As(err, &exists):
		return reasonRegistrationSourceExists, true
	case errors.Is(err, errSourceNotComparable):
		return reasonRegistrationSourceUnknown, true
	}
	return "", false
}
