package console

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/storage"
)

// testConnectTimeout is the dial timeout injected into test-connection probes
// when the DSN doesn't set one. Deliberately shorter than config.Connect's 10s
// default: a dead host should fail the health check fast, not stall the UI.
const testConnectTimeout = 3 * time.Second

// serverDTO is the masked wire view of a server entry. It NEVER carries the
// DSN string or the password — only parsed non-secret parts plus has_password,
// so the edit form can prefill everything except the secret (which it keeps
// via the omitted-password semantics of PUT).
type serverDTO struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Kind        string            `json:"kind"` // "registry" | "ephemeral"
	Host        string            `json:"host"`
	Port        string            `json:"port"`
	User        string            `json:"user"`
	DBName      string            `json:"dbname"`
	Params      map[string]string `json:"params,omitempty"`
	HasPassword bool              `json:"has_password"`
	BaselineDir string            `json:"baseline_dir,omitempty"`
	BaselineS3  string            `json:"baseline_s3,omitempty"`
	NoArchive   bool              `json:"no_archive"`
	ArchiveS3   string            `json:"archive_s3,omitempty"`
	// S3 store (#1575): where this server's buckets live when not AWS. Not
	// secret (locations), so they round-trip; keys never travel here.
	S3Endpoint  string `json:"s3_endpoint,omitempty"`
	S3PathStyle string `json:"s3_path_style,omitempty"`
	S3Region    string `json:"s3_region,omitempty"`
	// S3 keys: the access key round-trips like the fields above; the secret
	// never does, only whether one is saved.
	S3AccessKeyID        string `json:"s3_access_key_id,omitempty"`
	HasS3SecretAccessKey bool   `json:"has_s3_secret_access_key,omitempty"`
	// Source-monitoring config (control plane). HasSource reports whether a
	// source DSN is configured at all; the parts are its masked view — the
	// source DSN itself (replication credentials) never leaves the process.
	HasSource         bool   `json:"has_source"`
	SourceHost        string `json:"source_host,omitempty"`
	SourcePort        string `json:"source_port,omitempty"`
	SourceUser        string `json:"source_user,omitempty"`
	HasSourcePassword bool   `json:"has_source_password,omitempty"`
	// The forwarding account (#2079), masked like the source: whether one
	// is set, its user and where it connects. Never its password.
	HasRoute         bool   `json:"has_route,omitempty"`
	RouteUser        string `json:"route_user,omitempty"`
	RouteHost        string `json:"route_host,omitempty"`
	RoutePort        string `json:"route_port,omitempty"`
	HasRoutePassword bool   `json:"has_route_password,omitempty"`
	// RouteIsCapture: the stored forwarding account is the capture account
	// itself, so nothing is separated. RouteUnreadable: a value is stored
	// and cannot be read; the port cannot route with it.
	RouteIsCapture  bool `json:"route_is_capture,omitempty"`
	RouteUnreadable bool `json:"route_unreadable,omitempty"`
	// RouteNotTried: in the answer to saving a forwarding user only, why its
	// login was not tried. Empty when it was, and worked.
	RouteNotTried  string `json:"route_not_tried,omitempty"`
	SourceServerID uint32 `json:"source_server_id,omitempty"`
	Schemas        string `json:"schemas,omitempty"`
	MonitorDesired bool   `json:"monitor_desired"`
	// The TLS capture uses to the source (#879, #3257): the entry's ssl_*
	// as saved, "" for ssl_mode meaning the default (preferred). File paths
	// on this machine, not secrets.
	SSLMode string `json:"ssl_mode,omitempty"`
	SSLCA   string `json:"ssl_ca,omitempty"`
	SSLCert string `json:"ssl_cert,omitempty"`
	SSLKey  string `json:"ssl_key,omitempty"`
	// ForwardWithCaptureAccount is the saved answer about forwarding with
	// the capture account (#3054). Which port acts on it, and when an
	// account of its own is used instead: capture_forward.go. Edited through
	// PUT /api/servers/{id}/route only.
	ForwardWithCaptureAccount bool `json:"forward_with_capture_account"`
	// CaptureAccountRefused: the answer is yes, the server has no account
	// of its own, and its source URL cannot be forwarded with as the
	// capture account (pgCaptureURLRefusal): why.
	CaptureAccountRefused string `json:"capture_account_refused,omitempty"`
	// PGPortRefused: the PostgreSQL port does not serve this server, and
	// this is the error its clients get at login, with both ways to serve
	// it (pg_port_forward_required.go). Empty for a server it serves, and
	// for any other source type.
	PGPortRefused string `json:"pg_port_refused,omitempty"`
	// CaptureAccountWarning: in the answer to saving the yes about the
	// capture account only, what the checks say of that account's power
	// (a superuser, or one that bypasses row-level security), "" for none.
	CaptureAccountWarning string `json:"capture_account_warning,omitempty"`

	// Hidden are the tables and columns the analytical surfaces leave out
	// for this server (#2529). Edited through /api/servers/{id}/hidden only.
	Hidden *hiddenListsDTO `json:"hidden,omitempty"`
	// SQLFresh is the mode this server's entry asks for on the SQL port
	// (#2546): its saved choice, and fresh when none is saved
	// (SQLFreshSaved tells the two apart). What the router applies is its
	// own status document's sql_mode. Edited through
	// /api/servers/{id}/sql-mode only.
	SQLFresh      bool `json:"sql_fresh"`
	SQLFreshSaved bool `json:"sql_fresh_saved"`
	// SQLLikeIgnoresCase is the LIKE switch SAVED for this server's
	// statements on the SQL port. Edited through /api/servers/{id}/sql-mode
	// only; applied to connections opened after the change.
	SQLLikeIgnoresCase bool `json:"sql_like_ignores_case"`
	// SQLMaxBehindSource is the copy's lag limit SAVED for this server, in
	// seconds, 0 for none (#2777). Edited through /api/servers/{id}/sql-mode
	// only; read per statement.
	SQLMaxBehindSource int64 `json:"sql_max_behind_source_seconds"`
	// PortUser is the server's application login on the MySQL port, and
	// HasPortPassword says it has its password; the password itself is
	// never sent. Edited through /api/servers/{id}/port-login only.
	PortUser        string `json:"port_user,omitempty"`
	HasPortPassword bool   `json:"has_port_password,omitempty"`
	// Flavor is the source family ("mysql" | "mariadb" | "postgres"); the
	// frontend gates per-server without opening the index. SourceDatabase /
	// SourceSlot / SourcePublication are the PostgreSQL-only source parts (the
	// database is decomposed from the source DSN — PG replication is
	// per-database; slot/publication are stored fields). All non-secret.
	Flavor            string `json:"flavor"`
	SourceDatabase    string `json:"source_database,omitempty"`
	SourceSlot        string `json:"source_slot,omitempty"`
	SourcePublication string `json:"source_publication,omitempty"`
	// MonitorState is the supervisor's live view (stopped|pending|running|
	// stalled|lost_position|failed — see console.MonitorStatus); present only
	// on a supervisor process for entries with a source.
	MonitorState string `json:"monitor_state,omitempty"`
	// MonitorPhase names the long startup step a "pending" stream is inside
	// (#1690), so the row can say WHY it is still pending instead of leaving
	// the operator to guess whether the daemon is working or hung. Empty
	// whenever no such step is running. It refines MonitorState and never
	// replaces it: the state vocabulary every caller switches on is unchanged.
	MonitorPhase string `json:"monitor_phase,omitempty"`
	// MonitorPhaseDetail qualifies MonitorPhase for display (#1708), see
	// MonitorStatus.PhaseDetail.
	MonitorPhaseDetail string `json:"monitor_phase_detail,omitempty"`
	// MonitorErrorCode is MonitorStatus.ErrorCode, so a row can name the
	// cause of a failed state the same way the Overview does.
	MonitorErrorCode string `json:"monitor_error_code,omitempty"`
	// MonitorWarning is MonitorStatus.FlavorWarning: the server contradicts
	// the Source type saved with this entry, and capture follows the server.
	MonitorWarning string `json:"monitor_warning,omitempty"`
	// Reconstruct is the per-server Time-travel capability, derived from pure
	// config (no connection is opened to compute it).
	Reconstruct bool `json:"reconstruct"`
	// WriteRefusal is why no snapshot may be written for this server: its
	// location is one another server writes too (#1684). The page shows it
	// instead of offering Read database now and the restore, which would
	// answer 409. Empty when it may write.
	WriteRefusal string `json:"write_refusal,omitempty"`
	Editable     bool   `json:"editable"`
	Deletable    bool   `json:"deletable"`
	// Connected reports whether a live connection is currently cached.
	Connected bool `json:"connected"`
}

type serversResponse struct {
	// Family is the database family this installation serves, "mysql"
	// (MySQL and MariaDB) or "postgres", "" while it has no server or holds
	// both; Mixed is set in that last case, with the servers of each
	// (#2815, Server.installationFamily). The page offers the family's own
	// server types and says the mix while it lasts.
	Family string       `json:"family,omitempty"`
	Mixed  *familiesDTO `json:"mixed,omitempty"`

	Servers []serverDTO `json:"servers"`
	// DefaultID is the entry the switcher renders as selected: the boot
	// entry when present and not hidden; under HideBoot the first sourced
	// registry entry, else the first entry; "" on a fresh hidden-boot
	// install (the browser then renders via the hidden boot fallback).
	DefaultID string `json:"default_id"`
	// SQLPortOn says whether the port for SQL clients is set to on
	// (Server.sqlPortOn), so a program that shows a connection line and
	// holds no settings:read, which GET /api/flashback asks for, does not
	// show one that is refused (#3879). Left out when this console cannot
	// say. One word, as the answer to adding a server gives a session
	// without settings:read: no address, no login, no password.
	SQLPortOn *bool `json:"sql_port_on,omitempty"`
}

// scopedServerDTO is a server as GET /api/servers lists it to the history
// and registration tokens: the fields the OpenEverest plugin's
// dbtrailServer struct reads (the plugin itself lists servers with the
// monitoring token, which keeps the full view), kept to that shape, plus
// the capture state (set only under watch). None of the storage, TLS or
// account settings.
type scopedServerDTO struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	Flavor         string `json:"flavor"`
	HasSource      bool   `json:"has_source"`
	SourceHost     string `json:"source_host,omitempty"`
	SourcePort     string `json:"source_port,omitempty"`
	SourceDatabase string `json:"source_database,omitempty"`
	MonitorState   string `json:"monitor_state,omitempty"`
}

// registrationCreateDTO is the answer to POST /api/servers with the
// registration token: the short view of the server it added, and the port
// for SQL clients.
type registrationCreateDTO struct {
	scopedServerDTO
	Port *registrationPortDTO `json:"port"`
}

// registrationPortDTO is what the registration token is told about the port
// for SQL clients when it adds a server: whether it is on, whether this add
// turned it on, and why a port nobody chose for was left off. No address,
// no login and no password: the token holds no settings:read.
type registrationPortDTO struct {
	Enabled     bool   `json:"enabled"`
	TurnedOn    bool   `json:"turned_on"`
	NotTurnedOn string `json:"not_turned_on,omitempty"`
}

func scopedServerView(d serverDTO) scopedServerDTO {
	return scopedServerDTO{ID: d.ID, Name: d.Name, Flavor: d.Flavor, HasSource: d.HasSource,
		SourceHost: d.SourceHost, SourcePort: d.SourcePort, SourceDatabase: d.SourceDatabase, MonitorState: d.MonitorState}
}

type scopedServersResponse struct {
	Servers   []scopedServerDTO `json:"servers"`
	DefaultID string            `json:"default_id"`
}

// serverRequest is the JSON body for POST/PUT /api/servers and test probes.
// Either a full dsn or the structured fields. Password is a *string so PUT
// distinguishes "omitted = keep the stored password" from `"" = clear it`.
//
// The source-monitoring config mirrors the index-DSN discipline one level up:
// SourceDSN is a *string — omitted/null builds from the structured source
// fields over the stored source DSN (keep semantics), "" clears the source
// config entirely (back to a view-only entry), a value replaces it verbatim.
type serverRequest struct {
	Name        string  `json:"name"`
	DSN         string  `json:"dsn"`
	Host        string  `json:"host"`
	Port        string  `json:"port"`
	User        string  `json:"user"`
	Password    *string `json:"password"`
	DBName      string  `json:"dbname"`
	BaselineDir string  `json:"baseline_dir"`
	BaselineS3  string  `json:"baseline_s3"`
	NoArchive   bool    `json:"no_archive"`
	ArchiveS3   string  `json:"archive_s3"`
	// LocalCopy is read on CREATE only (#1681): omitted or true gives the new
	// server a local snapshot folder, <state dir>/snapshots/<id> unless
	// baseline_dir names another; false keeps its snapshots only at
	// baseline_s3, which must then be set. An edit changes the local copy
	// through PUT /api/backup-settings/servers/{id}, never here.
	LocalCopy *bool `json:"local_copy"`
	// S3 store (#1575). Always resent by the form, like Schemas: an omitted
	// field clears it, which is what a form that shows it must do.
	S3Endpoint  string `json:"s3_endpoint"`
	S3PathStyle string `json:"s3_path_style"`
	S3Region    string `json:"s3_region"`
	// S3 keys. The access key is always resent like the fields above, and ""
	// clears BOTH keys. The secret is a *string like Password: omitted keeps
	// the saved one, a value replaces it. A new access key with the secret
	// omitted is refused (resolveS3Keys): it would pair with the old secret.
	S3AccessKeyID     string  `json:"s3_access_key_id"`
	S3SecretAccessKey *string `json:"s3_secret_access_key"`

	SourceDSN      *string `json:"source_dsn"`
	SourceHost     string  `json:"source_host"`
	SourcePort     string  `json:"source_port"`
	SourceUser     string  `json:"source_user"`
	SourcePassword *string `json:"source_password"`
	// The forwarding account (#2079, buildRouteDSN): every field omitted
	// keeps what is stored; route_user "" (or route_dsn "") removes it.
	RouteDSN       *string `json:"route_dsn"`
	RouteUser      *string `json:"route_user"`
	RoutePassword  *string `json:"route_password"`
	SourceServerID uint32  `json:"source_server_id"`
	Schemas        string  `json:"schemas"`
	// The TLS capture and every check use to a MySQL or MariaDB source
	// (#3257; config.SSL): ssl_mode (disabled, preferred, required,
	// verify-ca, verify-identity), and the CA, client certificate and key
	// files on this machine. Each one omitted keeps what is stored (nothing
	// on a create: the default preferred); "" clears it. A PostgreSQL source
	// sets TLS in its URL, so these are refused for one.
	SSLMode *string `json:"ssl_mode"`
	SSLCA   *string `json:"ssl_ca"`
	SSLCert *string `json:"ssl_cert"`
	SSLKey  *string `json:"ssl_key"`
	// Source family + PostgreSQL-only source config (#1019). Flavor is
	// immutable after create (PUT rejects a change). SourceDatabase feeds the
	// per-database PG query DSN; SourceSlot/SourcePublication are stored on the
	// entry and always resent by the form (keep-semantics like Schemas, not
	// the password's omitted=keep dance).
	Flavor            string `json:"flavor"`
	SourceDatabase    string `json:"source_database"`
	SourceSlot        string `json:"source_slot"`
	SourcePublication string `json:"source_publication"`
	// NoDraft is read by POST /api/servers/check only: the caller is not the
	// Connect screen, so the form that screen keeps for a reload is neither
	// replaced with this request nor thrown away when it succeeds. Set by
	// `bintrail-console server add`, which must not eat what someone is
	// typing in a browser.
	NoDraft bool `json:"no_draft"`
	// Start is read by POST /api/servers/check only. false: the checks run
	// and, when they pass, the server is saved with its capture stopped, to
	// be started later (monitor/start runs the checks again then), as a
	// MySQL replica's CHANGE REPLICATION SOURCE TO sets a source up and
	// START REPLICA begins it (#3257). Omitted or true: saved and started,
	// as before.
	Start *bool `json:"start"`
}

// testResponse is the probe result. HasIndex/SchemaCurrent are tri-state
// (*bool): nil means the metadata lookup itself failed — UNKNOWN, omitted from
// the JSON — which must never be rendered as the affirmative "outdated/not an
// index" claim a literal false carries (a swallowed error would otherwise tell
// the operator to run a migration they don't need).
type testResponse struct {
	OK            bool   `json:"ok"`
	Error         string `json:"error,omitempty"`
	ServerVersion string `json:"server_version,omitempty"`
	DBName        string `json:"dbname,omitempty"`
	LatencyMS     int64  `json:"latency_ms"`
	// HasIndex: the database contains a binlog_events table (it looks like a
	// bintrail index at all).
	HasIndex *bool `json:"has_index,omitempty"`
	// SchemaCurrent: binlog_events carries the connection_id column. The
	// console never migrates registry servers (that ALTER is confined to the
	// command-line DSN), so a stale index must be migrated by a writer command
	// (index/stream/agent) before this console can query it.
	SchemaCurrent *bool `json:"schema_current,omitempty"`
	// ProvisionPending: the probe target is a monitored source whose per-source
	// index database does not exist yet (MySQL 1049) — it is CREATEd inside
	// Start, so this is the normal pre-Start state, not a connection failure.
	// The frontend renders it neutrally (a hint, not a red error).
	ProvisionPending bool `json:"provision_pending,omitempty"`
	// S3: one result per bucket of the tested server's S3 store (#1575).
	// Absent when there is no store. Independent of OK, which is the index
	// connection's.
	S3 []s3ProbeResult `json:"s3,omitempty"`
	// Doctor: for a server not saved yet, the source half of the startup
	// checks Save runs (#1767), in place of an index probe it has nothing to
	// aim at. OK is then "no check failed".
	Doctor *DoctorReport `json:"doctor,omitempty"`
	// Route: the forwarding account's own login (#2079), when the server
	// has one or the request sets one. Independent of OK.
	Route *routeProbeResult `json:"route,omitempty"`
}

// s3ProbeResult is Test connection's answer for one bucket of the server's S3
// store: a HeadBucket through the store, signed with its keys. NeedsSecret is
// not a failure and was not probed: the form left the secret blank for a
// store other than the saved one, so there is no secret to sign with.
type s3ProbeResult struct {
	Bucket      string `json:"bucket"`
	OK          bool   `json:"ok"`
	Error       string `json:"error,omitempty"`
	NeedsSecret bool   `json:"needs_secret,omitempty"`
	NeedsKeys   bool   `json:"needs_keys,omitempty"`
	NotApplied  bool   `json:"not_applied,omitempty"`
	LatencyMS   int64  `json:"latency_ms"`
}

// handleServersList serves GET /api/servers.
func (s *Server) handleServersList(w http.ResponseWriter, r *http.Request) {
	out := []serverDTO{}
	// On a source-less watch the boot entry is internal plumbing (nothing
	// streams into it) and is hidden: a fresh install lists no servers. It
	// backs header-less requests until the first entry exists — see
	// connManager.Resolve — and stays addressable by its reserved id.
	if dto, ok := s.bootDTO(); ok && !s.cm.bootHidden() {
		out = append(out, dto)
	}
	for _, e := range s.cm.reg.List() {
		out = append(out, s.entryDTO(e))
	}
	if k := authKindFrom(r.Context()); k == authKindRegistration || k == authKindHistory {
		// A program's token: only what it matches a database by.
		scoped := make([]scopedServerDTO, len(out))
		for i, d := range out {
			scoped[i] = scopedServerView(d)
		}
		writeJSON(w, http.StatusOK, scopedServersResponse{Servers: scoped, DefaultID: s.cm.defaultID()})
		return
	}
	family, mixed := s.installationFamily()
	writeJSON(w, http.StatusOK, serversResponse{Family: family, Mixed: mixed, Servers: out, DefaultID: s.cm.defaultID(), SQLPortOn: s.sqlPortOn()})
}

// handleServersGet serves GET /api/servers/{id} — the masked single-entry view
// used to prefill the edit form.
func (s *Server) handleServersGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == bootServerID {
		if dto, ok := s.bootDTO(); ok {
			writeJSON(w, http.StatusOK, dto)
			return
		}
		writeJSONError(w, http.StatusNotFound, ErrUnknownServer.Error())
		return
	}
	e, ok := s.cm.reg.Get(id)
	if !ok {
		writeJSONError(w, http.StatusNotFound, ErrUnknownServer.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.entryDTO(e))
}

// handleServersCreate serves POST /api/servers. It validates and persists the
// entry — it does NOT connect (opens are lazy, on first selection) and runs no
// DDL, ever.
//
// Monitor-first creation: when the body configures a SOURCE but no index
// connection at all, and this process is a supervisor, the entry's index DSN
// is derived automatically (a dedicated per-source database on the daemon's
// index server, created later by monitor start). That is the zero-terminal
// "+ Add server" path: the DBA types only the source.
func (s *Server) handleServersCreate(w http.ResponseWriter, r *http.Request) {
	var req serverRequest
	registration := authKindFrom(r.Context()) == authKindRegistration
	if registration {
		// The registration token: only the fields of registrationFields, read
		// from the body's own keys (registration_token.go).
		body, err := io.ReadAll(r.Body)
		if err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		if msg := registrationCreateRefusal(body); msg != "" {
			registrationRefused(w, r, http.StatusBadRequest, msg, reasonRegistrationFields, "", "")
			return
		}
		if err := json.Unmarshal(body, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		if strings.TrimSpace(req.SourceHost) == "" {
			// Without a source the index would be read as typed, and the
			// builder would ask for an index host this token cannot send.
			registrationRefused(w, r, http.StatusBadRequest, registrationNoSourceMessage, reasonRegistrationNoSource, req.Name, "")
			return
		}
		if s.monitorCtrl == nil {
			// The same reason: with nothing to derive the index on, the
			// builder would ask for one.
			registrationRefused(w, r, http.StatusBadRequest, registrationNeedsWatchMessage, reasonRegistrationNeedsWatch, req.Name, "")
			return
		}
	} else if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	entry, deriveIndex, err := s.buildNewEntry(req)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if registration && entry.SourceFlavor() == FlavorPostgres {
		// Before the check below and the save, so both see what is stored.
		if entry.SourceDSN, err = requirePGTLS(entry.SourceDSN); err != nil {
			registrationRefused(w, r, http.StatusBadRequest, err.Error(), reasonRegistrationSourceRefused, entry.Name, "")
			return
		}
	}
	if registration {
		// Before anything connects (pickReadableSchemas asks the source): the
		// source must be in the cluster, on the address capture reads, and
		// the index is made on this daemon's own index server.
		if err := registrationSourceRefusal(entry.SourceFlavor(), entry.SourceDSN); err != nil {
			registrationRefused(w, r, http.StatusBadRequest, err.Error(), reasonRegistrationSourceRefused, entry.Name, "")
			return
		}
		if !deriveIndex {
			registrationRefused(w, r, http.StatusBadRequest, registrationNeedsWatchMessage, reasonRegistrationNeedsWatch, entry.Name, "")
			return
		}
	}
	// No databases named: the ones its user can read, as the Connect check
	// saves them. A source that cannot be asked, or whose user reads none,
	// is not saved: saved with no list it would record every database.
	pick := s.pickReadableSchemas(r.Context(), &entry)
	if detail, fix := pick.refusal(sourceAccount(entry.SourceDSN)); detail != "" {
		status := http.StatusBadRequest
		if pick.err != nil {
			status = http.StatusBadGateway
		}
		writeJSONError(w, status, detail+". "+fix)
		return
	}
	// Read right before the save, as the Connect check reads it: the
	// registration token's first server turns the port for SQL clients on
	// (portOnForNewServer). A person's add on this route leaves the port as
	// it is.
	first := registration && s.cm.reg.Len() == 0 && !s.cm.bootSelectable()
	added, _, err := s.persistNewEntry(entry, deriveIndex,
		DeriveServerName(req.SourceHost, req.SourcePort, entry.SourceFlavor()), localCopyOf(req))
	if err != nil {
		writeNewServerError(w, newEntryErrStatus(err), err)
		return
	}
	if registration {
		slog.Info("console: server added with the registration token", "actor", registrationTokenActor, "server", added.Name, "id", added.ID)
		port := s.portOnForNewServer(r, first)
		writeJSON(w, http.StatusCreated, registrationCreateDTO{
			scopedServerDTO: scopedServerView(s.entryDTO(added)),
			Port:            &registrationPortDTO{Enabled: port.Enabled, TurnedOn: port.TurnedOn, NotTurnedOn: port.NotTurnedOn},
		})
		return
	}
	writeJSON(w, http.StatusCreated, s.entryDTO(added))
}

// buildNewEntry turns a create request into the entry it describes, and
// reports whether its index DSN is still to be derived. Create and the Connect
// check both go through it, so Check cannot pass a shape Save would refuse —
// the same rule testUnsavedSource follows for the probe. Every error it
// returns is a bad request.
func (s *Server) buildNewEntry(req serverRequest) (ServerEntry, bool, error) {
	flavor, err := NormalizeFlavor(req.Flavor)
	if err != nil {
		return ServerEntry{}, false, err
	}
	sourceDSN, err := buildSourceDSN(req, "", flavor)
	if err != nil {
		return ServerEntry{}, false, err
	}
	if err := validatePGSourceMonitorConfig(flavor, sourceDSN, req.SourceSlot, req.SourcePublication); err != nil {
		return ServerEntry{}, false, err
	}
	routeDSN, err := buildRouteDSN(req, "", "", sourceDSN, flavor)
	if err != nil {
		return ServerEntry{}, false, err
	}
	deriveIndex := indexIsDerived(req) && sourceDSN != "" && s.monitorCtrl != nil
	var dsn string
	if !deriveIndex {
		if dsn, err = buildDSN(req, ""); err != nil {
			return ServerEntry{}, false, err
		}
	}
	s3KeyID, s3Secret, err := resolveS3Keys(req, "", "")
	if err != nil {
		return ServerEntry{}, false, err
	}
	ssl, err := resolveSourceSSL(req, ServerEntry{}, flavor)
	if err != nil {
		return ServerEntry{}, false, err
	}
	// The local copy (#1681), checked here so the Connect check refuses what
	// Save would. No IO: the folder itself is prepared in persistNewEntry.
	localDir := strings.TrimSpace(req.BaselineDir)
	if req.LocalCopy != nil && !*req.LocalCopy {
		return ServerEntry{}, false, errors.New(localCopyRequiredMsg)
	}
	return ServerEntry{
		Name:              strings.TrimSpace(req.Name),
		DSN:               dsn,
		BaselineDir:       localDir,
		LocalKeepNewest:   DefaultLocalKeepNewest,
		BaselineS3:        strings.TrimSpace(req.BaselineS3),
		NoArchive:         req.NoArchive,
		ArchiveS3:         strings.TrimSpace(req.ArchiveS3),
		S3Endpoint:        strings.TrimSpace(req.S3Endpoint),
		S3PathStyle:       strings.TrimSpace(req.S3PathStyle),
		S3Region:          strings.TrimSpace(req.S3Region),
		S3AccessKeyID:     s3KeyID,
		S3SecretAccessKey: s3Secret,
		SourceDSN:         sourceDSN,
		RouteDSN:          routeDSN,
		SourceServerID:    req.SourceServerID,
		Schemas:           req.Schemas,
		Flavor:            flavor,
		SourceSlot:        strings.TrimSpace(req.SourceSlot),
		SourcePublication: strings.TrimSpace(req.SourcePublication),
		SSLMode:           ssl.Mode,
		SSLCA:             ssl.CA,
		SSLCert:           ssl.Cert,
		SSLKey:            ssl.Key,
	}, deriveIndex, nil
}

// resolveSourceSSL is the source TLS req leaves an entry with, over what old
// stores (the zero entry on a create): each field the request names
// replaces the stored one, trimmed (the mode lower-cased, as MySQL reads
// its ssl-mode); the rest are kept. Refused: a mode that is not one, a
// client certificate without its key or the other way round, and any value
// for a PostgreSQL source, which sets TLS in its URL. The files are not
// read here: the checks read them, as capture will.
func resolveSourceSSL(req serverRequest, old ServerEntry, flavor string) (config.SSL, error) {
	out := config.SSL{Mode: old.SSLMode, CA: old.SSLCA, Cert: old.SSLCert, Key: old.SSLKey}
	sent := false
	for _, f := range []struct {
		in  *string
		dst *string
	}{{req.SSLMode, &out.Mode}, {req.SSLCA, &out.CA}, {req.SSLCert, &out.Cert}, {req.SSLKey, &out.Key}} {
		if f.in != nil {
			*f.dst = strings.TrimSpace(*f.in)
			sent = sent || *f.dst != ""
		}
	}
	out.Mode = strings.ToLower(out.Mode)
	if flavor == FlavorPostgres {
		if sent {
			return config.SSL{}, errors.New("a PostgreSQL source sets its TLS in its URL (sslmode=..., sslrootcert=...), not with ssl_mode, ssl_ca, ssl_cert or ssl_key")
		}
		return out, nil
	}
	if out.Mode != "" && !config.ValidSSLMode(out.Mode) {
		return config.SSL{}, fmt.Errorf("ssl_mode %q is not a TLS mode; use disabled, preferred, required, verify-ca or verify-identity", out.Mode)
	}
	if (out.Cert == "") != (out.Key == "") {
		return config.SSL{}, errors.New("a client certificate and its key are set together: give both ssl_cert and ssl_key, or neither")
	}
	return out, nil
}

// newLocalCopy is what a create asked of its local copy (#1681): want is
// the answer (omitted counts as yes).
type newLocalCopy struct{ want bool }

func localCopyOf(req serverRequest) newLocalCopy {
	return newLocalCopy{want: req.LocalCopy == nil || *req.LocalCopy}
}

// persistNewEntry appends the entry and, when its index is derived, fills that
// in. nameBase is what to call it when nobody typed a name (#1803) — the
// address of the database it reads; it is resolved under the registry's own
// lock, so two people adding the first server for one host cannot both derive
// the same name.
//
// It also gives the server its local snapshot folder (#1681): a named one is
// checked (and created) BEFORE the entry is added, so a refusal leaves
// nothing behind, and one that cannot be used is an errLocalDirInvalid, a bad
// request; the default one is named after the id Add mints, so it lands in a
// follow-up update.
//
// created is the folder THIS request made (named or default), "" when it made
// none: a caller that rolls the entry back afterwards removes it with
// removeCreatedDir. Every failure inside removes it here, so a refused create
// leaves no empty folder behind, and a retry does not add another.
func (s *Server) persistNewEntry(entry ServerEntry, deriveIndex bool, nameBase string, local newLocalCopy) (added ServerEntry, created string, err error) {
	defer func() {
		if err != nil {
			removeCreatedDir(created)
			created = ""
		}
	}()
	// One source family per installation (family.go), with the server given
	// on the command line counted, and before a folder is made for a server
	// that will not be added.
	if err := s.newServerFamilyRefusal(entry.Flavor); err != nil {
		return ServerEntry{}, "", err
	}
	entry.LocalKeepNewest = DefaultLocalKeepNewest
	if entry.BaselineDir != "" {
		fresh := !dirExists(entry.BaselineDir)
		// On serve this only checks: it creates no folder (mayCreateFolders).
		if err := s.prepareLocalSnapshotDir(entry.BaselineDir); err != nil {
			return ServerEntry{}, "", err
		}
		if fresh && s.mayCreateFolders {
			created = entry.BaselineDir
		}
		// A named folder that already holds snapshots keeps all of them: the
		// new server's default count would otherwise remove them on the
		// next prune, and nobody chose that for copies already there.
		if n, err := baseline.CountLocalSnapshots(entry.BaselineDir); err != nil || n > 0 {
			entry.LocalKeepNewest = 0
		}
	}
	entry.DefaultScheduleOnFirst = defaultScheduleBounded(entry)
	added, err = s.cm.reg.AddAutoNamed(entry, nameBase)
	if err != nil {
		return ServerEntry{}, created, err
	}
	if deriveIndex {
		// The id is minted by Add, so the derived DSN lands in a follow-up
		// update. A failure here rolls the entry back rather than leaving a
		// half-configured server.
		derived, dErr := s.monitorCtrl.DeriveIndexDSN(added.ID)
		if dErr == nil {
			added.DSN = derived
			dErr = s.cm.reg.Update(added)
		}
		if dErr != nil {
			if delErr := s.cm.reg.UndoAdd(added.ID); delErr != nil {
				slog.Error("could not remove a half-configured server after its index DSN could not be set",
					"server", added.Name, "id", added.ID, "error", delErr.Error())
			}
			return ServerEntry{}, created, fmt.Errorf("could not choose where this server's changes are kept: %w", dErr)
		}
	}
	// A daemon started with its own --baseline-dir/--baseline-s3 no longer
	// backs a server with no location of its own (#1684), so a create that
	// does not answer gets a folder of its own there too: left empty, the
	// server would have no snapshots at all.
	// Only where DBTrail takes the snapshots: the read-only serve creates no
	// folders, so a server it adds gets none and answers no until it is
	// given one.
	if s.mayCreateFolders && local.want && added.BaselineDir == "" {
		if def := s.cm.reg.DefaultBaselineDir(added.ID); def != "" {
			fresh := !dirExists(def)
			if err := prepareLocalSnapshotDir(def); err != nil {
				// Every server keeps a local copy (#2431): one created
				// without it would keep its snapshots only in S3, or
				// nowhere, so the create is undone and says why.
				if delErr := s.cm.reg.UndoAdd(added.ID); delErr != nil {
					slog.Error("could not remove a server whose snapshot folder could not be made",
						"server", added.Name, "id", added.ID, "error", delErr.Error())
				}
				return ServerEntry{}, created, fmt.Errorf("make this server's snapshot folder: %w", err)
			} else {
				if fresh {
					created = def
				}
				added.BaselineDir = def
				if err := s.cm.reg.Update(added); err != nil {
					if delErr := s.cm.reg.UndoAdd(added.ID); delErr != nil {
						slog.Error("could not remove a server whose snapshot folder could not be saved",
							"server", added.Name, "id", added.ID, "error", delErr.Error())
					}
					return ServerEntry{}, created, fmt.Errorf("save the snapshot folder: %w", err)
				}
			}
		}
	}
	return added, created, nil
}

// DefaultBackupEvery is the snapshot cadence a new server starts with once
// its first snapshot is taken: the SQL port answers from the last snapshot by
// default, so this is how far behind its answers are until the operator picks
// another on the Snapshots page.
const DefaultBackupEvery = "5m"

// DefaultUploadEvery is how often a NEW schedule on a server with an S3
// destination sends a snapshot there (#2658): once a day, not at each
// update. A schedule of minutes that uploaded every run filled the bucket
// with snapshots nobody asked for, and DBTrail does not remove them unless
// told to. Spelled as the Snapshots page's own choice spells 24 hours.
const DefaultUploadEvery = "1d"

// defaultUploadEvery is the upload interval a new schedule running every
// `every` starts with on e when nobody chose one: DefaultUploadEvery on a
// server with an S3 destination, "" (each update) on one without, where
// there is nothing to send. An `every` longer than a day gets "" too: each
// run is already rarer than the default, and an upload interval shorter
// than the runs is refused. One that does not parse gets "": the schedule's
// own check then names the fault.
func defaultUploadEvery(e ServerEntry, every string) string {
	if strings.TrimSpace(e.BaselineS3) == "" {
		return ""
	}
	want, err := cliutil.ParseInterval(DefaultUploadEvery)
	if err != nil {
		return ""
	}
	if d, err := cliutil.ParseInterval(strings.TrimSpace(every)); err != nil || d > want {
		return ""
	}
	return DefaultUploadEvery
}

// startUploadIntervalWithFirstDestination gives the schedule of a server that
// just got its FIRST S3 destination the default upload interval (#2658),
// inside the registry's own write, so every path that can set a destination
// (the snapshot settings, the server form, the API, the terminal) does it,
// and none can save the destination without it.
//
// Without this, the common path uploaded at every update: a server is added
// with no bucket, its default schedule starts with no interval (there is
// nothing to send), and days later the operator adds the bucket. The
// schedule "already exists" and its empty interval now means each update: a
// snapshot in the bucket every 5 minutes, which is what the default exists
// to prevent.
//
// It overrides nothing anyone chose: an interval cannot be set on a server
// with no destination, so an empty one there was never a choice. A server
// that ALREADY had a destination keeps its empty interval (each update was
// chosen, or was the default it was saved under), and so does one whose
// destination only moves to another bucket.
func startUploadIntervalWithFirstDestination(old ServerEntry, e *ServerEntry) {
	if strings.TrimSpace(old.BaselineS3) != "" || strings.TrimSpace(e.BaselineS3) == "" {
		return
	}
	if e.BackupSchedule == nil || strings.TrimSpace(e.BackupSchedule.UploadEvery) != "" {
		return
	}
	// Each update was in force beside the destination this server had
	// before (#2675, rememberEachUpdate): a destination added again keeps it.
	if e.BackupSchedule.UploadEachUpdate {
		return
	}
	every := defaultUploadEvery(*e, e.BackupSchedule.Every)
	if every == "" {
		return
	}
	// A copy: the schedule the caller holds is not this entry's to change.
	sched := *e.BackupSchedule
	sched.UploadEvery = every
	e.BackupSchedule = &sched
	slog.Info(uploadIntervalStartedMsg(every), "server", e.Name, "every", sched.Every, "destination", e.BaselineS3)
}

// rememberEachUpdate records, inside the registry's own write, that a server
// losing its S3 destination was sending to it at each update (#2675): the
// empty interval was in force beside a destination, which is what a choice
// of each update looks like, and a schedule saved before #2658 too. Without
// it, removing the destination and adding one again turned each update into
// the default of once a day, since an empty interval on a server with no
// destination is never a choice (startUploadIntervalWithFirstDestination).
func rememberEachUpdate(old ServerEntry, e *ServerEntry) {
	if strings.TrimSpace(old.BaselineS3) == "" || strings.TrimSpace(e.BaselineS3) != "" {
		return
	}
	if e.BackupSchedule == nil || strings.TrimSpace(e.BackupSchedule.UploadEvery) != "" || e.BackupSchedule.UploadEachUpdate {
		return
	}
	// A copy: the schedule the caller holds is not this entry's to change.
	sched := *e.BackupSchedule
	sched.UploadEachUpdate = true
	e.BackupSchedule = &sched
}

// uploadIntervalStartedMsg is the daemon's line when a first S3 destination
// starts the upload interval of a schedule that had none.
func uploadIntervalStartedMsg(every string) string {
	return "console: this server got its first S3 destination, so its schedule now sends a snapshot there every " + every +
		", not at each update; change it on the " + PageSnapshots + " page"
}

// defaultScheduleBounded says a server's local copies stay bounded under a
// schedule: only its newest LocalKeepNewest are kept. With an S3
// destination too since #2658: the count governs the folder there as well,
// and the default schedule sends to the bucket once a day
// (DefaultUploadEvery), so neither side grows by a snapshot every run.
func defaultScheduleBounded(e ServerEntry) bool {
	return e.LocalKeepNewest > 0
}

// ActivateDefaultSchedule starts a snapshot every DefaultBackupEvery on a
// server created with DefaultScheduleOnFirst, called once a snapshot of it
// completes. The mark is cleared whatever happens: it is a one-time offer. A
// schedule is saved only where none was chosen, the copies stay bounded, and
// CheckBackupSchedule passes (the Snapshots page's own check); otherwise the
// log says why and the server keeps none, as before.
func (s *Server) ActivateDefaultSchedule(id string) {
	e, ok := s.cm.reg.Get(id)
	if !ok || !e.DefaultScheduleOnFirst {
		return
	}
	sched := BackupSchedule{Every: DefaultBackupEvery, UploadEvery: defaultUploadEvery(e, DefaultBackupEvery)}
	start := e.BackupSchedule == nil && defaultScheduleBounded(e)
	if start {
		// Outside the registry's lock: the gates read the registry too.
		if err := CheckBackupSchedule(e, sched, s.scheduleGates()); err != nil {
			slog.Info("console: the default snapshot schedule was not started", "server", e.Name, "reason", err.Error())
			start = false
		}
	}
	started := false
	// The write re-reads the entry under the lock: a schedule the operator
	// saved or removed since (which clears the mark), or a location changed
	// since the check, wins over this background write.
	err := s.cm.reg.UpdateWith(id, func(cur ServerEntry) (ServerEntry, bool) {
		if !cur.DefaultScheduleOnFirst {
			return cur, false
		}
		cur.DefaultScheduleOnFirst = false
		if start && cur.BackupSchedule == nil && defaultScheduleBounded(cur) &&
			cur.BaselineDir == e.BaselineDir && cur.BaselineS3 == e.BaselineS3 && cur.DSN == e.DSN && cur.SourceDSN == e.SourceDSN {
			cur.BackupSchedule = &sched
			started = true
		}
		return cur, true
	})
	if err != nil {
		slog.Warn("console: could not save a server's default snapshot schedule", "server", e.Name, "error", err.Error())
		return
	}
	if started {
		if s.backupSchedules != nil {
			s.backupSchedules.Observe(id, sched, time.Now().UTC())
		}
		slog.Info(defaultScheduleStartedMsg(sched), "server", e.Name)
	}
}

// defaultScheduleStartedMsg is the daemon's line when the default schedule
// starts: how often the copy updates and, with an S3 destination, how often
// a snapshot is sent there.
func defaultScheduleStartedMsg(sched BackupSchedule) string {
	msg := "console: first snapshot taken, a snapshot every " + sched.Every + " starts now"
	if sched.UploadEvery != "" {
		msg += ", and one is sent to S3 every " + sched.UploadEvery
	}
	return msg + "; change it on the " + PageSnapshots + " page"
}

// dirExists reports whether path names something already there. Anything but
// a clear "does not exist" counts as existing: removeCreatedDir must never
// take a folder this request did not make.
func dirExists(path string) bool {
	_, err := os.Stat(path)
	return !os.IsNotExist(err)
}

// removeCreatedDir removes a folder this request created, when the server it
// was made for is rolled back. os.Remove, never RemoveAll: it only succeeds on
// an EMPTY folder, so it can never take a snapshot with it. A failure is
// logged and nothing more; the entry's rollback is what matters.
func removeCreatedDir(dir string) {
	if dir == "" {
		return
	}
	if err := os.Remove(dir); err != nil && !os.IsNotExist(err) {
		slog.Warn("console: a snapshot folder made for a server that was rolled back could not be removed",
			"dir", dir, "error", err)
	}
}

// newEntryErrStatus is the status of a persistNewEntry refusal: a folder
// that cannot be used is the request's fault, the rest is the registry's.
func newEntryErrStatus(err error) int {
	if errors.Is(err, errLocalDirInvalid) {
		return http.StatusBadRequest
	}
	return registryErrStatus(err)
}

// handleServersUpdate serves PUT /api/servers/{id}. Password semantics:
// omitted/null keeps the stored one, "" clears it, a value replaces it. A
// DSN-affecting change evicts (and closes) the cached connection; a
// baseline/no-archive-only change rebuilds the derived flags in place.
func (s *Server) handleServersUpdate(w http.ResponseWriter, r *http.Request) {
	s.updateServer(w, r, false)
}

// handleServersPatch serves PATCH /api/servers/{id}: the same edit, where a
// field the body leaves out keeps its stored value.
//
// PUT is the edit form's route. The form always sends every field, so there
// a missing field means "cleared", and a caller that sends two fields to
// change two things clears the rest: the schema filter, the archive bucket,
// the S3 store. PATCH is for that caller, a script or a command.
func (s *Server) handleServersPatch(w http.ResponseWriter, r *http.Request) {
	s.updateServer(w, r, true)
}

// keepUnsent gives req the stored value of every field the body did not
// name and that PUT would otherwise clear. The fields with a keep rule of
// their own (the two DSNs and their passwords, the S3 secret, the snapshot
// fields, the forwarding account, the flavor) are left to those rules.
func keepUnsent(req *serverRequest, old ServerEntry, sent map[string]json.RawMessage) {
	has := func(field string) bool { _, ok := sent[field]; return ok }
	if !has("name") {
		req.Name = old.Name
	}
	if !has("archive_s3") {
		req.ArchiveS3 = old.ArchiveS3
	}
	if !has("s3_endpoint") {
		req.S3Endpoint = old.S3Endpoint
	}
	if !has("s3_path_style") {
		req.S3PathStyle = old.S3PathStyle
	}
	if !has("s3_region") {
		req.S3Region = old.S3Region
	}
	// An access key left out keeps the pair; resolveS3Keys then keeps the
	// stored secret for the same key.
	if !has("s3_access_key_id") {
		req.S3AccessKeyID = old.S3AccessKeyID
	}
	if !has("source_server_id") {
		req.SourceServerID = old.SourceServerID
	}
	if !has("schemas") {
		req.Schemas = old.Schemas
	}
	if !has("source_slot") {
		req.SourceSlot = old.SourceSlot
	}
	if !has("source_publication") {
		req.SourcePublication = old.SourcePublication
	}
}

// updateServer is PUT and PATCH /api/servers/{id}. patch says a field the
// body leaves out keeps its stored value (keepUnsent).
func (s *Server) updateServer(w http.ResponseWriter, r *http.Request, patch bool) {
	id := r.PathValue("id")
	if id == bootServerID {
		writeJSONError(w, http.StatusConflict, "the command-line server cannot be edited; it mirrors --index-dsn")
		return
	}
	old, ok := s.cm.reg.Get(id)
	if !ok {
		writeJSONError(w, http.StatusNotFound, ErrUnknownServer.Error())
		return
	}
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	var req serverRequest
	if err := json.NewDecoder(bytes.NewReader(raw)).Decode(&req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	// The snapshot fields are edited on the Snapshots page (#1681): a
	// request that leaves them out keeps what is stored, so a connection
	// form opened before a folder change cannot put the old folder back.
	var sent map[string]json.RawMessage
	_ = json.Unmarshal(raw, &sent)
	if patch {
		// An edit that names nothing is a mistake, not "change nothing".
		if len(sent) == 0 {
			writeJSONError(w, http.StatusBadRequest, "name at least one field to change")
			return
		}
		keepUnsent(&req, old, sent)
	}
	if _, ok := sent["baseline_dir"]; !ok {
		req.BaselineDir = old.BaselineDir
	} else if strings.TrimSpace(req.BaselineDir) == "" && old.BaselineDir != "" {
		writeJSONError(w, http.StatusBadRequest, localDirRequiredMsg)
		return
	}
	if _, ok := sent["baseline_s3"]; !ok {
		req.BaselineS3 = old.BaselineS3
	}
	if _, ok := sent["no_archive"]; !ok {
		req.NoArchive = old.NoArchive
	}
	dsn, err := buildDSN(req, old.DSN)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	// Flavor is immutable: the capture engine, per-source index DB layout, and
	// stream_state are all keyed to it. Changing it means a fresh entry.
	flavor := old.SourceFlavor()
	if req.Flavor != "" {
		reqFlavor, ferr := NormalizeFlavor(req.Flavor)
		if ferr != nil {
			writeJSONError(w, http.StatusBadRequest, ferr.Error())
			return
		}
		// Between MySQL and MariaDB the saved type is capture's to set
		// (Registry.CorrectSourceFlavor): a form opened before capture
		// corrected it still sends the old value, which is not a request to
		// change it. The stored value stays.
		if reqFlavor != flavor && !(mysqlFamily(reqFlavor) && mysqlFamily(flavor)) {
			writeJSONError(w, http.StatusBadRequest, "source flavor cannot be changed; delete and re-create the server")
			return
		}
	}
	sourceDSN, err := buildSourceDSN(req, old.SourceDSN, flavor)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := validatePGSourceMonitorConfig(flavor, sourceDSN, req.SourceSlot, req.SourcePublication); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	ssl, err := resolveSourceSSL(req, old, flavor)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	// Changing the SOURCE of a live stream mid-flight would silently re-point
	// replication; demand an explicit stop first so the 3am operator sees
	// what they're doing. Its TLS too: the running stream keeps the
	// connection it opened under the old settings.
	if sourceDSN != old.SourceDSN && s.monitorActive(id) {
		writeJSONError(w, http.StatusConflict, "this server is being monitored; stop monitoring before changing its source")
		return
	}
	if ssl != (config.SSL{Mode: old.SSLMode, CA: old.SSLCA, Cert: old.SSLCert, Key: old.SSLKey}) && s.monitorActive(id) {
		writeJSONError(w, http.StatusConflict, "this server is being monitored; stop monitoring before changing the TLS it uses to its source")
		return
	}
	// The forwarding account (#2079). No monitoring guard: it is read when a
	// client connects to the port, so a change applies to connections opened
	// after it and capture never uses it.
	routeDSN, err := buildRouteDSN(req, old.RouteDSN, old.SourceDSN, sourceDSN, flavor)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	s3KeyID, s3Secret, err := resolveS3Keys(req, old.S3AccessKeyID, old.S3SecretAccessKey)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.BaselineDir) == "" && strings.TrimSpace(req.BaselineS3) != "" && strings.TrimSpace(req.BaselineS3) != old.BaselineS3 {
		writeJSONError(w, http.StatusBadRequest, localDirWithS3Msg)
		return
	}
	// A folder this edit changes is checked the way the backup settings
	// check it (#1681); an unchanged one is left alone, so a server whose
	// folder broke can still have its connection edited.
	if req.BaselineDir != old.BaselineDir && req.BaselineDir != "" {
		if err := s.prepareLocalSnapshotDir(req.BaselineDir); err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := adoptsSnapshots(req.BaselineDir, old.LocalKeepNewest); err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	entry := ServerEntry{
		ID:          id,
		Name:        strings.TrimSpace(req.Name),
		DSN:         dsn,
		BaselineDir: req.BaselineDir,
		BaselineS3:  strings.TrimSpace(req.BaselineS3),
		NoArchive:   req.NoArchive,
		ArchiveS3:   strings.TrimSpace(req.ArchiveS3),
		S3Endpoint:  strings.TrimSpace(req.S3Endpoint),
		S3PathStyle: strings.TrimSpace(req.S3PathStyle),
		S3Region:    strings.TrimSpace(req.S3Region),
		// Resolved over the stored keys: this entry is built fresh, so a
		// secret the form left blank would otherwise be wiped.
		S3AccessKeyID:     s3KeyID,
		S3SecretAccessKey: s3Secret,
		SourceDSN:         sourceDSN,
		RouteDSN:          routeDSN,
		// The verbs that flip monitoring intent arrive with the supervisor
		// (phase 3); a plain edit must not silently start or stop anything.
		MonitorDesired: old.MonitorDesired,
		// The schedule has its own endpoints; an edit of the connection must
		// not silently remove it.
		BackupSchedule:         old.BackupSchedule,
		DefaultScheduleOnFirst: old.DefaultScheduleOnFirst,
		// Local retention (#1681) is set on the backup settings; a plain
		// edit must not turn it off by omission.
		LocalKeepNewest: old.LocalKeepNewest,
		// So is the SQL mirror's switch (#2302).
		NoSQLMirror: old.NoSQLMirror,
		// And the S3 age (#2596), kept while the destination stays: one set
		// for a prefix must not follow the server to another.
		BaselineS3Retain:  keepS3Retain(old, strings.TrimSpace(req.BaselineS3)),
		SourceServerID:    req.SourceServerID,
		Schemas:           req.Schemas,
		Flavor:            flavor,
		SourceSlot:        strings.TrimSpace(req.SourceSlot),
		SourcePublication: strings.TrimSpace(req.SourcePublication),
		// Source TLS (#879): kept from the stored entry unless the request
		// names a field (#3257, resolveSourceSSL), so the edit form, which
		// sends none, does not wipe a configured verify-ca / mutual-TLS source
		// connection.
		SSLMode: ssl.Mode,
		SSLCA:   ssl.CA,
		SSLCert: ssl.Cert,
		SSLKey:  ssl.Key,
	}
	s3AgeMu.Lock()
	// The S3 age is asked of the entry this save will write, built on the
	// entry as it is now (every writer of the S3 fields holds s3AgeMu).
	now, _ := s.cm.reg.Get(id)
	probe := formOnto(now, old, entry)
	if all := s.cm.reg.List(); !mayLowerS3Age(w, r, all, withEntry(all, entry.ID, &probe)) {
		s3AgeMu.Unlock()
		return
	}
	// Only what this form changed, on the entry as it is now (#2658, #2675):
	// the count of snapshots to keep, the schedule, the monitoring intent,
	// the SQL mirror's switch and every field a save made since this
	// request read the entry keep their value, a folder moved meanwhile
	// included. A whole-entry write would put a stale count or folder back,
	// and a stale count deletes. The folder this form moves to is asked
	// about under the lock, with the count it will have.
	var refused error
	err = s.cm.reg.UpdateWith(id, func(cur ServerEntry) (ServerEntry, bool) {
		next := formOnto(cur, old, entry)
		if err := adoptionUnderLock(cur, old, next, false); err != nil {
			refused = err
			return cur, false
		}
		entry = next
		return next, true
	})
	s3AgeMu.Unlock()
	if refused != nil {
		writeJSONError(w, http.StatusBadRequest, refused.Error())
		return
	}
	if err != nil {
		writeJSONError(w, registryErrStatus(err), err.Error())
		return
	}
	// The account the port forwards with for this server changed (a
	// forwarding account saved, changed or removed, or the source itself):
	// its open connections on the port still hold the previous account's
	// connection to the source, so they are closed and reconnect.
	if forwardChanged(old, entry) {
		s.dropRoutedConns(id, "the account the port forwards with changed", forwardDSNOf(old), old.SourceSSL())
	}
	if dsn != old.DSN {
		s.cm.evict(id)                   // connection points at the old DSN; close and reopen lazily
		s.sessionProfiles.invalidate(id) // its cached profile rules were resolved against the old index (#1075)
	} else {
		s.cm.rebuildDerived(entry) // keep the db, recompute baseline/no-archive gates
	}
	// A change of the schemas reaches capture only when it restarts (#3780).
	edit := s.applySchemasEdit(context.WithoutCancel(r.Context()), old, entry)
	writeJSON(w, http.StatusOK, serverEditResponse{serverDTO: s.entryDTO(entry), SchemasEdit: edit})
}

// formOnto is the connection form's save applied to cur, the entry as it is
// now: each field the form owns that it changed from old (the entry as the
// request read it), and nothing else (#2675). The form builds its entry from
// old for the fields it does not show, so copying it whole put back what a
// save made in between: a folder, a stopped capture, the SQL mirror's
// switch. The flavor is written as the form resolved it: it cannot change
// (the request is refused before this), and the registry keeps the stored
// one within MySQL and MariaDB. The S3 age goes with a destination this
// form moves (keepS3Retain), so it is cleared when the destination it
// writes is not the one cur has.
func formOnto(cur, old, form ServerEntry) ServerEntry {
	next := cur
	str := func(dst *string, was, now string) {
		if now != was {
			*dst = now
		}
	}
	str(&next.Name, old.Name, form.Name)
	str(&next.DSN, old.DSN, form.DSN)
	str(&next.BaselineDir, old.BaselineDir, form.BaselineDir)
	str(&next.BaselineS3, old.BaselineS3, form.BaselineS3)
	if form.NoArchive != old.NoArchive {
		next.NoArchive = form.NoArchive
	}
	str(&next.ArchiveS3, old.ArchiveS3, form.ArchiveS3)
	str(&next.S3Endpoint, old.S3Endpoint, form.S3Endpoint)
	str(&next.S3PathStyle, old.S3PathStyle, form.S3PathStyle)
	str(&next.S3Region, old.S3Region, form.S3Region)
	str(&next.S3AccessKeyID, old.S3AccessKeyID, form.S3AccessKeyID)
	str(&next.S3SecretAccessKey, old.S3SecretAccessKey, form.S3SecretAccessKey)
	str(&next.SourceDSN, old.SourceDSN, form.SourceDSN)
	str(&next.RouteDSN, old.RouteDSN, form.RouteDSN)
	if form.SourceServerID != old.SourceServerID {
		next.SourceServerID = form.SourceServerID
	}
	str(&next.Schemas, old.Schemas, form.Schemas)
	str(&next.SourceSlot, old.SourceSlot, form.SourceSlot)
	str(&next.SourcePublication, old.SourcePublication, form.SourcePublication)
	str(&next.SSLMode, old.SSLMode, form.SSLMode)
	str(&next.SSLCA, old.SSLCA, form.SSLCA)
	str(&next.SSLCert, old.SSLCert, form.SSLCert)
	str(&next.SSLKey, old.SSLKey, form.SSLKey)
	next.Flavor = form.Flavor
	if normS3(next.BaselineS3) != normS3(cur.BaselineS3) {
		next.BaselineS3Retain = ""
	}
	return next
}

// handleServersDelete serves DELETE /api/servers/{id}.
func (s *Server) handleServersDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == bootServerID {
		writeJSONError(w, http.StatusConflict, "the command-line server cannot be deleted; stop the console instead")
		return
	}
	if s.monitorActive(id) {
		writeJSONError(w, http.StatusConflict, "this server is being monitored; stop monitoring before deleting it")
		return
	}
	deleted, _ := s.cm.reg.Get(id)
	s3AgeMu.Lock()
	if all := s.cm.reg.List(); !mayLowerS3Age(w, r, all, withEntry(all, id, nil)) {
		s3AgeMu.Unlock()
		return
	}
	err := s.cm.reg.Delete(id)
	s3AgeMu.Unlock()
	if err != nil {
		writeJSONError(w, registryErrStatus(err), err.Error())
		return
	}
	s.cm.evict(id)
	s.sessionProfiles.invalidate(id) // purge its cached profile rules (#1075)
	s.dropRoutedConns(id, "the server was deleted", forwardDSNOf(deleted), deleted.SourceSSL())
	s.dropLoginConns(id, "the server was deleted")
	w.WriteHeader(http.StatusNoContent)
}

// monitorActive reports whether the supervisor has a live (running or
// starting) stream for the entry. Always false on the standalone console.
// A MySQL stream cut off from its source reads failed (MonitorErrSourceLost,
// #3549) but its run is alive and still reconnects to the source it has: it
// counts as live, so its source is not changed or deleted under it.
func (s *Server) monitorActive(id string) bool {
	if s.monitorCtrl == nil {
		return false
	}
	switch st := s.monitorCtrl.Status(id); st.State {
	case "running", "pending":
		return true
	case "failed":
		return st.ErrorCode == MonitorErrSourceLost
	}
	return false
}

// ─── monitor verbs ───────────────────────────────────────────────────────────

type monitorStartResponse struct {
	Doctor *DoctorReport `json:"doctor"`
	// Started reports whether the stream was actually launched. False when
	// the doctor failed a required check — the response then carries the
	// remediation cards and nothing was touched.
	Started bool          `json:"started"`
	Monitor MonitorStatus `json:"monitor"`
}

// readOnlyConsoleRefusal is what every verb that would START something answers
// on a process that only reads. One constant, reused rather than re-worded, so
// the same situation is not described two ways.
const readOnlyConsoleRefusal = "this DBTrail only reads and cannot capture; to capture from a database, run it as `bintrail-console watch`"

// requireMonitorEntry centralizes the verb gates: a supervisor must be wired
// (403 on the standalone read-only console), the entry must exist (404), and
// — for start — must have a source configured (400, checked by the caller).
func (s *Server) requireMonitorEntry(w http.ResponseWriter, id string) (ServerEntry, bool) {
	if s.monitorCtrl == nil {
		writeJSONError(w, http.StatusForbidden, readOnlyConsoleRefusal)
		return ServerEntry{}, false
	}
	if id == bootServerID {
		writeJSONError(w, http.StatusConflict,
			"the command-line server is already streamed by this process; monitor verbs apply to registry servers")
		return ServerEntry{}, false
	}
	e, ok := s.cm.reg.Get(id)
	if !ok {
		writeJSONError(w, http.StatusNotFound, ErrUnknownServer.Error())
		return ServerEntry{}, false
	}
	return e, true
}

// handleMonitorStart serves POST /api/servers/{id}/monitor/start: doctor
// preflight → (auto-start policy) launch the supervised stream. When any
// required check fails, nothing starts and the report's remediation cards
// come back for the UI — the operator fixes and retries.
func (s *Server) handleMonitorStart(w http.ResponseWriter, r *http.Request) {
	e, ok := s.requireMonitorEntry(w, r.PathValue("id"))
	if !ok {
		return
	}
	if e.SourceDSN == "" {
		writeJSONError(w, http.StatusBadRequest,
			"this server has no source configured; set the source connection first")
		return
	}
	if authKindFrom(r.Context()) == authKindRegistration && !registrationMayUseSource(w, r, e) {
		return
	}

	// A monitor start is an operator action whose outcome must be visible from
	// the host (docker logs), not only in the browser that fired it — a
	// preflight failure that travels solely over HTTP is a silent failure.
	slog.Info("monitor: start requested", "server", e.Name, "id", e.ID)

	report, err := s.monitorCtrl.Doctor(r.Context(), e)
	if err != nil {
		slog.Error("monitor: preflight could not run", "server", e.Name, "id", e.ID, "error", err.Error())
		writeJSONError(w, http.StatusInternalServerError, "doctor: "+err.Error())
		return
	}
	if report.Failed > 0 {
		slog.Warn("monitor: preflight failed — not starting",
			"server", e.Name, "id", e.ID,
			"failed", report.Failed, "passed", report.Passed,
			"failures", failedCheckSummary(report))
		writeJSON(w, http.StatusOK, monitorStartResponse{
			Doctor:  report,
			Started: false,
			Monitor: s.monitorCtrl.Status(e.ID),
		})
		return
	}

	// Doctor green → record intent first (the supervisor reconciles desired
	// state at boot, so a crash right after this line still resumes), then
	// launch. Both halves live in startEntry (connect.go), which the Connect
	// check shares, so the order cannot drift between the two callers. This
	// one does NOT roll the entry back on failure: the entry already existed
	// before the request, so removing it would delete somebody's server.
	slog.Info("monitor: preflight passed, starting stream", "server", e.Name, "id", e.ID)
	if err := s.startEntry(r.Context(), e); err != nil {
		if errors.Is(err, errStartFailed) {
			slog.Error("monitor: start failed after green preflight", "server", e.Name, "id", e.ID, "error", err.Error())
			writeJSONError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSONError(w, registryErrStatus(err), err.Error())
		return
	}
	slog.Info("monitor: stream started", "server", e.Name, "id", e.ID)
	if authKindFrom(r.Context()) == authKindRegistration {
		slog.Info("console: capture started with the registration token", "actor", registrationTokenActor, "server", e.Name, "id", e.ID)
	}
	writeJSON(w, http.StatusOK, monitorStartResponse{
		Doctor:  report,
		Started: true,
		Monitor: s.monitorCtrl.Status(e.ID),
	})
}

// failedCheckSummary joins a report's failed checks into one log-friendly
// line ("Source MySQL connection: dial tcp …; Replication grants: …"). The
// details are already DSN-scrubbed by the supervisor's Doctor, so this is safe
// to log — it carries the host:port and error the operator needs without the
// credentials.
func failedCheckSummary(report *DoctorReport) string {
	var b strings.Builder
	for _, c := range report.Checks {
		if c.Status != "fail" {
			continue
		}
		if b.Len() > 0 {
			b.WriteString("; ")
		}
		b.WriteString(c.Name)
		if c.Detail != "" {
			b.WriteString(": ")
			b.WriteString(c.Detail)
		}
	}
	return b.String()
}

// handleMonitorStop serves POST /api/servers/{id}/monitor/stop.
func (s *Server) handleMonitorStop(w http.ResponseWriter, r *http.Request) {
	e, ok := s.requireMonitorEntry(w, r.PathValue("id"))
	if !ok {
		return
	}
	// Clear intent first: if the process dies mid-stop, boot reconciliation
	// must not resurrect a stream the operator asked to stop.
	if e.MonitorDesired {
		if err := s.stopIntent(e); err != nil {
			writeJSONError(w, registryErrStatus(err), err.Error())
			return
		}
	}
	if err := s.monitorCtrl.Stop(r.Context(), e.ID); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "stop monitoring: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"monitor": s.monitorCtrl.Status(e.ID)})
}

// stopIntent records that e is no longer to be captured: only that field,
// on the entry as it is now (#2658), so a whole-entry write cannot put back
// what a save made since the request read e, a count of snapshots to keep
// included. startEntry's counterpart; apart from the handler so it can be
// driven with an entry read before another save (#2675).
func (s *Server) stopIntent(e ServerEntry) error {
	return s.cm.reg.UpdateWith(e.ID, func(cur ServerEntry) (ServerEntry, bool) {
		cur.MonitorDesired = false
		return cur, true
	})
}

// handleMonitorStatus serves GET /api/servers/{id}/monitor.
func (s *Server) handleMonitorStatus(w http.ResponseWriter, r *http.Request) {
	e, ok := s.requireMonitorEntry(w, r.PathValue("id"))
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"monitor": s.monitorCtrl.Status(e.ID)})
}

// handleServersTest serves POST /api/servers/test (unsaved candidate) and
// POST /api/servers/{id}/test (stored entry, optionally overridden by a body —
// with keep-password merge, so "edit then test before saving" works without
// retyping the secret).
//
// The probe is write-free by construction: Connect (Ping), SELECT VERSION(),
// two information_schema lookups, Close. No EnsureSchema, no caching. It
// returns 200 with ok:false on an unreachable server — a failed probe is a
// RESULT, not a transport error.
func (s *Server) handleServersTest(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	stored := ""
	// monitored: the entry is a source dbtrail provisions an index for. Its
	// per-source index DB only exists after a successful Start, so an
	// Unknown-database probe error is "not started yet", not "unreachable".
	monitored := false
	// saved is the registry entry under test, when there is one: its S3 store
	// is what the row's Test button probes.
	var saved ServerEntry
	hasSaved := false
	if id != "" && id != bootServerID {
		e, ok := s.cm.reg.Get(id)
		if !ok {
			writeJSONError(w, http.StatusNotFound, ErrUnknownServer.Error())
			return
		}
		stored = e.DSN
		monitored = e.SourceDSN != ""
		saved, hasSaved = e, true
	}
	if id == bootServerID {
		_, stored = s.cm.bootInfo()
	}

	// An empty body means "test the stored DSN as-is"; anything else must parse.
	// Read whole, and decoded twice: the S3 half needs to know which fields
	// were SENT, since the form sends every S3 field and the row's button none.
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	var req serverRequest
	var sent map[string]json.RawMessage
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		_ = json.Unmarshal(raw, &sent) // an object: req decoded from it
	}

	// A new server on the monitor-first form carries only its SOURCE (#1767):
	// its index is derived when it is saved, so there is no index DSN to probe
	// and the path below answered "nothing to test". Test runs the source half
	// of the startup checks Save runs instead, on the source as typed, saving
	// and starting nothing: one implementation, so Test cannot pass what Save
	// refuses. A form that names its own index keeps the index probe.
	if id == "" && s.monitorCtrl != nil && indexIsDerived(req) {
		s.testUnsavedSource(w, r, req, sent)
		return
	}

	dsn := stored
	if req.DSN != "" || req.Host != "" || req.Port != "" || req.User != "" || req.DBName != "" || req.Password != nil {
		built, err := buildDSN(req, stored)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		// This probe is open to servers:read (authz.go), and the body picks
		// the destination. The stored password (kept when the body omits it)
		// must reach only the stored server's own host and user: a changed
		// host with the password left out would forward the saved credential
		// to a server the caller chose, where a hostile MySQL endpoint can
		// capture it during the handshake. Require it to be re-typed instead.
		// A raw dsn carries its own secret, so the stored one is never merged
		// there; a stored entry with no password has nothing to protect.
		//
		// A hard 400, unlike the S3 half of this probe, which HOLDS a bucket
		// and returns a per-bucket needs_secret result: the index connection
		// is the probe's whole payload, so there is nothing to return once its
		// destination is refused, and a single result cannot carry a hold.
		if req.DSN == "" && req.Password == nil && movesStoredPassword(stored, built) {
			writeJSONError(w, http.StatusBadRequest, "re-enter the password to test a different host, port or user")
			return
		}
		dsn = built
	}
	if dsn == "" {
		writeJSONError(w, http.StatusBadRequest, "nothing to test: no stored DSN and no candidate supplied")
		return
	}
	resp := probeServer(r, dsn, monitored)
	candidate, typed, hold := s3ProbeCandidate(req, sent, saved, hasSaved)
	resp.S3 = probeS3Store(r.Context(), candidate, typed && !sameSavedStore(candidate, saved, hasSaved), hold)
	resp.Route = s.probeRouteAccount(r.Context(), req, saved, hasSaved)
	writeJSON(w, http.StatusOK, resp)
}

// indexIsDerived reports whether a create request leaves the index to be
// derived for its source: no index DSN, host or database typed. Create and
// Test share it, so a stray value in the folded index fields (a browser
// autofilling the password) cannot make Test probe an index Save would not
// use.
func indexIsDerived(req serverRequest) bool {
	return req.DSN == "" && req.Host == "" && req.DBName == ""
}

// testUnsavedSource answers Test connection for a server not saved yet
// (#1767) with the source half of the startup checks. There is no stored
// entry, so no saved credential for the body to send elsewhere: the
// movesStoredPassword guard has nothing to protect here.
func (s *Server) testUnsavedSource(w http.ResponseWriter, r *http.Request, req serverRequest, sent map[string]json.RawMessage) {
	flavor, err := NormalizeFlavor(req.Flavor)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	sourceDSN, err := buildSourceDSN(req, "", flavor)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if sourceDSN == "" {
		writeJSONError(w, http.StatusBadRequest, "fill in the source host, user and password to test them")
		return
	}
	if err := validatePGSourceMonitorConfig(flavor, sourceDSN, req.SourceSlot, req.SourcePublication); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	report, err := s.monitorCtrl.DoctorUnsaved(r.Context(), ServerEntry{
		Name:              strings.TrimSpace(req.Name),
		SourceDSN:         sourceDSN,
		Schemas:           req.Schemas,
		Flavor:            flavor,
		SourceSlot:        strings.TrimSpace(req.SourceSlot),
		SourcePublication: strings.TrimSpace(req.SourcePublication),
	})
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "the startup checks could not run: "+err.Error())
		return
	}
	resp := testResponse{OK: report.Failed == 0, Doctor: report}
	candidate, typed, hold := s3ProbeCandidate(req, sent, ServerEntry{}, false)
	resp.S3 = probeS3Store(r.Context(), candidate, typed, hold)
	resp.Route = s.probeRouteAccount(r.Context(), req, ServerEntry{}, false)
	writeJSON(w, http.StatusOK, resp)
}

// resolveS3Keys merges a create/update request's S3 keys over the saved ones
// (both "" on create). The secret, when sent, is taken as typed: half a pair
// is refused by the registry, never dropped. When omitted it is kept, but only
// for the same access key: a new access key paired with the old secret would
// save keys that never sign, and a cleared access key clears both.
func resolveS3Keys(req serverRequest, oldID, oldSecret string) (id, secret string, err error) {
	id = strings.TrimSpace(req.S3AccessKeyID)
	switch {
	case req.S3SecretAccessKey != nil:
		return id, strings.TrimSpace(*req.S3SecretAccessKey), nil
	case id == "":
		return "", "", nil
	case id != strings.TrimSpace(oldID):
		return "", "", errors.New("type the S3 secret key that goes with the new S3 access key")
	}
	return id, oldSecret, nil
}

// s3ProbeFields are the request fields that describe a server's S3 store.
var s3ProbeFields = []string{"archive_s3", "baseline_s3", "s3_endpoint", "s3_path_style", "s3_region", "s3_access_key_id", "s3_secret_access_key"}

// s3Hold says whether Test connection may sign a request for one bucket.
type s3Hold int

const (
	s3Probe         s3Hold = iota
	s3HoldForSecret        // an access key whose secret is not typed and may not be reused
	s3HoldForKeys          // no keys, toward a host the daemon's own credentials do not already go to
)

func s3ProbeAll(string) s3Hold { return s3Probe }

// s3ProbeCandidate is the S3 store Test connection probes, whether the body
// typed it, and which of its buckets may be signed for. A body with none of
// the S3 fields (the row's button sends {}) tests the saved server's store.
// A body with them tests what the form holds, saved or not.
//
// Both test routes are servers:read, and the body picks the endpoint and the
// buckets. So credentials the operator did not type sign only for the saved
// server's own buckets, toward the saved server's own endpoint:
//   - a typed (non-blank) secret signs for anything: those are the
//     operator's own keys;
//   - a blank secret reuses the saved one only for the same endpoint,
//     addressing and access key;
//   - no keys at all signs with the daemon's own chain only when the saved
//     server has no keys either and the same endpoint and addressing.
//
// Otherwise a reader could send those credentials' signatures to a host of
// their choosing, or learn which bucket names they can reach. A held bucket
// is not contacted; its result says what to do.
func s3ProbeCandidate(req serverRequest, sent map[string]json.RawMessage, saved ServerEntry, hasSaved bool) (candidate ServerEntry, typed bool, hold func(bucket string) s3Hold) {
	for _, f := range s3ProbeFields {
		if _, ok := sent[f]; ok {
			typed = true
			break
		}
	}
	if !typed {
		return saved, false, s3ProbeAll
	}
	candidate = ServerEntry{
		Name:          saved.Name,
		ArchiveS3:     strings.TrimSpace(req.ArchiveS3),
		BaselineS3:    strings.TrimSpace(req.BaselineS3),
		S3Endpoint:    strings.TrimSpace(req.S3Endpoint),
		S3PathStyle:   strings.TrimSpace(req.S3PathStyle),
		S3Region:      strings.TrimSpace(req.S3Region),
		S3AccessKeyID: strings.TrimSpace(req.S3AccessKeyID),
	}
	if req.S3SecretAccessKey != nil {
		candidate.S3SecretAccessKey = strings.TrimSpace(*req.S3SecretAccessKey)
	}
	if candidate.S3SecretAccessKey != "" {
		return candidate, true, s3ProbeAll
	}
	var savedBuckets []string
	if hasSaved {
		savedBuckets = saved.s3Buckets()
	}
	onlySaved := func(heldAs s3Hold) func(string) s3Hold {
		return func(b string) s3Hold {
			if slices.Contains(savedBuckets, b) {
				return s3Probe
			}
			return heldAs
		}
	}
	switch {
	case candidate.S3AccessKeyID != "":
		if !hasSaved || !sameS3Store(candidate, saved) {
			return candidate, true, func(string) s3Hold { return s3HoldForSecret }
		}
		candidate.S3SecretAccessKey = saved.S3SecretAccessKey
		return candidate, true, onlySaved(s3HoldForSecret)
	case hasSaved && strings.TrimSpace(saved.S3AccessKeyID) == "" && sameS3Endpoint(candidate, saved):
		return candidate, true, onlySaved(s3HoldForKeys)
	default:
		return candidate, true, func(string) s3Hold { return s3HoldForKeys }
	}
}

// sameS3Endpoint reports whether a and b send their requests to the same
// place: endpoint and addressing as the store normalizes them. Region is left
// out: it changes the signature, and on AWS only which regional host of the
// same bucket answers.
func sameS3Endpoint(a, b ServerEntry) bool {
	sa, errA := storage.NewBucketStore(a.S3Endpoint, a.S3PathStyle, "")
	sb, errB := storage.NewBucketStore(b.S3Endpoint, b.S3PathStyle, "")
	return errA == nil && errB == nil &&
		sa.Endpoint.URL == sb.Endpoint.URL && sa.Endpoint.PathStyle == sb.Endpoint.PathStyle
}

// sameSavedStore reports a typed candidate that is the saved server's store
// unchanged (the saved secret filled in, or typed again): testing it is the
// row's question, so a store the daemon is not applying is flagged there too.
func sameSavedStore(candidate, saved ServerEntry, hasSaved bool) bool {
	if !hasSaved {
		return false
	}
	c, errC := candidate.BucketStore()
	s, errS := saved.BucketStore()
	return errC == nil && errS == nil && !s.IsZero() && c.Equal(s) &&
		slices.Equal(candidate.s3Buckets(), saved.s3Buckets())
}

// sameS3Store is sameS3Endpoint with the same access key.
func sameS3Store(a, b ServerEntry) bool {
	return sameS3Endpoint(a, b) && strings.TrimSpace(a.S3AccessKeyID) == strings.TrimSpace(b.S3AccessKeyID)
}

// s3ProbeTimeout bounds each bucket's HeadBucket. Longer than the index dial
// timeout: a store across a WAN answers slower than a MySQL next door.
var s3ProbeTimeout = 5 * time.Second

// probeS3Store runs a HeadBucket through e's S3 store for every bucket its
// locations name that hold allows. No store: nil. A store that does not
// validate, or names no bucket, is one result carrying why, never a 400: the
// rest of the probe still answers. For the saved server (typed false), a
// bucket whose applied store differs from the saved one is flagged: the
// daemon is not using what the form shows.
func probeS3Store(ctx context.Context, e ServerEntry, typed bool, hold func(bucket string) s3Hold) []s3ProbeResult {
	// A typed access key with no secret to pair it with: only the routing is
	// built, to validate it and list the buckets, and nothing is signed.
	missingSecret := typed && strings.TrimSpace(e.S3AccessKeyID) != "" && e.S3SecretAccessKey == ""
	var st storage.BucketStore
	var err error
	if missingSecret {
		st, err = storage.NewBucketStore(e.S3Endpoint, e.S3PathStyle, e.S3Region)
	} else {
		st, err = e.BucketStore()
	}
	if err != nil {
		return []s3ProbeResult{{Error: err.Error()}}
	}
	if st.IsZero() && !missingSecret {
		return nil
	}
	buckets := e.s3Buckets()
	if len(buckets) == 0 {
		return []s3ProbeResult{{Error: "no Archive to S3 or Snapshots S3 location to test the S3 store with"}}
	}
	out := make([]s3ProbeResult, 0, len(buckets))
	for _, b := range buckets {
		switch h := hold(b); {
		case h == s3HoldForSecret || missingSecret:
			out = append(out, s3ProbeResult{Bucket: b, NeedsSecret: true})
		case h == s3HoldForKeys:
			out = append(out, s3ProbeResult{Bucket: b, NeedsKeys: true})
		default:
			res := probeS3Bucket(ctx, st, b)
			if !typed {
				if applied, ok := storage.BucketStoreFor(b); !ok || !applied.Equal(st) {
					res.NotApplied = true
				}
			}
			out = append(out, res)
		}
	}
	return out
}

// probeS3Bucket is one HeadBucket, one attempt (the SDK would retry a dead
// store three times, tripling the wait), bounded by s3ProbeTimeout. Logged
// like the index probe (#848): bucket and endpoint, never a key.
func probeS3Bucket(ctx context.Context, st storage.BucketStore, bucket string) s3ProbeResult {
	ctx, cancel := context.WithTimeout(ctx, s3ProbeTimeout)
	defer cancel()
	res := s3ProbeResult{Bucket: bucket}
	start := time.Now()
	client, err := storage.NewS3ClientForStore(ctx, st, func(o *s3.Options) { o.RetryMaxAttempts = 1 })
	if err == nil {
		_, err = client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)})
	}
	res.LatencyMS = time.Since(start).Milliseconds()
	if err != nil {
		res.Error = s3ProbeError(err, st.SecretKey)
	} else {
		res.OK = true
	}
	endpoint := st.Endpoint.URL
	if endpoint == "" {
		endpoint = "(ambient)"
	}
	slog.Info("console: S3 store test probe",
		"bucket", bucket, "endpoint", endpoint, "has_keys", st.HasKeys(),
		"ok", res.OK, "latency_ms", res.LatencyMS, "error", res.Error)
	return res
}

// s3ProbeError renders a probe failure with the secret removed. The SDK does
// not put the secret in its errors today; this does not rely on that.
func s3ProbeError(err error, secret string) string {
	msg := err.Error()
	if secret != "" {
		msg = strings.ReplaceAll(msg, secret, "<redacted>")
	}
	return msg
}

// isUnknownDatabase reports whether err is MySQL 1049 (ER_BAD_DB_ERROR) —
// the server is reachable but the named database does not exist.
func isUnknownDatabase(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == 1049
}

// probeServer runs the write-free reachability probe and logs one structured
// line per attempt (#848): destination host:port and outcome only, never
// credentials or the DSN (the error string is already scrubbed by
// scrubDSNError). The probe connects to an arbitrary host:port taken from the
// request body, so leaving no trace would make the console a silent
// internal-network mapping oracle for a leaked automation token. slog, not
// the ext audit seam: the audit contract (ext/audit.go) covers reads of
// historical row data, and a connectivity probe returns none.
func probeServer(r *http.Request, dsn string, monitored bool) testResponse {
	resp := runProbe(r, dsn, monitored)
	addr := "<invalid-dsn>"
	if cfg, err := mysql.ParseDSN(dsn); err == nil {
		addr = cfg.Addr
	}
	slog.Info("console: connection test probe",
		"addr", addr,
		"ok", resp.OK,
		"provision_pending", resp.ProvisionPending,
		"latency_ms", resp.LatencyMS,
		"error", resp.Error)
	return resp
}

// runProbe is the probe itself. When monitored is true, an Unknown-database
// error means the per-source index has not been provisioned yet (Start
// creates it) rather than an unreachable server, so it is reported as a
// pending state instead of a hard failure.
func runProbe(r *http.Request, dsn string, monitored bool) testResponse {
	short, dbName, err := shortTimeoutDSN(dsn)
	if err != nil {
		return testResponse{Error: scrubDSNError(err, dsn)}
	}
	start := time.Now()
	db, err := config.Connect(short)
	latency := time.Since(start).Milliseconds()
	if err != nil {
		if monitored && isUnknownDatabase(err) {
			return testResponse{
				ProvisionPending: true,
				Error:            fmt.Sprintf("index database %q not provisioned yet; click Start to create it and begin streaming", dbName),
				LatencyMS:        latency,
			}
		}
		return testResponse{Error: scrubDSNError(err, dsn), LatencyMS: latency}
	}
	defer db.Close()

	resp := testResponse{OK: true, DBName: dbName, LatencyMS: latency}
	ctx := r.Context()
	// Best-effort enrichments: a probe that Pings but can't read metadata is
	// still "reachable", so these never flip OK back to false. A FAILED lookup
	// leaves the tri-state nil (unknown) and is logged — collapsing it to
	// false would render a confident wrong claim ("schema outdated") out of a
	// transient error.
	_ = db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&resp.ServerVersion)
	var n int
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'binlog_events'",
		dbName).Scan(&n); err == nil {
		v := n > 0
		resp.HasIndex = &v
	} else {
		slog.Warn("console: test probe could not check for binlog_events", "db", dbName, "error", err)
	}
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'binlog_events' AND COLUMN_NAME = 'connection_id'",
		dbName).Scan(&n); err == nil {
		v := n > 0
		resp.SchemaCurrent = &v
	} else {
		slog.Warn("console: test probe could not check the index schema", "db", dbName, "error", err)
	}
	return resp
}

// shortTimeoutDSN injects the probe dial timeout (when the DSN doesn't set its
// own) and returns the database name for the probe queries.
func shortTimeoutDSN(dsn string) (string, string, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", "", fmt.Errorf("invalid DSN: %w", err)
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = testConnectTimeout
	}
	return cfg.FormatDSN(), cfg.DBName, nil
}

// movesStoredPassword reports whether the built probe DSN would carry the
// stored entry's password to a different destination or identity than the
// stored entry's own: a different host:port, or a different user. It is the
// guard on reusing a saved secret in a read-open probe. A stored entry with
// no password has nothing to protect; an unparseable stored DSN fails closed
// (treated as a move), though buildDSN has already parsed it by here.
func movesStoredPassword(stored, built string) bool {
	sc, err := mysql.ParseDSN(stored)
	if err != nil {
		return true
	}
	if sc.Passwd == "" {
		return false
	}
	bc, err := mysql.ParseDSN(built)
	if err != nil {
		return true
	}
	return bc.Addr != sc.Addr || bc.User != sc.User
}

// buildDSN assembles the stored DSN for a create/update request. Either a raw
// dsn (used verbatim) or structured fields layered over the stored DSN (PUT)
// or a blank config (POST). Password merge: nil keeps the stored secret, ""
// clears it, a value replaces it. The result must name a database — every
// console query is scoped to the index DB.
func buildDSN(req serverRequest, stored string) (string, error) {
	if req.DSN != "" {
		// The raw DSN carries its own password; accepting a structured
		// password alongside it would have to silently drop one of the two.
		if req.Password != nil {
			return "", errors.New("specify either dsn or the structured password field, not both (a dsn carries its own password)")
		}
		cfg, err := mysql.ParseDSN(req.DSN)
		if err != nil {
			return "", fmt.Errorf("invalid dsn: %w", err)
		}
		if cfg.DBName == "" {
			return "", errors.New("dsn must include a database name (e.g. user:pass@tcp(host:3306)/binlog_index)")
		}
		return req.DSN, nil
	}

	var cfg *mysql.Config
	if stored != "" {
		parsed, err := mysql.ParseDSN(stored)
		if err != nil {
			// A stored DSN that no longer parses can't be merged; require a
			// full replacement via the dsn field. Scrubbed: secrecy must not
			// depend on the driver keeping its parse messages static.
			return "", fmt.Errorf("stored DSN is invalid; resubmit with a full dsn: %s", scrubDSNError(err, stored))
		}
		cfg = parsed
	} else {
		cfg = mysql.NewConfig()
		cfg.Net = "tcp"
	}

	host, port := req.Host, req.Port
	if host != "" || port != "" {
		if host == "" {
			// Port-only change: keep the stored host.
			if h, _, err := net.SplitHostPort(cfg.Addr); err == nil {
				host = h
			} else {
				host = cfg.Addr
			}
		}
		if port == "" {
			// Host-only change: keep the stored port (symmetric with the
			// host recovery above — defaulting here would silently rewrite a
			// non-default port like :3307 to :3306). 3306 only when the
			// stored address genuinely has no port (or this is a create).
			if _, p, err := net.SplitHostPort(cfg.Addr); err == nil && p != "" {
				port = p
			} else {
				port = "3306"
			}
		}
		cfg.Net = "tcp"
		cfg.Addr = net.JoinHostPort(host, port)
	}
	if req.User != "" {
		cfg.User = req.User
	}
	if req.DBName != "" {
		cfg.DBName = req.DBName
	}
	if req.Password != nil {
		cfg.Passwd = *req.Password
	}
	if cfg.Addr == "" {
		return "", errors.New("host is required")
	}
	if cfg.User == "" {
		return "", errors.New("user is required")
	}
	if cfg.DBName == "" {
		return "", errors.New("dbname is required (the index database, e.g. binlog_index)")
	}
	return cfg.FormatDSN(), nil
}

// buildSourceDSN assembles the stored SOURCE DSN for a create/update request,
// dispatching on the source family. PostgreSQL builds a postgres:// query DSN
// (per-database, buildPGSourceDSN in flavor.go); MySQL/MariaDB build a go-mysql
// source DSN (buildMySQLSourceDSN below).
func buildSourceDSN(req serverRequest, stored, flavor string) (string, error) {
	if flavor == FlavorPostgres {
		return buildPGSourceDSN(req, stored)
	}
	return buildMySQLSourceDSN(req, stored)
}

// buildMySQLSourceDSN assembles the stored MySQL/MariaDB SOURCE DSN (replication
// credentials). Tri-state on req.SourceDSN: nil → build from the structured
// source fields layered over the stored source DSN (keep semantics, password
// merged via req.SourcePassword's own tri-state); "" → clear the source config
// entirely (back to a view-only entry); a value → used verbatim. Validation
// differs from the index DSN: replication needs a TCP address and a user, but NO
// database name (a source DSN is server-level, e.g. user:pass@tcp(host:3306)/).
func buildMySQLSourceDSN(req serverRequest, stored string) (string, error) {
	if req.SourceDSN != nil {
		raw := *req.SourceDSN
		if raw == "" {
			return "", nil // explicit clear
		}
		if req.SourcePassword != nil {
			return "", errors.New("specify either source_dsn or the structured source_password field, not both (a dsn carries its own password)")
		}
		cfg, err := mysql.ParseDSN(raw)
		if err != nil {
			return "", fmt.Errorf("invalid source_dsn: %s", scrubDSNError(err, raw))
		}
		if strings.EqualFold(cfg.Net, "unix") {
			return "", errors.New("source_dsn uses a unix socket; binlog replication requires a TCP address")
		}
		return raw, nil
	}

	// No raw DSN and no structured fields → keep the stored config as-is.
	if req.SourceHost == "" && req.SourcePort == "" && req.SourceUser == "" && req.SourcePassword == nil {
		return stored, nil
	}

	var cfg *mysql.Config
	if stored != "" {
		parsed, err := mysql.ParseDSN(stored)
		if err != nil {
			return "", fmt.Errorf("stored source DSN is invalid; resubmit with a full source_dsn: %s", scrubDSNError(err, stored))
		}
		cfg = parsed
	} else {
		cfg = mysql.NewConfig()
		cfg.Net = "tcp"
	}

	host, port := req.SourceHost, req.SourcePort
	if host != "" || port != "" {
		if host == "" {
			if h, _, err := net.SplitHostPort(cfg.Addr); err == nil {
				host = h
			} else {
				host = cfg.Addr
			}
		}
		if port == "" {
			// Host-only edit keeps the stored port (same symmetry as buildDSN).
			if _, p, err := net.SplitHostPort(cfg.Addr); err == nil && p != "" {
				port = p
			} else {
				port = "3306"
			}
		}
		cfg.Net = "tcp"
		cfg.Addr = net.JoinHostPort(host, port)
	}
	if req.SourceUser != "" {
		cfg.User = req.SourceUser
	}
	if req.SourcePassword != nil {
		cfg.Passwd = *req.SourcePassword
	}
	if cfg.Addr == "" {
		return "", errors.New("source host is required")
	}
	if cfg.User == "" {
		return "", errors.New("source user is required")
	}
	return cfg.FormatDSN(), nil
}

// entryDTO masks a registry entry for the wire: parsed non-secret DSN parts
// plus has_password. The DSN string itself never leaves the process.
func (s *Server) entryDTO(e ServerEntry) serverDTO {
	dto := serverDTO{
		ID:          e.ID,
		Name:        e.Name,
		Kind:        "registry",
		BaselineDir: e.BaselineDir,
		BaselineS3:  e.BaselineS3,
		NoArchive:   e.NoArchive,
		ArchiveS3:   e.ArchiveS3,
		S3Endpoint:  e.S3Endpoint,
		// Lowercased: a hand-edited VHOST loads, but the form's dropdown only
		// matches vhost, and an unrelated edit would submit "" (path style).
		S3PathStyle:          strings.ToLower(strings.TrimSpace(e.S3PathStyle)),
		S3Region:             e.S3Region,
		S3AccessKeyID:        e.S3AccessKeyID,
		HasS3SecretAccessKey: e.S3SecretAccessKey != "",
		Reconstruct:          s.cm.capability(e),
		WriteRefusal:         refusalText(s.cm.reg.WriteRefusal(e)),
		Editable:             !s.cm.reg.ReadOnly(),
		Deletable:            !s.cm.reg.ReadOnly(),
		Connected:            s.cm.cached(e.ID),
		SourceServerID:       e.SourceServerID,
		Schemas:              e.Schemas,
		MonitorDesired:       e.MonitorDesired,
		SSLMode:              e.SSLMode,
		SSLCA:                e.SSLCA,
		SSLCert:              e.SSLCert,
		SSLKey:               e.SSLKey,
		Hidden:               newHiddenListsDTO(e.Hidden),
		SQLFresh:             e.SQLFreshOn(),
		SQLFreshSaved:        e.SQLFreshSaved(),
		SQLLikeIgnoresCase:   e.SQLLikeIgnoresCase,
		SQLMaxBehindSource:   e.SQLMaxBehindSource,
		PortUser:             e.PortUser,
		HasPortPassword:      e.PortPassword != "",
		Flavor:               e.SourceFlavor(),
		SourceSlot:           e.SourceSlot,
		SourcePublication:    e.SourcePublication,
	}
	dto.ForwardWithCaptureAccount = captureAnswerHolds(e)
	if dto.ForwardWithCaptureAccount && e.IsPostgres() && !ownForwardAccount(e) {
		dto.CaptureAccountRefused = pgCaptureURLRefusal(e.SourceDSN)
	}
	dto.PGPortRefused = pgPortRefusalOf(e)
	fillDSNParts(&dto, e.DSN)
	fillSourceDSNParts(&dto, e.SourceDSN, e.SourceFlavor())
	if e.IsPostgres() {
		fillPGRouteDSNParts(&dto, e.RouteDSN, e.SourceDSN)
	} else {
		fillRouteDSNParts(&dto, e.RouteDSN, e.SourceDSN)
	}
	if s.monitorCtrl != nil && e.SourceDSN != "" {
		st := s.monitorCtrl.Status(e.ID)
		dto.MonitorState, dto.MonitorPhase, dto.MonitorPhaseDetail = st.State, st.Phase, st.PhaseDetail
		dto.MonitorWarning, dto.MonitorErrorCode = st.FlavorWarning, st.ErrorCode
	}
	return dto
}

// fillSourceDSNParts decomposes the source DSN into the masked DTO fields —
// the replication credentials themselves never leave the process. Parse
// failures leave the parts blank rather than leaking the raw string.
func fillSourceDSNParts(dto *serverDTO, dsn, flavor string) {
	if flavor == FlavorPostgres {
		fillPGSourceDSNParts(dto, dsn)
		return
	}
	if dsn == "" {
		return
	}
	dto.HasSource = true
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return
	}
	if h, p, err := net.SplitHostPort(cfg.Addr); err == nil {
		dto.SourceHost, dto.SourcePort = h, p
	} else {
		dto.SourceHost = cfg.Addr
	}
	dto.SourceUser = cfg.User
	dto.HasSourcePassword = cfg.Passwd != ""
}

// bootDTO renders the ephemeral command-line entry, when one exists.
func (s *Server) bootDTO() (serverDTO, bool) {
	boot, dsn := s.cm.bootInfo()
	if boot == nil {
		return serverDTO{}, false
	}
	dto := serverDTO{
		ID:          bootServerID,
		Name:        bootServerID,
		Kind:        "ephemeral",
		DBName:      boot.dbName,
		NoArchive:   boot.noArchive,
		Reconstruct: boot.baselineConfigured,
		BaselineDir: "",
		BaselineS3:  "",
		ArchiveS3:   "",
		Editable:    false,
		Deletable:   false,
		Connected:   true,
	}
	if boot.baselineSrc != "" {
		if strings.HasPrefix(boot.baselineSrc, "s3://") {
			dto.BaselineS3 = boot.baselineSrc
		} else {
			dto.BaselineDir = boot.baselineSrc
		}
	}
	if dsn != "" {
		fillDSNParts(&dto, dsn)
	}
	// Read per list: capture asks its source after the console is up.
	if s.bootSourceFlavor != nil {
		if f := s.bootSourceFlavor(); mysqlFamily(f) {
			dto.Flavor = f
		}
	}
	return dto, true
}

// fillDSNParts decomposes a DSN into the masked DTO fields. Parse failures
// leave the fields blank rather than leaking the raw string.
func fillDSNParts(dto *serverDTO, dsn string) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return
	}
	if h, p, err := net.SplitHostPort(cfg.Addr); err == nil {
		dto.Host, dto.Port = h, p
	} else {
		dto.Host = cfg.Addr
	}
	dto.User = cfg.User
	dto.DBName = cfg.DBName
	dto.HasPassword = cfg.Passwd != ""
	if len(cfg.Params) > 0 {
		dto.Params = cfg.Params
	}
}

// scrubDSNError strips the DSN and its password from an error message before
// it reaches the browser. config.Connect errors can embed the full DSN
// ("invalid DSN: ..."), and driver errors may echo credentials.
func scrubDSNError(err error, dsn string) string {
	msg := err.Error()
	if dsn != "" {
		msg = strings.ReplaceAll(msg, dsn, "<dsn>")
	}
	if cfg, perr := mysql.ParseDSN(dsn); perr == nil && cfg.Passwd != "" {
		msg = strings.ReplaceAll(msg, cfg.Passwd, "***")
	}
	return msg
}

// registryErrStatus maps registry errors onto HTTP statuses.
func registryErrStatus(err error) int {
	switch {
	case errors.Is(err, ErrDuplicateName), errors.Is(err, ErrRegistryReadOnly), errors.Is(err, ErrPortLoginConflict), errors.Is(err, ErrOtherFamily):
		return http.StatusConflict
	case errors.Is(err, ErrUnknownServer):
		return http.StatusNotFound
	case errors.Is(err, storage.ErrBucketStoreConfig), errors.Is(err, ErrNameCharacter):
		return http.StatusBadRequest
	case errors.Is(err, ErrS3StoreConflict):
		return http.StatusUnprocessableEntity
	default:
		if strings.Contains(err.Error(), "required") || strings.Contains(err.Error(), "reserved") {
			return http.StatusBadRequest
		}
		return http.StatusInternalServerError
	}
}
