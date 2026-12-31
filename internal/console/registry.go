package console

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"unicode"

	yaml "go.yaml.in/yaml/v2"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/hiderules"
	"github.com/dbtrail/dbtrail/internal/storage"
)

// registryVersion is the registry file schema version this binary writes and
// fully understands. A file with a HIGHER version loads read-only (list/get
// still work) and every mutating operation is refused — otherwise an older
// binary could rewrite a newer file through its narrower schema and lose
// non-additive changes. Purely additive fields don't need a version bump: they
// round-trip through ServerEntry.Extra.
const registryVersion = 1

// bootServerID is the reserved id of the ephemeral entry seeded from the
// command line (--index-dsn / `up`'s stream DSN). It is never written to the
// registry file and can never be edited or deleted over the API.
const bootServerID = "default"

var (
	// ErrDuplicateName rejects two registry entries sharing a name — the name
	// is the operator-facing label in the UI switcher, so it must be unique.
	ErrDuplicateName = errors.New("a server with this name already exists")
	// ErrUnknownServer is returned for an id with no registry entry.
	ErrUnknownServer = errors.New("unknown server id")
	// ErrRegistryReadOnly is returned for mutating operations when the on-disk
	// file was written by a newer bintrail (version > registryVersion).
	ErrRegistryReadOnly = errors.New("server registry was written by a newer bintrail; upgrade bintrail to edit it")
	// ErrS3StoreConflict: two servers name the same bucket but route it to
	// different stores (#1575). The store is per bucket, so one of them would
	// silently get the other's endpoint; the edit is refused instead.
	ErrS3StoreConflict = errors.New("S3 store conflict")
	// ErrPortLoginConflict: an application login and a server name or id,
	// or two application logins, would be the same username on the
	// MySQL-protocol port, which selects a server by username.
	ErrPortLoginConflict = errors.New("the name is already a username on the MySQL-protocol port")
	// ErrNameCharacter: a server name holds a character that is not shown
	// as itself (NameCharRefusal, #3899).
	ErrNameCharacter = errors.New("the server name holds a character that does not show")
)

// ServerEntry is one named index connection in the registry. DSN holds the
// full secret (including the password) and is NEVER serialized into an HTTP
// response — see serverDTO in servers_api.go for the masked wire view.
type ServerEntry struct {
	// ID is a server-generated stable 8-byte hex key; it survives renames and
	// is what the browser sends in the X-Bintrail-Server header.
	ID string `yaml:"id"`
	// Name is the mutable operator-facing label, unique across the registry.
	Name string `yaml:"name"`
	// DSN is the full index DSN, password included — a secret at rest (the
	// file is 0600, same class as shim.yaml's mysql_password).
	DSN         string `yaml:"index_dsn"`
	BaselineDir string `yaml:"baseline_dir,omitempty"`
	BaselineS3  string `yaml:"baseline_s3,omitempty"`
	NoArchive   bool   `yaml:"no_archive,omitempty"`

	// ── Control-plane fields (phase 2 of the approved blueprint) ──
	// These configure MONITORING of a source MySQL; the supervisor in
	// `bintrail-console watch` consumes them (phase 3). On binaries that
	// predate them they round-trip untouched through Extra.

	// SourceDSN is the source MySQL to monitor — replication credentials,
	// a secret exactly like DSN, never serialized to any HTTP response.
	// Empty = a view-only entry (no monitoring configured).
	SourceDSN string `yaml:"source_dsn,omitempty"`
	// RouteDSN is the forwarding account (#2079): the DSN read routing on
	// the MySQL-protocol port connects to the source with, instead of
	// SourceDSN, so forwarded statements do not run as the capture account.
	// Empty = the port does not forward for this server: it never uses
	// SourceDSN (#2317). A secret exactly like SourceDSN, never
	// serialized to any HTTP response. Meaningless without a SourceDSN.
	// Additive at registryVersion 1: on binaries that predate it, it
	// round-trips untouched through Extra.
	RouteDSN string `yaml:"route_dsn,omitempty"`
	// ForwardWithCaptureAccount is the operator's answer to "may the port
	// forward, read-only, with the account DBTrail captures with?" (#3054):
	// true only once somebody said yes. Absent (every entry saved before it
	// existed) is no. It does not copy that account anywhere: the port opens
	// SourceDSN for it, and only on a port that holds the stricter gate the
	// capture account needs (capture_forward.go). A RouteDSN of its own, when
	// set, is used instead. Registry-owned: only SetForwardWithCaptureAccount
	// writes it, Add never stores it, and Update keeps it unless the edit
	// changes the source's user or address (the answer was about that
	// account). On builds that predate it, it round-trips through Extra and
	// is not read, which is no.
	ForwardWithCaptureAccount bool `yaml:"forward_with_capture_account,omitempty"`
	// ForwardWithCaptureAccountFor is the account that answer was given
	// about, "user@host:port" of SourceDSN when it was saved: the answer
	// holds only while the source is still that account (captureAnswerHolds).
	// A build that predates the answer keeps both keys and can still edit the
	// source; this is what keeps a yes from carrying over to another account
	// then. Written with ForwardWithCaptureAccount and by nothing else.
	ForwardWithCaptureAccountFor string `yaml:"forward_with_capture_account_for,omitempty"`
	// SourceServerID overrides the auto-derived replica server id (0 = derive
	// from the source DSN, the same rule as `bintrail up`).
	SourceServerID uint32 `yaml:"source_server_id,omitempty"`
	// Schemas is the optional comma-separated schema filter for monitoring.
	Schemas string `yaml:"schemas,omitempty"`
	// Hidden are the tables and columns the analytical surfaces (SQL on the
	// copy, the MySQL-protocol port, the MCP sql tool) leave out for this
	// server, like a MySQL view (#2529). It changes nothing the copy stores.
	// Registry-owned: only SetHidden writes it, and Update keeps the stored
	// value, so an edit built from an older read cannot put old rules back.
	Hidden *hiderules.Rules `yaml:"hidden,omitempty"`
	// SQLMode is the mode saved for the server's statements on the SQL port
	// (#2546): "fresh" (each table's newest captured changes, its "tails",
	// laid over its snapshot) or "fast" (the snapshot alone). Absent is no
	// choice saved, which is fresh, the default (SQLFreshOn). Any other
	// value, one a newer build wrote, is read as no choice.
	//
	// SQLFresh is the key builds before the default changed saved, where
	// absent meant fast. It is still read (true with no sql_mode is Fresh
	// saved) and still written beside "fresh", so a router of such a build
	// honors a Fresh saved here. Fast is NOT written there: such a build
	// re-saving the file drops a false, and keeps a key it does not know
	// (Extra), which is why the choice lives in sql_mode.
	//
	// Registry-owned like Hidden: only SetSQLFresh and SetSQLMode write the
	// two, Add never stores them and Update keeps the stored values. The
	// process that serves the port applies them when it reads the registry
	// again (Server.applySQLFresh); BINTRAIL_SQL_TAILS=on or =off overrides.
	SQLMode  string `yaml:"sql_mode,omitempty"`
	SQLFresh bool   `yaml:"sql_fresh,omitempty"`
	// SQLLikeIgnoresCase sends this server's statements with LIKE to the
	// copy on the SQL port, written ILIKE there (readrouter.CopyOptions).
	// Absent keeps them on MySQL, as before the switch: MySQL compares LIKE
	// without case, the copy with it. Registry-owned like SQLFresh: only
	// SetSQLMode writes it. The port reads it when a connection
	// opens (FlashbackTarget).
	SQLLikeIgnoresCase bool `yaml:"sql_like_ignores_case,omitempty"`
	// SQLMaxBehindSource is, in seconds, how far behind the source the data
	// of a statement on the copy may be for the copy to answer it on the SQL
	// port (#2777), read like MySQL's Seconds_Behind_Source. Absent or 0 is
	// no limit: the copy answers whatever its lag, as before. Past it a
	// routed statement goes to MySQL and one on a connection that does not
	// route is refused. Registry-owned like SQLLikeIgnoresCase: only
	// SetSQLMode writes it. Read per statement, so a change applies to open
	// connections.
	SQLMaxBehindSource int64 `yaml:"sql_max_behind_source_seconds,omitempty"`
	// PortUser and PortPassword are the server's application login on the
	// MySQL-protocol port: a username and password that open the port for
	// THIS server only, so a proxy in front of the application (ProxySQL)
	// can reach the port with the credentials the application already uses
	// on its MySQL. A proxy logs into every backend with the client's own
	// username and password, so the port's shared password cannot be used
	// there without changing the application's. The password is kept as
	// typed, like the port's own (MySQL-protocol authentication needs it),
	// in a file that is 0600. Registry-owned: only SetPortLogin writes them,
	// Add never stores them and Update keeps the stored values.
	PortUser     string `yaml:"port_user,omitempty"`
	PortPassword string `yaml:"port_password,omitempty"`

	// ── Source family (#1019) ──
	// Flavor selects the capture engine: "" or "mysql" (MySQL), "mariadb"
	// (MySQL DSN, MariaDB GTID at stream), "postgres" (pgstreamrun). Empty →
	// mysql keeps every pre-#1019 entry working (mirrors an empty SSLMode).
	// This is the generic "which source family" field #623 (MariaDB) also
	// needs — one implementation, not two. Accessed via SourceFlavor().
	Flavor string `yaml:"flavor,omitempty"`
	// SourceSlot / SourcePublication configure PostgreSQL logical replication
	// (postgres flavor only): the operator-created publication and the
	// replication slot the capturer streams from. Empty for MySQL/MariaDB.
	SourceSlot        string `yaml:"source_slot,omitempty"`
	SourcePublication string `yaml:"source_publication,omitempty"`

	// ── Source TLS (#879) ──
	// SSLMode/SSLCA/SSLCert/SSLKey configure the TLS the supervisor uses when
	// connecting to the SOURCE MySQL. Empty SSLMode = the daemon default
	// ("preferred"), preserving pre-#879 behavior; SSLCA/SSLCert/SSLKey are file
	// paths on the daemon host (verify-ca / mutual TLS), not secrets like the
	// DSNs. On binaries that predate these they round-trip untouched via Extra.
	SSLMode string `yaml:"ssl_mode,omitempty"`
	SSLCA   string `yaml:"ssl_ca,omitempty"`
	SSLCert string `yaml:"ssl_cert,omitempty"`
	SSLKey  string `yaml:"ssl_key,omitempty"`
	// ArchiveS3 is the S3 destination (s3://bucket/prefix/) the daemon's
	// built-in rotation uploads this source's rotated Parquet partitions to
	// BEFORE dropping them — so the forensic record survives retention and
	// stays queryable (the console auto-discovers it). Empty = drop-only.
	// Region/credentials come from the ambient AWS chain (env / ~/.aws / IAM
	// role); a local staging dir is used transiently. Non-secret (a bucket
	// URL): unlike DSNs it is serialized to the masked HTTP responses.
	ArchiveS3 string `yaml:"archive_s3,omitempty"`
	// ── S3 store (#1575) ──
	// S3Endpoint / S3PathStyle / S3Region say where this server's S3 buckets
	// (ArchiveS3 and BaselineS3) live when that is not AWS or the process-wide
	// BINTRAIL_S3_ENDPOINT: an S3-compatible store (MinIO, Wasabi), a pinned
	// region, or both. Applied PER BUCKET at runtime (storage.BucketStore):
	// every upload to and every DuckDB read of a bucket named here goes to
	// this store, whichever server asked. Two servers naming the same bucket
	// with different stores is refused (ErrS3StoreConflict). S3PathStyle is
	// "", "path" or "vhost"; "" means path style, what MinIO needs. Locations,
	// not secrets: serialized to the masked DTO.
	S3Endpoint  string `yaml:"s3_endpoint,omitempty"`
	S3PathStyle string `yaml:"s3_path_style,omitempty"`
	S3Region    string `yaml:"s3_region,omitempty"`
	// S3AccessKeyID / S3SecretAccessKey sign requests for those buckets
	// instead of the ambient credential chain. Both or neither. They belong
	// to the bucket like the endpoint: two servers on one bucket must carry
	// the same pair. The secret is at rest here like the DSN passwords (file
	// 0600) and never leaves the process: the DTO carries the access key and
	// has_s3_secret_access_key only.
	S3AccessKeyID     string `yaml:"s3_access_key_id,omitempty"`
	S3SecretAccessKey string `yaml:"s3_secret_access_key,omitempty"`
	// MonitorDesired records the operator's intent to monitor this source.
	// The supervisor reconciles running streams against it at boot and on
	// every edit; nothing reads it until phase 3.
	MonitorDesired bool `yaml:"monitor_desired,omitempty"`
	// BackupSchedule is this server's unattended backup timer (#1442): a full
	// backup from the source, or a rebuild from the change history, on a
	// fixed grid. Nil = no schedule. Non-secret. Edited only through the
	// schedule endpoints; the server edit form carries it over untouched.
	// On binaries that predate it, it round-trips through Extra.
	BackupSchedule *BackupSchedule `yaml:"backup_schedule,omitempty"`
	// DefaultScheduleOnFirst says a snapshot every DefaultBackupEvery starts
	// once this server's first snapshot is taken (ActivateDefaultSchedule).
	// Set at creation, where that is bounded on disk; cleared when it fires
	// or when the operator saves or removes a schedule first. Nothing reads
	// the source on its own: the first snapshot is the operator's.
	DefaultScheduleOnFirst bool `yaml:"default_schedule_on_first,omitempty"`
	// LocalKeepNewest is this server's local snapshot retention (#1681):
	// the daemon keeps the newest LocalKeepNewest complete snapshots in its
	// local folder (BaselineDir) and removes older ones. 0 (every entry
	// saved before #1681) keeps them all, as before. With an external
	// destination (BaselineS3) the count governs the folder too (#2658),
	// and a snapshot past it is removed only once the destination confirms
	// its copy; a count saved before #2658 beside a destination did nothing
	// and was cleared on upgrade (clearInertKeepCounts).
	LocalKeepNewest int `yaml:"local_keep_newest,omitempty"`
	// LocalKeepSavedWith is the count and the S3 destination this entry had
	// when a build that applies the count beside a destination last saved
	// it (keepMark, #2675); "" when the count reaches no destination.
	// Registry-owned: every save recomputes it, and a load clears a count
	// beside a destination whose mark is missing or names another count or
	// destination (clearInertKeepCounts), since a version from before #2658
	// saved it, and there it did nothing. Such a version keeps the key on
	// the entries it edits and writes none on the entries it adds.
	LocalKeepSavedWith string `yaml:"local_keep_saved_with,omitempty"`
	// BaselineS3Retain is the age past which the daemon removes this
	// server's snapshots from BaselineS3 (#2596), "7d" style; empty (every
	// entry saved before it) never removes anything there. The newest
	// snapshot of each table is kept whatever its age. See S3RetentionFor
	// for a destination two servers share. Additive: a binary that predates
	// it carries it through Extra and removes nothing.
	BaselineS3Retain string `yaml:"baseline_s3_retain,omitempty"`
	// NoSQLMirror turns off the local mirror SQL on the copy reads for a
	// server whose snapshots are only in S3 (#2302): nothing is brought to
	// this machine for it, and SQL does not run on it. It does nothing for a
	// server that keeps a local folder, which has no mirror. Additive at
	// registryVersion 1: a binary that predates it has no mirror either.
	NoSQLMirror bool `yaml:"no_sql_mirror,omitempty"`
	// LocalKeepHeldDir names a folder that stopped being shared while it
	// still holds snapshots another server wrote (#1681): the other server
	// was deleted, answered no, or moved away. A snapshot does not record
	// which server wrote it, so counting the folder would take the other
	// server's snapshots for this one's copies; while BaselineDir is this
	// folder (heldNow) it is never pruned, like a shared folder. A FOLDER,
	// not a yes/no, so answering no and then yes, or moving away and back,
	// finds it held again; a new empty folder is not it (the way out the
	// page names). OWNED BY THE REGISTRY: written by markHeldFolders only,
	// carried across every update, never taken from a caller.
	LocalKeepHeldDir string `yaml:"local_keep_held_dir,omitempty"`

	// Extra is the forward-compat catch-all: unknown fields written by a NEWER
	// bintrail (e.g. the phase-2 control plane's source_dsn / server_id /
	// monitor_state) land here on load and re-emit verbatim on save, so an
	// older binary editing the file never drops them. yaml:",inline" requires
	// map[string]any specifically; non-strict Unmarshal alone would only
	// tolerate unknown fields on read — a re-marshal would lose them.
	Extra map[string]any `yaml:",inline"`
}

// RotationConfig is the daemon-global built-in-rotation policy, editable from
// the console UI. It is stored once in the registry envelope, NOT per-server:
// the rotation loop is a single shared ticker, so retain/interval/add-future
// necessarily apply to every index the daemon rotates. Absent (nil) = the
// daemon's --rotate-* flags / BINTRAIL_ROTATE_* env stay in force. The fields
// hold the operator-typed strings (e.g. "30d", "1h") so they round-trip
// exactly and the engine parses them with the same grammar as the flags.
type RotationConfig struct {
	Retain    string `yaml:"retain"`
	Interval  string `yaml:"interval"`
	AddFuture int    `yaml:"add_future"`
}

// legacyBaselineRefreshKey is the envelope key an older console wrote for the
// "reuse unchanged tables" override (#1681 removed it). It is only ever read
// to warn that it is not read.
const legacyBaselineRefreshKey = "baseline_refresh"

// legacyReuseTurnedOff reports whether that block explicitly turned reuse off,
// which is the only case worth a warning: a block saying ON asks for what this
// build already does, and warning about it would send an operator looking for
// a change that never happened. The value comes back from the YAML decoder as
// an untyped map, so both key shapes are handled; anything unreadable is
// treated as "not off", since a warning nobody can act on is worse than none.
func legacyReuseTurnedOff(v any) bool {
	get := func(k string) (any, bool) {
		switch m := v.(type) {
		case map[string]any:
			x, ok := m[k]
			return x, ok
		case map[any]any:
			x, ok := m[k]
			return x, ok
		}
		return nil, false
	}
	raw, ok := get("carry_forward_unchanged")
	if !ok {
		return false
	}
	off, isBool := raw.(bool)
	return isBool && !off
}

// registryFile is the versioned on-disk envelope.
type registryFile struct {
	Version int `yaml:"version"`
	// Rotation is the optional global rotation override (omitted when the
	// daemon flags/env are in force). Additive at registryVersion 1 (no bump):
	// binaries from this release on preserve it (this field, plus the Extra
	// catch-all below for any future envelope key). A downgrade to a
	// PRE-rotation binary that re-saves the file would drop it — the version
	// gate, not round-tripping, is the cross-version safety net, since that
	// older binary has neither this field nor the inline catch-all.
	Rotation *RotationConfig `yaml:"rotation,omitempty"`
	// There is no baseline_refresh section here any more (#1681): reusing the
	// file of a table that did not change is always on, so the console has
	// nothing to override. A `baseline_refresh:` key written by an older
	// binary is carried by the Extra catch-all below, ignored, and warned
	// about once at load (legacyBaselineRefreshKey).
	// BackupSettings is the optional daemon-wide backup settings section
	// (#1682): the values the console used to show read-only
	// because they existed only as flags and environment of the process.
	// Same additive story as the two sections above, and the same reason for
	// living here rather than in a file of its own — see the BackupSettings
	// type for why a second home would have been the wrong shape.
	BackupSettings *BackupSettings `yaml:"backup_settings,omitempty"`
	// BaselineLocationMigrated records that the servers relying on the
	// process-wide snapshot location were given it as their own (#1684),
	// so the migration never runs twice. Additive, like the sections above.
	BaselineLocationMigrated *baselineLocationMigrated `yaml:"baseline_location_migrated,omitempty"`
	// LocalKeepWithS3 records that keep-newest counts saved while they did
	// nothing for a server with an S3 destination were cleared (#2658,
	// clearInertKeepCounts), so the step never runs twice. Additive.
	LocalKeepWithS3 *localKeepWithS3 `yaml:"local_keep_with_s3,omitempty"`
	Servers         []ServerEntry    `yaml:"servers"`
	// Groups are the server groups (#3929, server_groups.go): named lists of
	// servers that hold the same tables, read as one. Additive.
	Groups []ServerGroup `yaml:"groups,omitempty"`
	// Extra preserves any FUTURE envelope-level key a (future) older binary
	// doesn't model, exactly as ServerEntry.Extra does at the entry level — so
	// the next additive envelope field is downgrade-safe from here on. (It does
	// not retroactively help binaries released before it.)
	Extra map[string]any `yaml:",inline"`
}

// Registry is the console's named-server store: a local YAML file, the ONLY
// thing the console ever writes. All mutations rewrite the file atomically
// (temp file + fsync + rename) under a mutex — this is bintrail's first
// programmatically-mutated config file, so a plain os.WriteFile (which can
// interleave concurrent writers) is not enough.
type Registry struct {
	path string // "" = in-memory only (unit tests); Save skips the disk
	mu   sync.Mutex
	file registryFile
	// readOnly is set when the on-disk version is newer than this binary
	// understands; see ErrRegistryReadOnly.
	readOnly bool
	// follows: the file belongs to another process (LoadRegistryFollower).
	// followed is the file's content as last read, to tell a change from
	// none. Guarded by mu.
	follows  bool
	followed []byte
	// familiesSaid is what was last logged about the file's families
	// (warnFamilies), so a file read again says it once. Guarded by mu.
	familiesSaid string
	// processBuckets are buckets the daemon itself reads with the
	// process-wide endpoint (bucket → the setting's name), which no per-server
	// store may claim; see SetProcessS3Location. Guarded by mu.
	processBuckets map[string]string
	// reservedUser, when set, is the port's monitor login username
	// (Server.monitorUser): no server may be named it. Called under mu.
	reservedUser func() string
	// reservedLogin, when set, is the web console's login username, which
	// the MySQL port takes for its admin connection (#3257).
	reservedLogin func() string
	// migration is what MigrateProcessBaselineLocation did at this start.
	// Guarded by mu.
	migration LocationMigration
	// cliWriter is the command-line server's location when this process
	// writes snapshots for it (SetCommandLineWriter). Guarded by mu.
	cliWriter CommandLineWriter
	// keepMigrationPending: clearInertKeepCounts ran at this load and the
	// file does not hold its record yet; keepMigrationCleared names the
	// servers it touched (SaveLocalKeepMigration). Guarded by mu.
	keepMigrationPending bool
	keepMigrationCleared []string
}

// DefaultRegistryPath returns ~/.config/bintrail/console-servers.yaml, with
// configPath's working-directory fallback for homeless environments. The
// verify and baseline run histories are named as siblings of this path, so
// they inherit whatever it resolves to.
func DefaultRegistryPath() string {
	return configPath("console-servers.yaml")
}

// LoadRegistry reads the registry file at path. A missing or empty file is an
// empty registry, not an error. The parse is deliberately NON-strict (unlike
// shim.yaml's UnmarshalStrict): an older binary must tolerate top-level fields
// a newer one added. path == "" creates an in-memory registry that never
// touches disk — for unit tests and callers without persistence.
func LoadRegistry(path string) (*Registry, error) {
	r := &Registry{path: path, file: registryFile{Version: registryVersion}}
	if path == "" {
		// A registry that starts empty has no count saved under the old
		// rule: it records the step as done, so a server added with an S3
		// destination keeps its count (#2658).
		clearInertKeepCounts(&r.file)
		return r, nil
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		clearInertKeepCounts(&r.file)
		return r, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read server registry %s: %w", path, err)
	}
	if err := yaml.Unmarshal(data, &r.file); err != nil {
		return nil, fmt.Errorf("parse server registry %s: %w", path, err)
	}
	if r.file.Version > registryVersion {
		r.readOnly = true
	}
	if r.file.Version == 0 {
		// Unset/zero version: a hand-written file; normalize on the next save.
		r.file.Version = registryVersion
	}
	// Counts saved while they did nothing beside an S3 destination (#2658).
	r.keepMigrationCleared, r.keepMigrationPending = clearInertKeepCounts(&r.file)
	// An operator who turned reuse off in the old console has that choice in
	// this file, and this build does not read it (#1681). Say so once, where
	// the file is read: the daemon otherwise reuses files that operator asked
	// it not to, the card says reuse is always on, and nothing connects the
	// two. Same posture as envBoolOr, which warns when it ignores a value.
	if legacyReuseTurnedOff(r.file.Extra[legacyBaselineRefreshKey]) {
		slog.Warn("the saved 'reuse unchanged tables' setting turned reuse OFF and is no longer read; reuse of a table that did not change is always on now",
			"file", path, "key", legacyBaselineRefreshKey,
			"turn_it_off_with", "the watch daemon's --baseline-carry-forward-unchanged=false (or BINTRAIL_BASELINE_CARRY_FORWARD_UNCHANGED=false)",
			"note", "the block is left in the file untouched")
	}
	warnUnusableSSLModes(path, r.file.Servers)
	r.familiesSaid = warnFamilies(path, r.file.Servers, "")
	r.syncBucketStores()
	return r, nil
}

// warnUnusableSSLModes names, once at load, each entry whose ssl_mode is not
// one capture accepts. It does not refuse the file: the console is a recovery
// path and must boot. That entry's capture and checks fail with the same
// reason when they connect; this line says it before anyone has to look.
func warnUnusableSSLModes(path string, entries []ServerEntry) {
	for _, e := range entries {
		if e.SSLMode != "" && !config.ValidSSLMode(e.SSLMode) {
			slog.Warn("a server's ssl_mode is not a TLS mode; its capture and checks will refuse to connect until it is fixed",
				"file", path, "server", e.Name, "ssl_mode", e.SSLMode,
				"use", "disabled, preferred, required, verify-ca or verify-identity (or delete the line for preferred)")
		}
	}
}

// DefaultSourceSSLMode is the TLS mode a source connection uses when its
// entry sets none: try TLS, and fall back to cleartext (with a warning) only
// when the server offers no TLS at all.
const DefaultSourceSSLMode = config.DefaultSourceSSLMode

// SourceSSL is the TLS the SOURCE connection uses: the entry's ssl_* fields,
// with an empty ssl_mode meaning DefaultSourceSSLMode. Capture and every
// check the console runs against the source read it here, so a check never
// connects differently from the capture it is checking (a server that only
// accepts encrypted connections failed the startup checks in cleartext while
// capture, over TLS, would have worked). The mode is passed through as
// written: a misspelled one fails in config.BuildTLSConfig, for both.
func (e ServerEntry) SourceSSL() config.SSL {
	mode := e.SSLMode
	if mode == "" {
		mode = DefaultSourceSSLMode
	}
	return config.SSL{Mode: mode, CA: e.SSLCA, Cert: e.SSLCert, Key: e.SSLKey}
}

// BucketStore builds the per-bucket store this entry's S3 settings describe.
// The zero store (no endpoint, no region, no keys) means the ambient
// configuration.
func (e ServerEntry) BucketStore() (storage.BucketStore, error) {
	st, err := storage.NewBucketStore(e.S3Endpoint, e.S3PathStyle, e.S3Region)
	if err != nil {
		return storage.BucketStore{}, err
	}
	return st.WithKeys(e.S3AccessKeyID, e.S3SecretAccessKey)
}

// s3Buckets lists the buckets this entry's S3 locations name, deduplicated.
// A location that does not parse names no bucket: it is refused elsewhere or
// ignored, and either way routes nothing.
func (e ServerEntry) s3Buckets() []string {
	var out []string
	for _, loc := range []string{e.ArchiveS3, e.BaselineS3} {
		if loc == "" {
			continue
		}
		b, _, err := storage.ParseS3URL(loc)
		if err != nil || b == "" || slices.Contains(out, b) {
			continue
		}
		out = append(out, b)
	}
	return out
}

// bucketStoreConflict is one bucket two entries route differently.
type bucketStoreConflict struct {
	Bucket, ServerA, ServerB string
}

// bucketStoresOf derives the bucket→store table from entries. A bucket has
// ONE store, and "no store" counts as one (the ambient endpoint): a bucket two
// entries read from different stores, a store-less entry included, is a
// conflict and is left OUT of the table, so no server silently takes another
// over. Add/Update refuse that shape, so it can only come from a hand-edited
// file. An entry whose store fields do not parse counts as store-less (its
// buckets use the ambient endpoint, as its warning says); a store naming no
// bucket of its own is reported and routes nothing.
//
// process holds the daemon's own store-less buckets (bucket → setting name):
// they are seen first, as a reader with no store.
func bucketStoresOf(entries []ServerEntry, process map[string]string) (map[string]storage.BucketStore, []bucketStoreConflict) {
	seen := map[string]storage.BucketStore{}
	owner := map[string]string{}
	conflicted := map[string]bool{}
	var conflicts []bucketStoreConflict
	processNames := make([]string, 0, len(process))
	for b := range process {
		processNames = append(processNames, b)
	}
	slices.Sort(processNames)
	for _, b := range processNames {
		seen[b] = storage.BucketStore{}
		owner[b] = process[b]
	}
	for _, e := range entries {
		st, err := e.BucketStore()
		if err != nil {
			// Only a hand-edited file gets here: Add/Update refuse the shape.
			slog.Warn("server registry: this server's S3 store settings are invalid and are ignored; its buckets use the ambient endpoint",
				"server", e.Name, "error", err)
			st = storage.BucketStore{}
		}
		buckets := e.s3Buckets()
		if !st.IsZero() && len(buckets) == 0 {
			slog.Warn("server registry: this server has S3 store settings but no Archive to S3 or Snapshots S3 location of its own; the store routes nothing",
				"server", e.Name)
		}
		for _, b := range buckets {
			if conflicted[b] {
				continue
			}
			if prev, ok := seen[b]; ok {
				if !prev.Equal(st) {
					conflicts = append(conflicts, bucketStoreConflict{Bucket: b, ServerA: owner[b], ServerB: e.Name})
					conflicted[b] = true
				}
				continue
			}
			seen[b] = st
			owner[b] = e.Name
		}
	}
	table := map[string]storage.BucketStore{}
	for b, st := range seen {
		if !conflicted[b] && !st.IsZero() {
			table[b] = st
		}
	}
	return table, conflicts
}

// syncBucketStores publishes the registry's bucket→store table to the
// storage package, where every S3 client and DuckDB session in this process
// reads it. Called on load and after every successful save. Callers hold
// r.mu (or own r exclusively, as LoadRegistry does).
func (r *Registry) syncBucketStores() {
	table, conflicts := bucketStoresOf(r.file.Servers, r.processBuckets)
	for _, c := range conflicts {
		if label, ok := r.processBuckets[c.Bucket]; ok && label == c.ServerA {
			// Not a disagreement two servers can resolve: a store on this
			// bucket is refused outright (checkBucketStore).
			slog.Warn("server registry: a server's S3 store names the daemon's --baseline-s3 bucket, which the command-line server (and every server given that location on upgrade) reads with the process-wide endpoint; the store is not applied to that bucket. Give the server another bucket, or set BINTRAIL_S3_ENDPOINT for the whole process",
				"bucket", c.Bucket, "server", c.ServerB)
			continue
		}
		slog.Warn("server registry: the same S3 bucket is read from different stores (one side may have no store set, or be the daemon's --baseline-s3 default); the bucket uses the ambient endpoint until they agree",
			"bucket", c.Bucket, "server_a", c.ServerA, "server_b", c.ServerB)
	}
	storage.SetBucketStores(table)
}

// DaemonBaselineS3Label names the daemon's --baseline-s3 bucket in refusals
// and warnings about a store claiming it.
const DaemonBaselineS3Label = "DBTrail's --baseline-s3 default"

// SetProcessS3Location registers an S3 location the daemon itself reads:
// the --baseline-s3 of the boot entry, which the servers that relied on it
// before #1684 were given as their own (MigrateProcessBaselineLocation), so
// they still read it the way they always did. Its bucket counts as a bucket with no store: a server naming
// it with a store is refused, and a hand-edited one leaves it unrouted. label
// names the setting in refusals and warnings. Called before serving.
func (r *Registry) SetProcessS3Location(label, loc string) {
	// Parsed as typed: the daemon's readers test the raw value for an s3://
	// prefix, so a padded one is a local directory to them, not a bucket.
	bucket, _, err := storage.ParseS3URL(loc)
	if err != nil {
		if loc != "" {
			slog.Warn("server registry: the daemon's default S3 location is not an s3://bucket/prefix/ URL, so no bucket is reserved for it",
				"setting", label, "location", loc, "error", err)
		}
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.processBuckets == nil {
		r.processBuckets = map[string]string{}
	}
	r.processBuckets[bucket] = label
	r.syncBucketStores()
}

// storeInputsChanged reports whether an edit touches anything the bucket
// store depends on: the store fields, keys included, or the S3 locations they
// apply to. Whitespace-only differences count (the check normalizes them away).
func storeInputsChanged(old, e ServerEntry) bool {
	return old.S3Endpoint != e.S3Endpoint || old.S3PathStyle != e.S3PathStyle || old.S3Region != e.S3Region ||
		old.S3AccessKeyID != e.S3AccessKeyID || old.S3SecretAccessKey != e.S3SecretAccessKey ||
		old.ArchiveS3 != e.ArchiveS3 || old.BaselineS3 != e.BaselineS3
}

// checkBucketStore validates e's S3 store fields, normalizes them in place,
// and refuses a shape that would save and then route a bucket somewhere its
// servers do not agree on. selfID exempts the entry being updated. Callers
// hold r.mu. Three refusals:
//   - a store with no S3 location of its own routes nothing. A location-less
//     server's Backups read the daemon's --baseline-s3 at run time, and that
//     bucket is not this server's to route;
//   - a store beside a location that does not parse would route only the
//     half that does;
//   - a bucket another server reads from a different store, "no store"
//     included: a store-less server on a routed bucket would be taken over,
//     then handed back when the store's server is deleted.
func (r *Registry) checkBucketStore(e *ServerEntry, selfID string) error {
	st, err := e.BucketStore()
	if err != nil {
		return err
	}
	e.S3Endpoint = st.Endpoint.URL
	e.S3PathStyle = strings.ToLower(strings.TrimSpace(e.S3PathStyle))
	e.S3Region = st.Region
	e.S3AccessKeyID, e.S3SecretAccessKey = st.AccessKeyID, st.SecretKey
	if !st.IsZero() {
		for _, loc := range []struct{ field, value string }{{"Archive to S3", e.ArchiveS3}, {"Snapshots S3", e.BaselineS3}} {
			if loc.value == "" {
				continue
			}
			if _, _, err := storage.ParseS3URL(loc.value); err != nil {
				return fmt.Errorf("%w: the %s location %q is not an s3://bucket/prefix/ URL, so the S3 store cannot apply to it", storage.ErrBucketStoreConfig, loc.field, loc.value)
			}
		}
		if len(e.s3Buckets()) == 0 {
			return fmt.Errorf("%w: an S3 store applies to this server's own buckets; set its Archive to S3 or Snapshots S3 location, or clear the S3 store fields", storage.ErrBucketStoreConfig)
		}
	}
	for _, b := range e.s3Buckets() {
		if label, ok := r.processBuckets[b]; ok && !st.IsZero() {
			return fmt.Errorf("%w: bucket %q is %s, which the command-line server reads from AWS or the process-wide endpoint; a per-server store would take it over, so use another bucket, or set BINTRAIL_S3_ENDPOINT for the whole process",
				ErrS3StoreConflict, b, label)
		}
		for _, other := range r.file.Servers {
			if other.ID == selfID || !slices.Contains(other.s3Buckets(), b) {
				continue
			}
			ost, err := other.BucketStore()
			if err != nil {
				// It loads as store-less (bucketStoresOf). Say why: the
				// operator would otherwise copy settings that are ignored.
				if st.IsZero() {
					continue
				}
				return fmt.Errorf("%w: bucket %q is also used by server %q, whose S3 store settings are invalid and ignored (%v), so it reads the bucket from AWS or the process-wide endpoint; fix that server's S3 store first",
					ErrS3StoreConflict, b, other.Name, err)
			}
			if ost.Equal(st) {
				continue
			}
			return fmt.Errorf("%w: bucket %q is also used by server %q, %s; a bucket has one store, so give both servers the same S3 store settings or use another bucket",
				ErrS3StoreConflict, b, other.Name, storeDifference(st, ost))
		}
	}
	return nil
}

// storeDifference says how other's store differs from this one's, in the
// server form's words. Never a key value.
func storeDifference(this, other storage.BucketStore) string {
	switch {
	case other.IsZero():
		return "which has no S3 store set and reads it from AWS or the process-wide endpoint"
	case this.IsZero():
		return "which reads it from its own S3 store"
	case this.SameRouting(other):
		return "with different S3 keys"
	default:
		return "with a different S3 endpoint, addressing or region"
	}
}

// List returns a copy of the entries, in file order. The copy is shallow:
// each entry's Extra map is shared with the registry — treat returned entries
// as read-only (nothing in the console mutates Extra off a copy today).
func (r *Registry) List() []ServerEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]ServerEntry, len(r.file.Servers))
	copy(out, r.file.Servers)
	return out
}

// Get returns the entry with the given id. Like List, the entry's Extra map
// is shared with the registry — treat it as read-only.
func (r *Registry) Get(id string) (ServerEntry, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range r.file.Servers {
		if e.ID == id {
			return e, true
		}
	}
	return ServerEntry{}, false
}

// Len reports the number of registry entries.
func (r *Registry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.file.Servers)
}

// ReadOnly reports whether mutating operations are refused (newer-version file).
func (r *Registry) ReadOnly() bool { return r.readOnly }

// Rotation returns the saved global rotation policy, or false when none is set
// (the daemon's --rotate-* flags/env are in force). The rotation loop's
// settings provider reads this every cycle, so an override applies live.
func (r *Registry) Rotation() (RotationConfig, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.file.Rotation == nil {
		return RotationConfig{}, false
	}
	return *r.file.Rotation, true
}

// SetRotation persists the global rotation policy. Like every registry
// mutation it rewrites the file atomically and is refused on a newer-version
// (read-only) file. The caller validates the field grammar.
func (r *Registry) SetRotation(rc RotationConfig) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readOnly {
		return ErrRegistryReadOnly
	}
	prev := r.file.Rotation
	r.file.Rotation = &rc
	if err := r.save(); err != nil {
		r.file.Rotation = prev // roll back
		return err
	}
	return nil
}

// Add validates, mints an id, appends, and persists the entry. The returned
// entry carries the generated ID.
func (r *Registry) Add(e ServerEntry) (ServerEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.addLocked(e)
}

// AddAutoNamed is Add for an entry nobody named: when e.Name is empty and base
// is not, the name is derived from base under the SAME lock the append takes,
// so two operators adding the first server for one host cannot both derive the
// same name and have one of them refused as a duplicate.
//
// A name the caller DID supply is used verbatim, duplicate refusal included —
// deriving is what happens when nobody chose, never a silent rename of what
// somebody did choose. e.Name is compared to "" rather than trimmed, because
// that is exactly the emptiness rule checkName applies one line later; the
// handlers trim before they get here.
func (r *Registry) AddAutoNamed(e ServerEntry, base string) (ServerEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e.Name == "" && base != "" {
		e.Name = r.uniqueNameLocked(base)
	}
	return r.addLocked(e)
}

// addLocked is Add's body. Callers hold r.mu.
func (r *Registry) addLocked(e ServerEntry) (ServerEntry, error) {
	if r.readOnly {
		return ServerEntry{}, ErrRegistryReadOnly
	}
	// One source family per installation (family.go), before anything else
	// is checked or made: the refusal says nothing was changed.
	if err := familyRefusal(r.file.Servers, "", e.Flavor); err != nil {
		return ServerEntry{}, err
	}
	return r.insertLocked(e)
}

// insertLocked is addLocked past the family rule: everything else an added
// server goes through. Only addLocked calls it; it is apart so that a test
// can put a server of the other family in a registry the way a hand edit of
// the file does, which is the only way one can be there.
func (r *Registry) insertLocked(e ServerEntry) (ServerEntry, error) {
	if err := r.checkName(e.Name, ""); err != nil {
		return ServerEntry{}, err
	}
	if err := r.checkBucketStore(&e, ""); err != nil {
		return ServerEntry{}, err
	}
	id, err := genServerID()
	if err != nil {
		return ServerEntry{}, fmt.Errorf("generate server id: %w", err)
	}
	e.ID = id
	e.LocalKeepHeldDir = ""             // registry-owned; a new entry never starts held
	e.Hidden = nil                      // SetHidden is the only writer (#2529)
	e.SQLMode, e.SQLFresh = "", false   // SetSQLFresh is the only writer (#2546)
	e.SQLLikeIgnoresCase = false        // SetSQLMode is the only writer
	e.SQLMaxBehindSource = 0            // SetSQLMode is the only writer (#2777)
	e.PortUser, e.PortPassword = "", "" // SetPortLogin is the only writer
	e.LocalKeepSavedWith = keepMark(e)  // registry-owned (#2675)
	// SetForwardWithCaptureAccount is the only writer (#3054): a new
	// server has no answer yet.
	e.ForwardWithCaptureAccount, e.ForwardWithCaptureAccountFor = false, ""
	r.file.Servers = append(r.file.Servers, e)
	if err := r.save(); err != nil {
		r.file.Servers = r.file.Servers[:len(r.file.Servers)-1] // roll back
		return ServerEntry{}, err
	}
	return e, nil
}

// Update replaces the entry with e.ID and persists. The caller is responsible
// for keep-password merging — the registry stores exactly what it is given.
// Unknown phase-2 fields survive: the stored entry's Extra is carried over
// unless the caller supplied its own.
func (r *Registry) Update(e ServerEntry) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.updateLocked(e)
}

// UpdateWith reads entry id and saves what edit makes of it, under one hold
// of the lock, so a write fired from the background cannot put back a copy
// read before a concurrent edit. edit returns the entry and whether to save
// it; it must not call back into the registry.
func (r *Registry) UpdateWith(id string, edit func(ServerEntry) (ServerEntry, bool)) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, cur := range r.file.Servers {
		if cur.ID == id {
			e, save := edit(cur)
			if !save {
				return nil
			}
			return r.updateLocked(e)
		}
	}
	return ErrUnknownServer
}

// updateLocked is Update with r.mu held.
func (r *Registry) updateLocked(e ServerEntry) error {
	if r.readOnly {
		return ErrRegistryReadOnly
	}
	if err := r.checkName(e.Name, e.ID); err != nil {
		return err
	}
	for i, old := range r.file.Servers {
		if old.ID != e.ID {
			continue
		}
		// The store is re-validated only when the edit TOUCHES it (the three
		// fields or the S3 locations they apply to). A hand-edited file with
		// an invalid s3_endpoint is warned about at load; refusing every
		// other save of that entry over it would block "stop monitoring" and
		// the backup schedule until the YAML is fixed.
		if storeInputsChanged(old, e) {
			if err := r.checkBucketStore(&e, e.ID); err != nil {
				return err
			}
		}
		if e.Extra == nil {
			e.Extra = old.Extra // preserve forward-compat fields across edits
		}
		// Registry-owned (#1681): always the stored value, whatever was sent.
		e.LocalKeepHeldDir = old.LocalKeepHeldDir
		// So are the hidden rules (#2529): SetHidden is their only writer.
		e.Hidden = old.Hidden
		// And the fresh mode (#2546): SetSQLFresh is its only writer.
		e.SQLMode, e.SQLFresh = old.SQLMode, old.SQLFresh
		// And the LIKE switch: SetSQLMode is its only writer.
		e.SQLLikeIgnoresCase = old.SQLLikeIgnoresCase
		// And the copy's lag limit (#2777): SetSQLMode is its only writer.
		e.SQLMaxBehindSource = old.SQLMaxBehindSource
		// And the application login: SetPortLogin is its only writer.
		e.PortUser, e.PortPassword = old.PortUser, old.PortPassword
		// And the answer about forwarding with the capture account (#3054):
		// SetForwardWithCaptureAccount is its only writer, and it was given
		// about one account. An edit that points the source at another user
		// or another address takes it back.
		e.ForwardWithCaptureAccount, e.ForwardWithCaptureAccountFor = false, ""
		if old.ForwardWithCaptureAccount && sameSourceAccount(old, e) {
			e.ForwardWithCaptureAccount, e.ForwardWithCaptureAccountFor = true, old.ForwardWithCaptureAccountFor
		}
		// Within MySQL and MariaDB the Source type is registry-owned too:
		// capture corrects it (CorrectSourceFlavor), and an edit built from
		// a copy read before that must not put the old value back. No edit
		// can change it on purpose: the edit endpoint refuses a new flavor.
		if mysqlFamily(old.SourceFlavor()) && mysqlFamily(e.SourceFlavor()) {
			e.Flavor = old.Flavor
		}
		startUploadIntervalWithFirstDestination(old, &e)
		rememberEachUpdate(old, &e)
		// Registry-owned (#2675): the count this build saves beside a
		// destination is one it applies, and is marked so.
		e.LocalKeepSavedWith = keepMark(e)
		// The whole list is copied: marking a folder that stops being shared
		// changes OTHER entries, and a failed save must undo all of it.
		prev := slices.Clone(r.file.Servers)
		r.file.Servers[i] = e
		markHeldFolders(prev, r.file.Servers)
		if err := r.save(); err != nil {
			r.file.Servers = prev // roll back
			return err
		}
		return nil
	}
	return ErrUnknownServer
}

// SetHidden saves the hidden rules of entry id (#2529), already parsed: an
// empty set removes them. It is the only writer of ServerEntry.Hidden, and it
// changes nothing else in the entry.
func (r *Registry) SetHidden(id string, set *hiderules.Set) (ServerEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readOnly {
		return ServerEntry{}, ErrRegistryReadOnly
	}
	for i, old := range r.file.Servers {
		if old.ID != id {
			continue
		}
		// Keys a newer build wrote under the rules are kept: this build
		// cannot read them, and dropping them would drop restrictions.
		var keep map[string]any
		if old.Hidden != nil {
			keep = old.Hidden.Extra
		}
		var next *hiderules.Rules
		if !set.Empty() || len(keep) > 0 {
			rules := set.Rules()
			rules.Extra = keep
			next = &rules
		}
		prev := old.Hidden
		r.file.Servers[i].Hidden = next
		if err := r.save(); err != nil {
			r.file.Servers[i].Hidden = prev // roll back
			return ServerEntry{}, err
		}
		return r.file.Servers[i], nil
	}
	return ServerEntry{}, ErrUnknownServer
}

// The values of ServerEntry.SQLMode.
const (
	sqlModeFresh = "fresh"
	sqlModeFast  = "fast"
)

// SQLFreshOn is whether this server's statements on the SQL port read tails
// as far as its own entry says: its saved choice, and fresh when none is
// saved. The process that serves the port may still be told otherwise for
// every server (BINTRAIL_SQL_TAILS).
func (e ServerEntry) SQLFreshOn() bool { return e.SQLMode != sqlModeFast }

// SQLFreshSaved is whether a choice was saved for this server, as opposed to
// the default applying.
func (e ServerEntry) SQLFreshSaved() bool {
	return e.SQLMode == sqlModeFresh || e.SQLMode == sqlModeFast || e.SQLFresh
}

// setSQLFresh writes a saved choice into the entry.
func (e *ServerEntry) setSQLFresh(on bool) {
	e.SQLMode, e.SQLFresh = sqlModeFast, false
	if on {
		e.SQLMode, e.SQLFresh = sqlModeFresh, true
	}
}

// SetSQLFresh saves whether entry id's statements on the SQL port read
// tails (#2546). It is the only writer of ServerEntry.SQLFresh, and it
// changes nothing else in the entry. Either value is a saved choice: fast
// is stored, not left absent.
func (r *Registry) SetSQLFresh(id string, on bool) (ServerEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readOnly {
		return ServerEntry{}, ErrRegistryReadOnly
	}
	for i, old := range r.file.Servers {
		if old.ID != id {
			continue
		}
		r.file.Servers[i].setSQLFresh(on)
		if err := r.save(); err != nil {
			r.file.Servers[i].SQLMode, r.file.Servers[i].SQLFresh = old.SQLMode, old.SQLFresh // roll back
			return ServerEntry{}, err
		}
		return r.file.Servers[i], nil
	}
	return ServerEntry{}, ErrUnknownServer
}

// SetSQLMode saves entry id's choices for its statements on the SQL port in
// one write: the fresh mode when fresh is not nil (as SetSQLFresh), and
// whether statements with LIKE go to the copy when like is not nil, and the
// copy's lag limit in seconds when maxBehind is not nil (0 removes it). It is
// the only writer of ServerEntry.SQLLikeIgnoresCase and
// ServerEntry.SQLMaxBehindSource. Either all that is given is saved or none
// of it is.
func (r *Registry) SetSQLMode(id string, fresh, like *bool, maxBehind *int64) (ServerEntry, error) {
	if maxBehind != nil {
		if err := checkMaxBehindSource(*maxBehind); err != nil {
			return ServerEntry{}, err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readOnly {
		return ServerEntry{}, ErrRegistryReadOnly
	}
	for i, old := range r.file.Servers {
		if old.ID != id {
			continue
		}
		if fresh != nil {
			r.file.Servers[i].setSQLFresh(*fresh)
		}
		if like != nil {
			r.file.Servers[i].SQLLikeIgnoresCase = *like
		}
		if maxBehind != nil {
			r.file.Servers[i].SQLMaxBehindSource = *maxBehind
		}
		if err := r.save(); err != nil {
			r.file.Servers[i] = old // roll back
			return ServerEntry{}, err
		}
		return r.file.Servers[i], nil
	}
	return ServerEntry{}, ErrUnknownServer
}

// CorrectSourceFlavor saves detected, the flavor the server reported when
// capture asked it, as the Source type of entry id, and reports whether the
// saved value changed. For MySQL and MariaDB the saved type is a hint that
// capture already overrides; this makes the label every other reader sees
// (the server list, the snapshot trigger, the capture status read) say what
// capture runs as. Only a move between mysql and mariadb is made: an entry
// saved as postgres is never touched, and detected must be mysql or mariadb.
// A saved value that already means detected is left as written, so an old
// blank entry of a MySQL server stays blank.
func (r *Registry) CorrectSourceFlavor(id, detected string) (bool, error) {
	want, err := NormalizeFlavor(detected)
	if err != nil || strings.TrimSpace(detected) == "" || want == FlavorPostgres {
		return false, fmt.Errorf("%q is not a flavor a MySQL or MariaDB server reports", detected)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, old := range r.file.Servers {
		if old.ID != id {
			continue
		}
		have := old.SourceFlavor()
		if have == FlavorPostgres || have == want {
			return false, nil
		}
		// Read-only only matters when something would be written: an entry
		// already right is not a failed correction.
		if r.readOnly {
			return false, ErrRegistryReadOnly
		}
		prev := old.Flavor
		r.file.Servers[i].Flavor = want
		if err := r.save(); err != nil {
			r.file.Servers[i].Flavor = prev // roll back
			return false, err
		}
		return true, nil
	}
	return false, ErrUnknownServer
}

// UndoAdd removes an entry Add just created, when the rest of the create
// failed. Unlike Delete it marks no folder held (#1681): the entry never took
// a snapshot, so the folder it pointed at holds nothing of its.
func (r *Registry) UndoAdd(id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readOnly {
		return ErrRegistryReadOnly
	}
	for i, old := range r.file.Servers {
		if old.ID != id {
			continue
		}
		prev := slices.Clone(r.file.Servers)
		r.file.Servers = append(slices.Clone(r.file.Servers[:i]), r.file.Servers[i+1:]...)
		if err := r.save(); err != nil {
			r.file.Servers = prev // roll back
			return err
		}
		return nil
	}
	return ErrUnknownServer
}

// Delete removes the entry with the given id and persists.
func (r *Registry) Delete(id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readOnly {
		return ErrRegistryReadOnly
	}
	for i, old := range r.file.Servers {
		if old.ID != id {
			continue
		}
		// Copied whole before the delete: the append below rewrites the
		// backing array in place, and markHeldFolders changes other entries.
		prev := slices.Clone(r.file.Servers)
		r.file.Servers = append(slices.Clone(r.file.Servers[:i]), r.file.Servers[i+1:]...)
		markHeldFolders(prev, r.file.Servers)
		// A deleted server leaves its groups (#3929); a group left with no
		// server goes with it.
		prevGroups := r.file.Groups
		r.file.Groups = groupsWithout(r.file.Groups, id)
		if err := r.save(); err != nil {
			r.file.Servers = prev // roll back
			r.file.Groups = prevGroups
			return err
		}
		return nil
	}
	return ErrUnknownServer
}

// setReservedUser makes f the username no server may be named (the MySQL
// port's monitor login). f is called under r.mu, so it must not take it.
func (r *Registry) setReservedUser(f func() string) {
	r.mu.Lock()
	r.reservedUser = f
	r.mu.Unlock()
}

// setReservedLogin makes f the console login's username, which no server
// may be named either. f is called under r.mu, so it must not take it.
func (r *Registry) setReservedLogin(f func() string) {
	r.mu.Lock()
	r.reservedLogin = f
	r.mu.Unlock()
}

// underLock runs f with the registry's lock held, over its entries and
// groups: a change
// elsewhere decided against them (the monitor login) cannot race a server
// added or a login saved in between. f must not call the registry.
func (r *Registry) underLock(f func(entries []ServerEntry, groups []ServerGroup) error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return f(r.file.Servers, r.file.Groups)
}

// checkName enforces non-empty unique names; selfID exempts the entry being
// updated. Callers hold r.mu. The boot entry's reserved id doubles as a
// reserved name so the switcher never shows two entries labeled "default".
func (r *Registry) checkName(name, selfID string) error {
	if name == "" {
		return errors.New("server name is required")
	}
	if name == bootServerID {
		return fmt.Errorf("%q is reserved for the command-line server", bootServerID)
	}
	// A name saved before #3899 may hold a character NameCharRefusal
	// refuses: its server still takes every other edit, and a rename to a
	// name without one. Only a name that is new to the entry is checked.
	kept := false
	for _, e := range r.file.Servers {
		if selfID != "" && e.ID == selfID && e.Name == name {
			kept = true
		}
	}
	if !kept {
		if err := NameCharRefusal(name); err != nil {
			return err
		}
	}
	// The monitor login's username, checked only when the name changes: a
	// server already called that (a hand edit) must still take other edits,
	// such as starting its capture. The port refuses the collision itself.
	renamed := true
	for _, e := range r.file.Servers {
		if selfID != "" && e.ID == selfID && strings.EqualFold(e.Name, name) {
			renamed = false
		}
	}
	if r.reservedUser != nil && renamed {
		if u := r.reservedUser(); u != "" && strings.EqualFold(u, name) {
			return fmt.Errorf("%w: %q is the MySQL port's monitor login", ErrPortLoginConflict, name)
		}
	}
	if r.reservedLogin != nil && renamed {
		if u := r.reservedLogin(); u != "" && strings.EqualFold(u, name) {
			return fmt.Errorf("%w: %q is the web console's login, which the MySQL port takes for its admin connection", ErrPortLoginConflict, name)
		}
	}
	// A group is entered by its name where a server is (#3929): one name
	// must not mean both.
	for _, g := range r.file.Groups {
		if strings.EqualFold(g.Name, name) {
			return fmt.Errorf("%w: %q is a server group", ErrDuplicateName, name)
		}
	}
	for _, e := range r.file.Servers {
		if e.Name == name && e.ID != selfID {
			return ErrDuplicateName
		}
		// On the MySQL-protocol port a username selects a server by its name
		// or by an application login: a name that is another server's login
		// would make one username mean two servers.
		if e.ID != selfID && e.PortUser != "" && strings.EqualFold(e.PortUser, name) {
			return fmt.Errorf("%w: %q is the application login of server %q", ErrPortLoginConflict, name, e.Name)
		}
	}
	return nil
}

// NameCharRefusal is why name cannot be a server's name for a character it
// holds, nil when it holds none (#3899): a control character (a line break,
// a tab, an escape), a format character (Unicode category Cf: the direction
// overrides, the zero-width ones) or a line or paragraph separator (U+2028,
// U+2029). The name is printed in commands people copy, in the web
// interface and in log lines, and such a character makes a line look like
// something other than what it is. Letters of any script are allowed.
//
// The error says which kind of character, its code point and where it is,
// counting characters from 1; it never prints the character itself.
func NameCharRefusal(name string) error {
	pos := 0
	for _, c := range name {
		pos++
		kind := ""
		switch {
		case unicode.IsControl(c):
			kind = "a control character"
			switch c {
			case '\n', '\r':
				kind = "a line break"
			case '\t':
				kind = "a tab"
			}
		case unicode.Is(unicode.Zl, c):
			kind = "a line separator"
		case unicode.Is(unicode.Zp, c):
			kind = "a paragraph separator"
		case unicode.Is(unicode.Cf, c):
			kind = "an invisible format character"
			switch {
			case c >= 0x202A && c <= 0x202E, c >= 0x2066 && c <= 0x2069, c == 0x200E, c == 0x200F, c == 0x061C:
				kind = "an invisible text-direction character"
			case c == 0x200B, c == 0x200C, c == 0x200D, c == 0x2060, c == 0xFEFF:
				kind = "an invisible zero-width character"
			}
		default:
			continue
		}
		return fmt.Errorf("%w: %s (U+%04X) is character %d of the name. Type the name again without it", ErrNameCharacter, kind, c, pos)
	}
	return nil
}

// save writes the registry atomically: marshal → temp file in the same
// directory → fsync → rename. Callers hold r.mu. The file is 0600 and its
// directory 0700 — it holds DSN passwords (same class as shim.yaml/dump.key).
func (r *Registry) save() error {
	if r.path == "" {
		r.syncBucketStores()
		return nil // in-memory registry
	}
	data, err := yaml.Marshal(&r.file)
	if err != nil {
		return fmt.Errorf("marshal server registry: %w", err)
	}
	// The write itself is writeFilePrivateAtomic (draft.go): temp file in the
	// same directory → chmod 0600 → fsync → rename, in a 0700 directory. It was
	// written here first and moved out when the Connect draft needed exactly
	// the same discipline for exactly the same reason — both files hold
	// passwords — so there is one implementation of it, not two that drift.
	if err := writeFilePrivateAtomic(r.path, data); err != nil {
		return fmt.Errorf("save server registry: %w", err)
	}
	// A migration this file could not hold at startup (#1684) is in it now:
	// the page stops saying it is not.
	r.migration.NotSaved = ""
	r.syncBucketStores()
	return nil
}

// Path returns the registry file's path, or "" for an in-memory registry.
// Console state files that belong beside it are named from this.
//
// Nil-safe: Config.Registry is optional, so a nil *Registry is a real shape in
// this package, and "no registry" and "an in-memory registry" mean the same
// thing to every caller of this — nothing on disk to sit beside.
func (r *Registry) Path() string {
	if r == nil {
		return ""
	}
	return r.path
}

// genServerID returns a random 8-byte hex id (16 chars) — stable across
// renames, unguessable, and short enough to read in a YAML file.
func genServerID() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
