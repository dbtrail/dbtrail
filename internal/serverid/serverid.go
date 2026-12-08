// Package serverid manages persistent server identities for bintrail.
// Each source server is assigned a unique bintrail_id (UUID) on first contact —
// keyed on the server's @@server_uuid for MySQL, or on a synthesized
// address-derived anchor for MariaDB (which has no @@server_uuid; see
// SyntheticServerUUID). Identity resolution uses five rules to handle UUID
// regeneration, host migration, and cloned-server conflicts while preserving the
// bintrail_id.
package serverid

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
)

// DDLBintrailServers is the canonical CREATE TABLE statement for bintrail_servers.
// Used by `bintrail init` and by testutil.InitIndexTables to ensure a single
// source of truth for the schema.
const DDLBintrailServers = `CREATE TABLE IF NOT EXISTS bintrail_servers (
    bintrail_id       CHAR(36)        NOT NULL,
    server_uuid       CHAR(36)        NOT NULL,
    host              VARCHAR(255)    NOT NULL,
    port              SMALLINT UNSIGNED NOT NULL DEFAULT 3306,
    username          VARCHAR(255)    NOT NULL,
    created_at        TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at        TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    decommissioned_at TIMESTAMP       NULL DEFAULT NULL,
    cluster_uuid      CHAR(36)        NULL DEFAULT NULL COMMENT ` + "'" + ClusterUUIDServersComment + "'" + `,
    PRIMARY KEY (bintrail_id),
    INDEX idx_server_uuid    (server_uuid),
    INDEX idx_host_port_user (host, port, username)
) ENGINE=InnoDB`

// DDLBintrailServerChanges is the canonical CREATE TABLE statement for
// bintrail_server_changes. Append-only audit trail — never update or delete rows.
const DDLBintrailServerChanges = `CREATE TABLE IF NOT EXISTS bintrail_server_changes (
    id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    bintrail_id   CHAR(36)        NOT NULL,
    field_changed ENUM('server_uuid','host','port','username') NOT NULL,
    old_value     VARCHAR(255)    NOT NULL,
    new_value     VARCHAR(255)    NOT NULL,
    detected_at   TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    cluster_uuid  CHAR(36)        NULL DEFAULT NULL COMMENT ` + "'" + ClusterUUIDChangesComment + "'" + `,
    PRIMARY KEY (id),
    INDEX idx_bintrail_id (bintrail_id),
    INDEX idx_detected_at (detected_at)
) ENGINE=InnoDB`

// The comments of the two cluster_uuid columns (#3586), shared by the CREATE
// TABLE statements above and the ALTER TABLE that adds them to an older index
// (indexer.EnsureSchema).
const (
	ClusterUUIDServersComment = "Galera cluster (wsrep_cluster_state_uuid) the server was a ready node of in the Primary component when last seen; NULL = not a cluster node, or not known (#3586)"
	ClusterUUIDChangesComment = "for a server_uuid change: the Galera cluster the old and the new server were both ready nodes of; NULL = not shown to be one cluster (#3586)"
)

// NotSameClusterSQL is the WHERE condition of a bintrail_server_changes row
// that is NOT a move between two nodes of one Galera cluster (#3586): a
// change of host, port or user, or of server_uuid where nothing showed both
// servers in one cluster. A reader that does not compare binary log
// positions (a window read by event id) counts only these; a move between
// nodes leaves it nothing to compare.
const NotSameClusterSQL = "(field_changed <> 'server_uuid' OR cluster_uuid IS NULL OR cluster_uuid = '')"

// IsUnknownColumn says err is MySQL's 1054 (unknown column): an index whose
// bintrail_server_changes predates cluster_uuid, where no row can be a move
// between nodes of one cluster.
func IsUnknownColumn(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == 1054
}

// ErrConflict is returned by ResolveServer when the observed server_uuid matches
// one active record while the observed host+port+username matches a different
// active record — a cloned-server situation that requires manual resolution.
//
// It is a comparable value, not an errors.New sentinel, so it can declare its
// usage-telemetry class (a cloned server is a setup the operator has to fix,
// hence config_invalid) while errors.Is(err, ErrConflict) keeps working.
var ErrConflict error = conflictError{}

type conflictError struct{}

func (conflictError) Error() string {
	return "server identity conflict: server_uuid and host:port:username match different records — resolve manually"
}

// TelemetryClass implements telemetry.Classed.
func (conflictError) TelemetryClass() string { return "config_invalid" }

// Server represents an active row in bintrail_servers.
type Server struct {
	BintrailID string
	ServerUUID string
	Host       string
	Port       uint16
	Username   string
	// ClusterUUID is the Galera cluster the server was a node of when last
	// seen (bintrail_servers.cluster_uuid); "" when not one, not known, or
	// the index has no such column.
	ClusterUUID string
}

// resolution is the outcome of resolveIdentity.
type resolution int

const (
	resNoChange  resolution = iota // Rule 1: exact match — no update needed
	resMigration                   // Rule 2: UUID matches, host/port/user changed
	resUUIDRegen                   // Rule 3: host+port+user matches, UUID changed
	resNew                         // Rule 4: no match → register new server
	resConflict                    // Rule 5: ambiguous → manual resolution required
)

// resolveIdentity applies the five-rule identity resolution algorithm against
// a set of active servers. It is a pure function with no DB side-effects,
// making it straightforward to unit-test.
//
// Rules:
//  1. UUID + host + port + user all match same record → no change
//  2. UUID matches one record, host/port/user differ → migration (update fields)
//  3. host+port+user match one record, UUID differs → UUID regeneration (update UUID)
//  4. No record matches either criterion → new server
//  5. UUID matches one record AND host+port+user match a DIFFERENT record → conflict
func resolveIdentity(servers []Server, serverUUID, host string, port uint16, username string) (*Server, resolution) {
	var uuidMatch *Server
	var hpuMatch *Server
	for i := range servers {
		s := &servers[i]
		if s.ServerUUID == serverUUID {
			uuidMatch = s
		}
		if s.Host == host && s.Port == port && s.Username == username {
			hpuMatch = s
		}
	}

	switch {
	case uuidMatch != nil && hpuMatch != nil && uuidMatch.BintrailID == hpuMatch.BintrailID:
		// Rule 1: exact match on all components.
		return uuidMatch, resNoChange
	case uuidMatch != nil && hpuMatch != nil && uuidMatch.BintrailID != hpuMatch.BintrailID:
		// Rule 5: UUID matches one record, host+port+user match a different one.
		return nil, resConflict
	case uuidMatch != nil:
		// Rule 2: UUID matches, host/port/user changed (migration or reconfiguration).
		return uuidMatch, resMigration
	case hpuMatch != nil:
		// Rule 3: host+port+user match, UUID changed (UUID regeneration).
		return hpuMatch, resUUIDRegen
	default:
		// Rule 4: no match at all → genuinely new server.
		return nil, resNew
	}
}

// loadCandidatesForUpdate fetches active server records that match either the
// server_uuid or the host+port+username, locking them for update to prevent
// concurrent registrations from producing duplicate active entries.
//
// The SELECT ... FOR UPDATE + InnoDB gap locks ensure that no other transaction
// can insert a matching row between the SELECT and the subsequent INSERT/UPDATE
// in this transaction.
func loadCandidatesForUpdate(ctx context.Context, tx *sql.Tx, serverUUID, host string, port uint16, username string, withCluster bool) ([]Server, error) {
	cluster := "''"
	if withCluster {
		cluster = "COALESCE(cluster_uuid, '')"
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT bintrail_id, server_uuid, host, port, username, `+cluster+`
		 FROM bintrail_servers
		 WHERE (server_uuid = ? OR (host = ? AND port = ? AND username = ?))
		   AND decommissioned_at IS NULL
		 FOR UPDATE`,
		serverUUID, host, port, username)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var servers []Server
	for rows.Next() {
		var s Server
		if err := rows.Scan(&s.BintrailID, &s.ServerUUID, &s.Host, &s.Port, &s.Username, &s.ClusterUUID); err != nil {
			return nil, err
		}
		servers = append(servers, s)
	}
	return servers, rows.Err()
}

// hasClusterColumns says both tables carry cluster_uuid (#3586). An index
// created by an older build that no command migrated yet has neither, and
// resolution then runs exactly as it did before.
func hasClusterColumns(ctx context.Context, tx *sql.Tx) (bool, error) {
	var n int
	err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND COLUMN_NAME = 'cluster_uuid'
		  AND TABLE_NAME IN ('bintrail_servers', 'bintrail_server_changes')`).Scan(&n)
	return n == 2, err
}

// logChange inserts a row into bintrail_server_changes to audit an identity
// component change. cluster, when not "", is the Galera cluster the old and
// the new server were both nodes of (only for a server_uuid change); it is
// written only where the column exists.
func logChange(ctx context.Context, tx *sql.Tx, bintrailID, field, oldVal, newVal, cluster string) error {
	if cluster != "" {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO bintrail_server_changes (bintrail_id, field_changed, old_value, new_value, cluster_uuid)
			 VALUES (?, ?, ?, ?, ?)`,
			bintrailID, field, oldVal, newVal, cluster)
		return err
	}
	_, err := tx.ExecContext(ctx,
		`INSERT INTO bintrail_server_changes (bintrail_id, field_changed, old_value, new_value)
		 VALUES (?, ?, ?, ?)`,
		bintrailID, field, oldVal, newVal)
	return err
}

// sameClusterOf is the Galera cluster a change from old to a server that
// reports cluster is a move within, or "" when it is not shown to be one:
// both must report the same cluster, and capture must be able to go on
// reading the new one where it stopped (continues: GTID mode, and its
// @@gtid_executed holds every transaction capture recorded). An old record with none (a server
// registered by a build that did not read it, or seen outside a cluster) or
// a new server that reports none is not one cluster: a reader then refuses
// as it always did.
func sameClusterOf(old *Server, cluster string, continues bool) string {
	if !continues || old == nil || cluster == "" || old.ClusterUUID != cluster {
		return ""
	}
	return cluster
}

// NormalizeClusterUUID is a cluster id as bintrail_servers stores it: the
// lowercase canonical form of a UUID, or "" for anything that is not one,
// and for the all-zero UUID a node reports before it joins a cluster.
func NormalizeClusterUUID(s string) string {
	u, err := uuid.Parse(strings.TrimSpace(s))
	if err != nil || u == uuid.Nil {
		return ""
	}
	return u.String()
}

// ResolveServer looks up or registers a server in bintrail_servers, returning its
// stable bintrail_id. It runs inside a transaction with SELECT ... FOR UPDATE to
// prevent concurrent callers from creating duplicate active entries for the same
// server. Any detected component changes are recorded in bintrail_server_changes.
//
// Returns ErrConflict if server_uuid and host+port+username match two different
// active records (cloned-server situation). The caller should log a warning and
// refuse to operate until the conflict is resolved manually.
func ResolveServer(ctx context.Context, db *sql.DB, serverUUID, host string, port uint16, username string) (string, error) {
	return ResolveServerInCluster(ctx, db, serverUUID, host, port, username, "", false)
}

// ResolveServerInCluster is ResolveServer for a server that reports which
// Galera cluster it is a node of (cluster, a wsrep_cluster_state_uuid; ""
// when it is not one or that is not known, NormalizeClusterUUID's form).
//
// The server's record keeps the cluster it was last seen in. When the same
// address answers with another server_uuid (rule 3) and the old record and
// the new server name the same cluster, and continues says capture can go on
// reading the new server where it stopped, the change row carries it
// (bintrail_server_changes.cluster_uuid): capture reconnected to another node
// of one cluster, as behind a proxy after a restart (#3586). Readers that do
// not compare binary log positions do not count such a row.
func ResolveServerInCluster(ctx context.Context, db *sql.DB, serverUUID, host string, port uint16, username, cluster string, continues bool) (string, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return "", fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck

	id, err := resolveInTx(ctx, tx, serverUUID, host, port, username, NormalizeClusterUUID(cluster), continues)
	if err != nil {
		return "", err
	}

	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("commit: %w", err)
	}
	return id, nil
}

func resolveInTx(ctx context.Context, tx *sql.Tx, serverUUID, host string, port uint16, username, cluster string, continues bool) (string, error) {
	withCluster, err := hasClusterColumns(ctx, tx)
	if err != nil {
		return "", fmt.Errorf("check the cluster columns: %w", err)
	}
	if !withCluster {
		cluster = ""
	}
	servers, err := loadCandidatesForUpdate(ctx, tx, serverUUID, host, port, username, withCluster)
	if err != nil {
		return "", fmt.Errorf("load candidates: %w", err)
	}

	matched, rule := resolveIdentity(servers, serverUUID, host, port, username)

	// setCluster records the cluster the server reports now on its record:
	// set, changed, or cleared when it no longer reports one.
	setCluster := func(id, was string) error {
		if !withCluster || was == cluster {
			return nil
		}
		_, err := tx.ExecContext(ctx, `UPDATE bintrail_servers SET cluster_uuid = NULLIF(?, '') WHERE bintrail_id = ?`, cluster, id)
		if err != nil {
			return fmt.Errorf("record the server's cluster: %w", err)
		}
		return nil
	}

	switch rule {
	case resNoChange:
		if err := setCluster(matched.BintrailID, matched.ClusterUUID); err != nil {
			return "", err
		}
		return matched.BintrailID, nil

	case resConflict:
		var uuidMatch, hpuMatch *Server
		for i := range servers {
			s := &servers[i]
			if s.ServerUUID == serverUUID {
				uuidMatch = s
			}
			if s.Host == host && s.Port == port && s.Username == username {
				hpuMatch = s
			}
		}
		return "", fmt.Errorf("%w: server_uuid %q belongs to bintrail_id %q but %s:%d/%s belongs to bintrail_id %q",
			ErrConflict, serverUUID, uuidMatch.BintrailID, host, port, username, hpuMatch.BintrailID)

	case resMigration:
		id := matched.BintrailID
		if matched.Host != host {
			if err := logChange(ctx, tx, id, "host", matched.Host, host, ""); err != nil {
				return "", fmt.Errorf("log host change: %w", err)
			}
		}
		if matched.Port != port {
			if err := logChange(ctx, tx, id, "port", fmt.Sprint(matched.Port), fmt.Sprint(port), ""); err != nil {
				return "", fmt.Errorf("log port change: %w", err)
			}
		}
		if matched.Username != username {
			if err := logChange(ctx, tx, id, "username", matched.Username, username, ""); err != nil {
				return "", fmt.Errorf("log username change: %w", err)
			}
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE bintrail_servers SET host = ?, port = ?, username = ?, updated_at = UTC_TIMESTAMP()
			 WHERE bintrail_id = ?`,
			host, port, username, id); err != nil {
			return "", fmt.Errorf("update server record: %w", err)
		}
		if err := setCluster(id, matched.ClusterUUID); err != nil {
			return "", err
		}
		return id, nil

	case resUUIDRegen:
		id := matched.BintrailID
		if err := logChange(ctx, tx, id, "server_uuid", matched.ServerUUID, serverUUID, sameClusterOf(matched, cluster, continues)); err != nil {
			return "", fmt.Errorf("log uuid change: %w", err)
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE bintrail_servers SET server_uuid = ?, updated_at = UTC_TIMESTAMP()
			 WHERE bintrail_id = ?`,
			serverUUID, id); err != nil {
			return "", fmt.Errorf("update server uuid: %w", err)
		}
		if err := setCluster(id, matched.ClusterUUID); err != nil {
			return "", err
		}
		return id, nil

	default: // resNew
		id := uuid.NewString()
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO bintrail_servers (bintrail_id, server_uuid, host, port, username)
			 VALUES (?, ?, ?, ?, ?)`,
			id, serverUUID, host, port, username); err != nil {
			return "", fmt.Errorf("register server: %w", err)
		}
		if err := setCluster(id, ""); err != nil {
			return "", err
		}
		return id, nil
	}
}

// DecommissionServer sets decommissioned_at on the given bintrail_id, excluding
// it from future identity resolution. The record and its archived data are preserved.
func DecommissionServer(ctx context.Context, db *sql.DB, bintrailID string) error {
	res, err := db.ExecContext(ctx,
		`UPDATE bintrail_servers SET decommissioned_at = UTC_TIMESTAMP()
		 WHERE bintrail_id = ? AND decommissioned_at IS NULL`,
		bintrailID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("bintrail_id %q not found or already decommissioned", bintrailID)
	}
	return nil
}

// mariadbIdentityNamespace is the fixed UUIDv5 namespace under which MariaDB
// server-identity anchors are synthesized. MariaDB has no @@server_uuid, so
// SyntheticServerUUID derives a stable, collision-resistant anchor from the
// source address instead (see that function). The namespace is an arbitrary
// constant — its only job is to keep these synthesized UUIDs in their own space,
// disjoint from any real MySQL @@server_uuid.
var mariadbIdentityNamespace = uuid.MustParse("d87207bb-1448-4136-b360-d029bbce63d4")

// SyntheticServerUUID returns a deterministic UUIDv5 identity anchor for a
// source that exposes no @@server_uuid (i.e. MariaDB). It is derived from the
// source's host:port so that:
//
//   - the same server resolves to the same anchor across restarts (stable
//     bintrail_id, stable archive prefix), and
//   - two different MariaDB servers — necessarily reachable at distinct
//     addresses — resolve to distinct anchors, so they auto-separate into
//     distinct bintrail_id=<uuid>/ Parquet prefixes instead of colliding.
//
// The anchor feeds ResolveServer exactly like a real @@server_uuid: it is the
// strong re-identification key, while the bintrail_id itself stays a fresh
// random UUID assigned on first contact. Deriving from the address means a
// server moved to a new host gets a new identity — an accepted MariaDB
// limitation (MySQL's @@server_uuid survives migration; MariaDB has no
// equivalent), not a correctness bug.
func SyntheticServerUUID(host string, port uint16) string {
	seed := fmt.Sprintf("mariadb|%s:%d", host, port)
	return uuid.NewSHA1(mariadbIdentityNamespace, []byte(seed)).String()
}

// DeriveServerID returns a deterministic uint32 server-id by hashing the
// source DSN's host:user:dbname triple. The same DSN always produces the same
// ID on every machine, which is its flaw as a replication identity: two
// installations capturing one source through the same connection derive the
// same id and displace each other in a loop. Capture uses
// installid.DeriveForInstall; this remains for callers with no index to tell
// installations apart, and as the value that falls back to.
//
// Returns an error when the DSN cannot be parsed — callers must handle this
// rather than silently substituting a non-deterministic value.
func DeriveServerID(dsn string) (uint32, error) {
	return DeriveServerIDSalted(dsn, "")
}

// DeriveServerIDSalted hashes the source triple and, when salt is not empty,
// the salt with it. An empty salt gives DeriveServerID's value exactly.
// internal/installid supplies the salt that tells installations apart.
func DeriveServerIDSalted(dsn, salt string) (uint32, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return 0, fmt.Errorf("parse DSN: %w", err)
	}
	seed := fmt.Sprintf("%s|%s|%s", cfg.Addr, cfg.User, cfg.DBName)
	if salt != "" {
		seed += "|" + salt
	}
	sum := sha256.Sum256([]byte(seed))
	raw := binary.BigEndian.Uint32(sum[:4])
	// Map into [100000000, 4294967294]: subtract floor from uint32 range, mod
	// into the resulting width, then add the floor back. Keeps the value high
	// enough that collisions with typical hand-picked replica server-ids are
	// unlikely.
	const floor = uint32(100000000)
	const width = uint32(4294967295 - floor) // 4194967295
	return (raw % width) + floor, nil
}
