package byos

import (
	"context"
	"database/sql"
	"log/slog"
	"strings"

	"github.com/dbtrail/dbtrail/internal/serverid"
)

// LoadClusterUUID is the Galera cluster the source is a node of
// (wsrep_cluster_state_uuid), or "" when it is not one, or not one that can
// vouch for it right now (#3586). Every node of one cluster reports the same
// id; a cluster bootstrapped anew from other data gets another. Percona
// XtraDB Cluster and MariaDB Galera report it the same way; a server without
// Galera has none of these status variables.
//
// serverUUID is the server_uuid the identity was read with: the status is
// read on one connection together with that server's @@server_uuid, and a
// connection that reached another server (behind a proxy, another node) is
// "". Only a node that is ready (wsrep_ready ON) and in the Primary
// component counts: a node cut off from the rest of the cluster may hold a
// history the cluster did not keep. Anything this cannot read is "":
// capture goes on, and readers treat a change of server as they always did.
func LoadClusterUUID(ctx context.Context, sourceDB *sql.DB, serverUUID string) string {
	status, err := readClusterStatus(ctx, sourceDB)
	if err != nil {
		slog.Debug("could not read the source's Galera cluster status; a change of node is counted as a change of server", "error", err)
		return ""
	}
	if !strings.EqualFold(strings.TrimSpace(status["@@server_uuid"]), strings.TrimSpace(serverUUID)) {
		return ""
	}
	return clusterUUIDFromStatus(status)
}

// readClusterStatus reads the source's server_uuid (under "@@server_uuid")
// and its Galera status variables (by lowercase name) on one connection.
func readClusterStatus(ctx context.Context, sourceDB *sql.DB) (map[string]string, error) {
	conn, err := sourceDB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	status := map[string]string{}
	var u string
	if err := conn.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&u); err != nil {
		return nil, err
	}
	status["@@server_uuid"] = u
	rows, err := conn.QueryContext(ctx,
		"SHOW GLOBAL STATUS WHERE Variable_name IN ('wsrep_cluster_state_uuid', 'wsrep_cluster_status', 'wsrep_ready')")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return nil, err
		}
		status[strings.ToLower(strings.TrimSpace(name))] = value
	}
	return status, rows.Err()
}

// clusterUUIDFromStatus is LoadClusterUUID's rule over the status variables,
// keyed by lowercase name.
func clusterUUIDFromStatus(status map[string]string) string {
	if !strings.EqualFold(strings.TrimSpace(status["wsrep_ready"]), "ON") ||
		!strings.EqualFold(strings.TrimSpace(status["wsrep_cluster_status"]), "Primary") {
		return ""
	}
	return serverid.NormalizeClusterUUID(status["wsrep_cluster_state_uuid"])
}
