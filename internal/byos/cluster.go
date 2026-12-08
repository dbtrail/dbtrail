package byos

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"

	"github.com/dbtrail/dbtrail/internal/serverid"
)

// ClusterCheck is what capture learned, at the start of a run, about the
// Galera cluster the source is a node of (#3586).
type ClusterCheck struct {
	// UUID is the cluster (wsrep_cluster_state_uuid) the source is a node
	// of, kept on the server's record; "" when it is not one, or not one
	// that can vouch for it (GTIDs off, not ready, not in the Primary
	// component).
	UUID string
	// Continues says capture can go on reading this node where it stopped:
	// capture follows GTIDs (stream_state.mode 'gtid') and this node's
	// @@gtid_executed contains every transaction capture already recorded
	// (stream_state.gtid_set). Only then is a change of server to this node
	// recorded as a move within the cluster.
	Continues bool
	// Off, when not "", says why a node of a cluster does not get the
	// improvement: logged once per start, so an operator can tell why fresh
	// mode still stops after a restart on another node.
	Off string
}

// captureCheckpoint is capture's saved mode and GTID set, as stream_state
// holds them (mode "" when there is no checkpoint yet).
type captureCheckpoint struct {
	mode, gtidSet string
}

// loadCaptureCheckpoint reads capture's saved mode and GTID set from the
// index. No row (no run yet) or an index that cannot say gives the zero
// value, which makes no change of server a move within a cluster.
func loadCaptureCheckpoint(ctx context.Context, indexDB *sql.DB) captureCheckpoint {
	var c captureCheckpoint
	err := indexDB.QueryRowContext(ctx, `SELECT COALESCE(mode, ''), COALESCE(gtid_set, '') FROM stream_state WHERE id = 1`).Scan(&c.mode, &c.gtidSet)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			slog.Info("could not read capture's checkpoint; a change of node behind this address is counted as a change of server", "error", err)
		}
		return captureCheckpoint{}
	}
	return c
}

// LoadClusterCheck reads, on ONE connection to the source, its server_uuid,
// gtid_mode, Galera status and, when capture saved a GTID set, whether the
// node's @@gtid_executed contains it. serverUUID is the server_uuid the
// identity was read with: a connection that reached another server (behind a
// proxy, another node) gets nothing. saved is capture's checkpoint.
//
// Every node of one cluster reports the same wsrep_cluster_state_uuid, and
// a cluster bootstrapped again keeps it, even from a node that was behind:
// such a node lacks transactions capture already recorded, and with PXC's
// GTIDs, which carry the cluster's id, its new transactions reuse their
// numbers. The containment check is what refuses that node. MariaDB has no
// @@server_uuid and gets nothing here (nor needs it: its identity is the
// address, and a move between nodes behind one records no change).
func LoadClusterCheck(ctx context.Context, sourceDB *sql.DB, serverUUID string, saved captureCheckpoint) ClusterCheck {
	status, err := readClusterStatus(ctx, sourceDB, saved.gtidSet)
	if err != nil {
		return ClusterCheck{Off: "the source's Galera cluster status could not be read (" + err.Error() + "), so a change of node is counted as a change of server"}
	}
	if !strings.EqualFold(strings.TrimSpace(status["@@server_uuid"]), strings.TrimSpace(serverUUID)) {
		return ClusterCheck{Off: "the connection that read the cluster status reached another server than the one identified, so a change of node is counted as a change of server"}
	}
	return clusterCheckFrom(status, saved)
}

// readClusterStatus reads the source's server_uuid and gtid_mode (under
// "@@server_uuid" and "gtid_mode"), its Galera status variables (by
// lowercase name) and, when saved is not "", GTID_SUBSET(saved,
// @@gtid_executed) (under "gtid_subset": "1", "0", or "error: ..."), all on
// one connection.
func readClusterStatus(ctx context.Context, sourceDB *sql.DB, saved string) (map[string]string, error) {
	conn, err := sourceDB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	status := map[string]string{}
	var u, gtidMode string
	if err := conn.QueryRowContext(ctx, "SELECT @@server_uuid, @@GLOBAL.gtid_mode").Scan(&u, &gtidMode); err != nil {
		return nil, err
	}
	status["@@server_uuid"], status["gtid_mode"] = u, gtidMode
	rows, err := conn.QueryContext(ctx,
		"SHOW GLOBAL STATUS WHERE Variable_name IN ('wsrep_cluster_state_uuid', 'wsrep_cluster_status', 'wsrep_ready')")
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			rows.Close()
			return nil, err
		}
		status[strings.ToLower(strings.TrimSpace(name))] = value
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if strings.TrimSpace(saved) != "" && status["wsrep_cluster_state_uuid"] != "" {
		var sub sql.NullInt64
		if err := conn.QueryRowContext(ctx, "SELECT GTID_SUBSET(?, @@GLOBAL.gtid_executed)", saved).Scan(&sub); err != nil {
			status["gtid_subset"] = "error: " + err.Error()
		} else if sub.Valid && sub.Int64 == 1 {
			status["gtid_subset"] = "1"
		} else {
			status["gtid_subset"] = "0"
		}
	}
	return status, nil
}

// clusterCheckFrom is LoadClusterCheck's rule over what was read.
//
// A node counts as one of its cluster only with GTIDs on (gtid_mode ON),
// ready (wsrep_ready ON) and in the Primary component: a node cut off from
// the rest may hold a history the cluster did not keep, and by file and
// position a restart on another node is a restart on another binary log.
// Capture continues on it only when capture follows GTIDs and the node holds
// every transaction capture already recorded.
func clusterCheckFrom(status map[string]string, saved captureCheckpoint) ClusterCheck {
	id := serverid.NormalizeClusterUUID(status["wsrep_cluster_state_uuid"])
	if id == "" {
		return ClusterCheck{} // not a node of a cluster: nothing to say
	}
	if mode := strings.TrimSpace(status["gtid_mode"]); !strings.EqualFold(mode, "ON") {
		return ClusterCheck{Off: "this source is a node of a Galera cluster with gtid_mode=" + mode +
			"; DBTrail needs gtid_mode=ON (and enforce_gtid_consistency=ON) on every node for capture to move between nodes " +
			"without stopping fresh mode, so a capture restart on another node stops it until the next full read"}
	}
	if !strings.EqualFold(strings.TrimSpace(status["wsrep_ready"]), "ON") ||
		!strings.EqualFold(strings.TrimSpace(status["wsrep_cluster_status"]), "Primary") {
		return ClusterCheck{Off: "this node of a Galera cluster is not ready or not in the Primary component, so a change of node to it is counted as a change of server"}
	}
	c := ClusterCheck{UUID: id}
	switch {
	case saved.mode == "":
		// No checkpoint: capture has read nothing yet, there is no node to
		// move from.
	case saved.mode != "gtid":
		c.Off = "capture follows binary log positions here (mode " + saved.mode + "), not GTIDs, so a change of node is counted as a change of server"
	case strings.TrimSpace(saved.gtidSet) == "":
		// GTID mode with nothing recorded yet: nothing to move from.
	case status["gtid_subset"] == "1":
		c.Continues = true
	case status["gtid_subset"] == "0":
		c.Off = "this node does not hold every transaction capture already recorded (its @@gtid_executed lacks part of capture's GTID set: " +
			"a node that was behind, or a cluster bootstrapped again from one), so a change of node to it is counted as a change of server"
	default:
		c.Off = "whether this node holds every transaction capture already recorded could not be read (" + status["gtid_subset"] +
			"), so a change of node to it is counted as a change of server"
	}
	return c
}
