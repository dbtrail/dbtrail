package doctor

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// galeraGTIDCheckName is the doctor line for a source that is a node of a
// Galera cluster (Percona XtraDB Cluster) (#3586).
const galeraGTIDCheckName = "Cluster node GTIDs (capture moving between nodes)"

// checkGaleraGTID says, for a source that is a node of a Galera cluster,
// whether its GTIDs are on. Capture follows such a cluster from node to node
// by GTID; with GTIDs off, a capture restart that lands on another node
// (behind HAProxy, a pod restart) stops the MySQL port's fresh mode until the
// next full read. A warning, never a refusal: capture works either way.
// ok is false for a source that is not a cluster node, or one this cannot
// read (MariaDB has no gtid_mode): no line at all, so nothing changes for
// every other source.
func checkGaleraGTID(ctx context.Context, db *sql.DB) (c CheckResult, ok bool) {
	var name, cluster string
	if err := db.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE 'wsrep_cluster_state_uuid'").Scan(&name, &cluster); err != nil ||
		strings.TrimSpace(cluster) == "" {
		return CheckResult{}, false
	}
	var gtidMode, consistency string
	if err := db.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_mode, @@GLOBAL.enforce_gtid_consistency").Scan(&gtidMode, &consistency); err != nil {
		return CheckResult{}, false
	}
	gtidMode, consistency = strings.TrimSpace(gtidMode), strings.TrimSpace(consistency)
	if strings.EqualFold(gtidMode, "ON") && strings.EqualFold(consistency, "ON") {
		return CheckResult{Name: galeraGTIDCheckName, Status: StatusPass, Detail: "node of a Galera cluster with gtid_mode=ON"}, true
	}
	return CheckResult{
		Name:   galeraGTIDCheckName,
		Status: StatusWarn,
		Detail: fmt.Sprintf("this source is a node of a Galera cluster with gtid_mode=%s and enforce_gtid_consistency=%s. "+
			"DBTrail needs both ON on every node for capture to move between nodes: with GTIDs off, a capture restart that "+
			"lands on another node stops the MySQL port's fresh mode until the next full read", gtidMode, consistency),
		Remediation: "Turn GTIDs on, on every node, one step at a time:\n\n" +
			"  SET PERSIST enforce_gtid_consistency = ON;\n" +
			"  SET PERSIST gtid_mode = OFF_PERMISSIVE;\n" +
			"  SET PERSIST gtid_mode = ON_PERMISSIVE;\n" +
			"  SET PERSIST gtid_mode = ON;\n\n" +
			"Run each step on all nodes before the next one.",
	}, true
}
