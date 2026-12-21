//go:build integration

package console

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3586 against a real index: a capture restart behind a proxy in front of a
// Percona XtraDB Cluster lands on another node, and capture records a change
// of server (bintrail_server_changes). Before, the MySQL port's fresh mode
// then gave no table a tail for up to two hours. A tail read by id (#3497)
// compares no binary log positions, and every node of one cluster holds the
// history the snapshot was read from, so a move capture recorded with the
// cluster's id leaves it on. Any other change of server, and any tail read by
// position, still refuses.

const (
	clusterNodeA = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	clusterNodeB = "4f22ab58-71ca-11e1-9e33-c80aa9429563"
	clusterID    = "a1b2c3d4-0000-11ee-8000-000000000001"
)

// moved records, as capture does at a restart, that the source's address now
// answers with node B. cluster is the change row's cluster_uuid: "" writes
// NULL (not shown to be one cluster, or a row an older build wrote).
func (c *cutRig) moved(field, cluster string) {
	c.t.Helper()
	was, now := clusterNodeA, clusterNodeB
	if field != "server_uuid" {
		was, now = "node-1", "node-2"
	}
	testutil.MustExec(c.t, c.db, `INSERT INTO bintrail_server_changes (bintrail_id, field_changed, old_value, new_value, cluster_uuid)
		VALUES ('b1', ?, ?, ?, NULLIF(?, '-'))`, field, was, now, cluster)
}

func TestIntegrationTail_clusterNodeChange_3586(t *testing.T) {
	t.Run("a new user for the same server is no change of server", func(t *testing.T) {
		for _, byID := range []bool{true, false} {
			c := newCutRig(t, "binlog.000005", byID)
			c.moved("username", "-")
			c.set("1", "a", "binlog.000005", 300, c.at(1))
			if got := c.settled(); got != "1=a" {
				t.Fatalf("by id %v: the port reads %s, want 1=a", byID, got)
			}
		}
	})

	t.Run("a tail by id goes on across a restart that lands on another node of the cluster", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", true)
		c.set("1", "node1", "binlog.000005", 300, c.at(1))
		if got := c.settled(); got != "1=node1" {
			t.Fatalf("setup: %s", got)
		}
		c.moved("server_uuid", clusterID)
		c.set("1", "node2", "binlog.000002", 100, c.at(2))
		if got := c.settled(); got != "1=node2" {
			t.Fatalf("after the move the port reads %s, want 1=node2", got)
		}
	})

	t.Run("a tail by id is built after such a restart", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", true)
		c.moved("server_uuid", clusterID)
		c.set("1", "node2", "binlog.000002", 100, c.at(2))
		if got := c.settled(); got != "1=node2" {
			t.Fatalf("the port reads %s, want 1=node2", got)
		}
	})

	for name, move := range map[string]func(c *cutRig){
		"a change of server not shown to be one cluster": func(c *cutRig) { c.moved("server_uuid", "-") },
		"a row with an empty cluster id":                 func(c *cutRig) { c.moved("server_uuid", "") },
		"a change of host":                               func(c *cutRig) { c.moved("host", "-") },
		"a move within the cluster and a change to another server": func(c *cutRig) {
			c.moved("server_uuid", clusterID)
			c.moved("server_uuid", "-")
		},
	} {
		t.Run("refused after the tail was built: "+name, func(t *testing.T) {
			c := newCutRig(t, "binlog.000005", true)
			c.set("1", "a", "binlog.000005", 300, c.at(1))
			if got := c.settled(); got != "1=a" {
				t.Fatalf("setup: %s", got)
			}
			move(c)
			c.set("1", "b", "binlog.000005", 400, c.at(2))
			if got := c.settled(); !strings.Contains(got, "no tail: ") || !strings.Contains(got, "identity changed") {
				t.Fatalf("the port reads %s, want no tail: the server changed", got)
			}
		})
		t.Run("refused before a tail is built: "+name, func(t *testing.T) {
			c := newCutRig(t, "binlog.000005", true)
			move(c)
			c.set("1", "b", "binlog.000005", 400, c.at(2))
			if got := c.settled(); !strings.Contains(got, "no tail: ") || !strings.Contains(got, "identity changed") {
				t.Fatalf("the port reads %s, want no tail: the server changed", got)
			}
		})
	}

	t.Run("a tail read by position is refused across a move within the cluster, as before", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", false)
		c.set("1", "a", "binlog.000005", 300, c.at(1))
		if got := c.settled(); got != "1=a" {
			t.Fatalf("setup: %s", got)
		}
		c.moved("server_uuid", clusterID)
		c.set("1", "b", "binlog.000005", 400, c.at(2))
		if got := c.settled(); !strings.Contains(got, "no tail: ") || !strings.Contains(got, "identity changed") {
			t.Fatalf("the port reads %s, want no tail: the server changed", got)
		}
		d := newCutRig(t, "binlog.000005", false)
		d.moved("server_uuid", clusterID)
		d.set("1", "b", "binlog.000005", 400, d.at(2))
		if got := d.settled(); !strings.Contains(got, "no tail: ") || !strings.Contains(got, "identity changed") {
			t.Fatalf("before a tail is built the port reads %s, want no tail: the server changed", got)
		}
	})

	t.Run("a move within the cluster with a loss in capture is refused for the loss", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", true)
		c.set("1", "a", "binlog.000005", 300, c.at(1))
		if got := c.settled(); got != "1=a" {
			t.Fatalf("setup: %s", got)
		}
		c.moved("server_uuid", clusterID)
		testutil.MustExec(t, c.db, "UPDATE stream_state SET gap_lost_at = UTC_TIMESTAMP() WHERE id = 1")
		defer testutil.MustExec(t, c.db, "UPDATE stream_state SET gap_lost_at = NULL WHERE id = 1")
		c.set("1", "b", "binlog.000002", 100, c.at(2))
		if got := c.settled(); !strings.Contains(got, "no tail: ") || !strings.Contains(got, "lost events") {
			t.Fatalf("the port reads %s, want no tail: capture lost events", got)
		}
	})

	t.Run("an index whose table predates the column: every change of server refuses, with no error", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", true)
		c.set("1", "a", "binlog.000005", 300, c.at(1))
		if got := c.settled(); got != "1=a" {
			t.Fatalf("setup: %s", got)
		}
		testutil.MustExec(t, c.db, `ALTER TABLE bintrail_server_changes DROP COLUMN cluster_uuid`)
		testutil.MustExec(t, c.db, `INSERT INTO bintrail_server_changes (bintrail_id, field_changed, old_value, new_value) VALUES ('b1', 'server_uuid', ?, ?)`, clusterNodeA, clusterNodeB)
		c.set("1", "b", "binlog.000002", 100, c.at(2))
		if got := c.settled(); !strings.Contains(got, "no tail: ") || !strings.Contains(got, "identity changed") {
			t.Fatalf("the port reads %s, want no tail: the server changed", got)
		}
		d := newCutRig(t, "binlog.000005", true)
		testutil.MustExec(t, d.db, `ALTER TABLE bintrail_server_changes DROP COLUMN cluster_uuid`)
		testutil.MustExec(t, d.db, `INSERT INTO bintrail_server_changes (bintrail_id, field_changed, old_value, new_value) VALUES ('b1', 'server_uuid', ?, ?)`, clusterNodeA, clusterNodeB)
		if got := d.settled(); !strings.Contains(got, "no tail: ") || !strings.Contains(got, "identity changed") {
			t.Fatalf("before a tail is built the port reads %s, want no tail: the server changed", got)
		}
	})
}

// The port's other answer, "the copy is unchanged since its snapshot"
// (copyUnchanged), agrees with the tails: for a table cut by id a move within
// the cluster is not a change of server, so the copy is not sent to MySQL
// where a tail would answer; for a table cut by position, or a statement
// over one, it still is.
func TestIntegrationCopyUnchanged_clusterNodeChange_3586(t *testing.T) {
	t.Run("cut by id: a move within the cluster keeps it unchanged, another server refuses", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", true)
		c.wantUnchanged(c.tbl)
		c.moved("server_uuid", clusterID)
		c.wantUnchanged(c.tbl)
		c.moved("server_uuid", "-")
		c.wantNot("identity changed", c.tbl)
	})
	t.Run("cut by position: a move within the cluster refuses, as before", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", false)
		c.wantUnchanged(c.tbl)
		c.moved("server_uuid", clusterID)
		c.wantNot("identity changed", c.tbl)
	})
	t.Run("a statement over a table cut by id and one cut by position refuses", func(t *testing.T) {
		c := newCutRig(t, "binlog.000005", true)
		other := c.table(nil)
		c.wantUnchanged(c.tbl, other)
		c.moved("server_uuid", clusterID)
		c.wantUnchanged(c.tbl)
		c.wantNot("identity changed", c.tbl, other)
	})
}
