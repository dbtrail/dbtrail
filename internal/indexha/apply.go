package indexha

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"
)

// apply makes one change to one server, on a session that holds the keeper
// lock there for as long as the change takes. A server another keeper is
// changing is left alone: the next look decides again.
func (k *Keeper) apply(ctx context.Context, act action, st [2]serverState) error {
	t := act.target
	conn, err := k.dbs[t].Conn(ctx)
	if err != nil {
		return err
	}
	// A session that ran CLONE is gone with the server; closing it is then
	// an error nobody needs.
	defer conn.Close()
	short, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var got sql.NullInt64
	if err := conn.QueryRowContext(short, "SELECT GET_LOCK(?, 0)", keeperLock).Scan(&got); err != nil {
		return err
	}
	if got.Int64 != 1 {
		return nil
	}
	defer func() {
		rel, c := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer c()
		_, _ = conn.ExecContext(rel, "SELECT RELEASE_LOCK(?)", keeperLock)
	}()

	switch act.kind {
	case actBootstrap:
		return k.bootstrap(short, conn)
	case actOpen:
		return execAll(short, conn, "SET GLOBAL super_read_only = OFF", "SET GLOBAL read_only = OFF")
	case actPromote:
		return k.promote(ctx, conn)
	case actAttach:
		return k.attach(ctx, conn, st[t], st[1-t])
	}
	return nil
}

func execAll(ctx context.Context, conn *sql.Conn, stmts ...string) error {
	for _, q := range stmts {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

func (k *Keeper) bootstrap(ctx context.Context, conn *sql.Conn) error {
	return execAll(ctx, conn,
		"SET GLOBAL super_read_only = OFF",
		"SET GLOBAL read_only = OFF",
		"CREATE DATABASE IF NOT EXISTS dbtrail_ha",
		`CREATE TABLE IF NOT EXISTS dbtrail_ha.role (
			id TINYINT NOT NULL PRIMARY KEY,
			generation BIGINT UNSIGNED NOT NULL,
			primary_uuid CHAR(36) NOT NULL,
			changed_at DATETIME NOT NULL,
			CONSTRAINT role_one_row CHECK (id = 1)
		) ENGINE=InnoDB`,
		"INSERT IGNORE INTO dbtrail_ha.role (id, generation, primary_uuid, changed_at) VALUES (1, 1, @@server_uuid, UTC_TIMESTAMP())",
	)
}

// promote makes the replica the writable server. What it received from the
// old one and has not applied yet is applied first: capture's position and
// the changes it stands for are written in one transaction, so whatever
// point the replica stops at, capture goes on from there with no change
// lost and none twice.
func (k *Keeper) promote(ctx context.Context, conn *sql.Conn) error {
	short, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var uuid, primary string
	err := conn.QueryRowContext(short, "SELECT @@server_uuid, primary_uuid FROM dbtrail_ha.role WHERE id = 1").Scan(&uuid, &primary)
	if err != nil {
		return err
	}
	if uuid == primary {
		return nil // another keeper did it
	}
	if _, err := conn.ExecContext(short, "STOP REPLICA IO_THREAD"); err != nil {
		return err
	}
	var received sql.NullString
	err = conn.QueryRowContext(short, "SELECT received_transaction_set FROM performance_schema.replication_connection_status WHERE channel_name = ''").Scan(&received)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if received.String != "" {
		// For as long as the applier runs. One that stopped on an error
		// will not get further: the pair goes on from where it is.
		for {
			var timedOut sql.NullInt64
			wait, c := context.WithTimeout(ctx, 20*time.Second)
			err := conn.QueryRowContext(wait, "SELECT WAIT_FOR_EXECUTED_GTID_SET(?, 5)", received.String).Scan(&timedOut)
			c()
			if err != nil {
				return err
			}
			if timedOut.Valid && timedOut.Int64 == 0 {
				break
			}
			var applier string
			if err := conn.QueryRowContext(short, "SELECT service_state FROM performance_schema.replication_applier_status WHERE channel_name = ''").Scan(&applier); err != nil {
				return err
			}
			if applier != "ON" {
				k.log.Warn("history store pair: the replica takes over without all it had received: its applier is stopped")
				break
			}
		}
	}
	return execAll(short, conn,
		"STOP REPLICA",
		"RESET REPLICA ALL",
		"SET GLOBAL super_read_only = OFF",
		"SET GLOBAL read_only = OFF",
		"UPDATE dbtrail_ha.role SET generation = generation + 1, primary_uuid = @@server_uuid, changed_at = UTC_TIMESTAMP() WHERE id = 1",
	)
}

// attach makes r the replica of p. When everything r holds is also in p
// (and p still has the changes r lacks), replication is enough. Otherwise r
// is replaced by a copy of p (CLONE), and replication starts at the next
// look, once the server is back.
func (k *Keeper) attach(ctx context.Context, conn *sql.Conn, r, p serverState) error {
	short, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if !r.ReadOnly {
		if _, err := conn.ExecContext(short, "SET GLOBAL super_read_only = ON"); err != nil {
			return err
		}
	}
	host, port, err := net.SplitHostPort(p.Addr)
	if err != nil {
		return err
	}
	sameSource := r.SourceHost == host && fmt.Sprint(r.SourcePort) == port
	if sameSource && !r.NeedsReseed {
		// Stopped, with nothing wrong: started again. And after a restart
		// of the server, the short wait for a silent source is set again,
		// which the connection takes up when it is made anew.
		if r.NetTimeout != replicaNetTimeout {
			if err := execAll(short, conn, fmt.Sprintf("SET GLOBAL replica_net_timeout = %d", replicaNetTimeout), "STOP REPLICA IO_THREAD"); err != nil {
				return err
			}
		}
		return execAll(short, conn, "START REPLICA")
	}
	subset := false
	if !r.NeedsReseed {
		// Asked of the replica: both sets are text, and p's purged set is
		// read from p.
		var purged string
		pi := 0
		if k.cfg.Servers[1] == p.Addr {
			pi = 1
		}
		if err := k.dbs[pi].QueryRowContext(short, "SELECT @@global.gtid_purged").Scan(&purged); err != nil {
			return err
		}
		var inP, notPurged bool
		if err := conn.QueryRowContext(short, "SELECT GTID_SUBSET(?, ?), GTID_SUBSET(?, ?)", r.Executed, p.Executed, purged, r.Executed).Scan(&inP, &notPurged); err != nil {
			return err
		}
		subset = inP && notPurged
	}
	if subset {
		return execAll(short, conn,
			"STOP REPLICA",
			fmt.Sprintf("SET GLOBAL replica_net_timeout = %d", replicaNetTimeout),
			fmt.Sprintf("CHANGE REPLICATION SOURCE TO SOURCE_HOST = %s, SOURCE_PORT = %s, SOURCE_USER = %s, SOURCE_PASSWORD = %s, "+
				"SOURCE_AUTO_POSITION = 1, GET_SOURCE_PUBLIC_KEY = 1, SOURCE_CONNECT_RETRY = 2, SOURCE_RETRY_COUNT = 1000000, SOURCE_HEARTBEAT_PERIOD = 2",
				quote(host), port, quote(k.user), quote(k.password)),
			"START REPLICA",
		)
	}
	if !r.HasRole && r.HasData {
		return errors.New("this server holds data that was never the pair's; it is not copied over")
	}
	k.log.Warn("history store pair: copying the writable server onto the other one; that server restarts when the copy ends", "from", p.Addr, "onto", r.Addr)
	pi := 0
	if k.cfg.Servers[1] == p.Addr {
		pi = 1
	}
	if err := ensureClonePlugin(short, k.dbs[pi]); err != nil {
		return fmt.Errorf("the copy plugin on %s: %w", p.Addr, err)
	}
	// CLONE, and installing its plugin, are refused on a read-only server.
	// Whatever is written in between is replaced with the rest.
	if err := execAll(short, conn, "STOP REPLICA", "RESET REPLICA ALL", "SET GLOBAL super_read_only = OFF"); err != nil {
		return err
	}
	if err := ensureClonePlugin(short, conn); err != nil {
		return fmt.Errorf("the copy plugin on %s: %w", r.Addr, err)
	}
	if _, err := conn.ExecContext(short, "SET GLOBAL clone_valid_donor_list = "+quote(p.Addr)); err != nil {
		return err
	}
	// As long as the copy takes: no deadline but the process's own.
	_, err = conn.ExecContext(ctx, fmt.Sprintf("CLONE INSTANCE FROM %s@%s:%s IDENTIFIED BY %s", quote(k.user), quote(host), port, quote(k.password)))
	// 3707: the copy is in place and the server stopped for what runs it to
	// start it again. A connection that broke at that moment is the same.
	if err == nil || isMySQLErr(err, 3707) || isConnLost(err) {
		return nil
	}
	// Left read-only, as it was found.
	fence, c := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer c()
	_, _ = conn.ExecContext(fence, "SET GLOBAL super_read_only = ON")
	return fmt.Errorf("the copy from %s: %w", p.Addr, err)
}

type execQuerier interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func ensureClonePlugin(ctx context.Context, q execQuerier) error {
	var active bool
	if err := q.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM information_schema.plugins WHERE plugin_name = 'clone' AND plugin_status = 'ACTIVE')").Scan(&active); err != nil {
		return err
	}
	if active {
		return nil
	}
	if _, err := q.ExecContext(ctx, "INSTALL PLUGIN clone SONAME 'mysql_clone.so'"); err != nil && !isMySQLErr(err, 1125, 1968) {
		return err
	}
	return nil
}

func isConnLost(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "invalid connection") || strings.Contains(s, "bad connection") ||
		strings.Contains(s, "EOF") || strings.Contains(s, "connection reset") || strings.Contains(s, "broken pipe") ||
		isMySQLErr(err, 2013, 1053)
}

// quote writes a string literal for the statements that take no
// placeholders (CHANGE REPLICATION SOURCE, CLONE, SET GLOBAL).
func quote(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `'`, `\'`, "\x00", `\0`, "\n", `\n`, "\r", `\r`, "\x1a", `\Z`)
	return "'" + r.Replace(s) + "'"
}
