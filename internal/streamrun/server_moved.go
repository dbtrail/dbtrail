package streamrun

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
)

// The replication client reconnects by itself when the connection drops, and
// behind a proxy or a cluster address (Percona XtraDB Cluster behind HAProxy
// or ProxySQL, a promoted replica, an Aurora writer endpoint) the new
// connection can reach another server than the one the run started on
// (#3497). In GTID mode it streams on from there without a gap and without a
// duplicate, but every binlog coordinate it records from then on is the new
// server's, numbered apart from the old one's: a later refresh, which reads
// the changes after a snapshot by binlog position, then drops changes, and
// says it ended well. Each server numbers its own files, so the changes of
// the other server sort above or below the snapshot's position by accident.
//
// Nothing ever recorded it: the server's identity was read once, when the run
// started. So every replication connection now reads, before it asks for the
// stream, which server it reached (serverWatch.option), and a run whose
// connection reached another server stops before a single event of that
// connection is emitted (serverWatch.check, asked by the parser at the
// connection's first event). One restarts it at once; the new run reads the
// server again, which records the change in bintrail_server_changes
// (serverid.ResolveServer), and every check that reads that record (the
// refresh, the read router's "unchanged" and tail checks) refuses the
// positions on either side of it. The cost on a source that stays on one
// server: one SELECT per replication connection.

// ErrSourceServerChanged marks a SourceServerChangedError, for errors.Is.
var ErrSourceServerChanged = errors.New("capture's replication connection reached another server than the one it started on")

// SourceServerChangedError: a replication connection of this run reached
// another server than the run started on (From and To are their identities,
// see sourceIdentity). One restarts the run on it.
type SourceServerChangedError struct{ From, To string }

func (e *SourceServerChangedError) Error() string {
	return fmt.Sprintf("capture's replication connection reached another server (%s) than the one this run started on (%s): "+
		"its binary log is numbered apart, so capture starts again to record the change", e.To, e.From)
}

func (e *SourceServerChangedError) Is(target error) bool { return target == ErrSourceServerChanged }

// valueReader runs query and returns column col of its first row; found is
// false when the query returned no row.
type valueReader func(query string, col int) (val string, found bool, err error)

// connIdentity is sourceIdentity read through one connection: the server that
// connection reached. The same rules: @@server_uuid on MySQL, server_id:<n>
// on MariaDB, "" on a MariaDB Galera node (no identity that tells its nodes
// apart).
func connIdentity(read valueReader, flavor string) (string, error) {
	if flavor == gomysql.MariaDBFlavor {
		id, _, err := read("SELECT @@server_id", 0)
		if err != nil {
			return "", fmt.Errorf("query @@server_id: %w", err)
		}
		wsrep, found, err := read("SHOW GLOBAL VARIABLES LIKE 'wsrep_on'", 1)
		if err != nil {
			return "", fmt.Errorf("query wsrep_on: %w", err)
		}
		if found && strings.EqualFold(strings.TrimSpace(wsrep), "ON") {
			return "", nil
		}
		return "server_id:" + strings.TrimSpace(id), nil
	}
	u, _, err := read("SELECT @@server_uuid", 0)
	if err != nil {
		return "", fmt.Errorf("query @@server_uuid: %w", err)
	}
	return strings.ToLower(strings.TrimSpace(u)), nil
}

// connReader is a valueReader over a replication client connection.
func connReader(c *client.Conn) valueReader {
	return func(query string, col int) (string, bool, error) {
		r, err := c.Execute(query)
		if err != nil {
			return "", false, err
		}
		if r == nil || r.Resultset == nil || r.RowNumber() == 0 {
			return "", false, nil
		}
		v, err := r.GetString(0, col)
		return v, err == nil, err
	}
}

// serverWatch compares the server every replication connection of a run
// reaches with the one the run started on (want, its sourceIdentity).
type serverWatch struct {
	want   string
	flavor string
	mu     sync.Mutex
	// other is the identity of a connection that reached another server.
	// Kept once set: that connection may have been cut before its first event
	// and the next one reach the first server again, and stopping then costs
	// a restart, while letting events of the other server through costs rows.
	other string
}

func newServerWatch(want, flavor string) *serverWatch {
	return &serverWatch{want: want, flavor: flavor}
}

// runServerWatch builds a run's watch; a test replaces it to make the run
// expect another server than the one it reaches.
var runServerWatch = newServerWatch

// option is BinlogSyncerConfig.Option: it runs on every replication
// connection, the first and each reconnect, before the stream is asked for.
// A failed read is returned, which fails this connection attempt: the client
// tries again (a reconnect) or StartSync fails (the first). A different
// server is NOT returned as an error: the client would retry it forever.
// check reports it instead.
func (w *serverWatch) option(c *client.Conn) error {
	return w.observe(connReader(c))
}

func (w *serverWatch) observe(read valueReader) error {
	if w == nil || w.want == "" {
		return nil
	}
	got, err := connIdentity(read, w.flavor)
	if err != nil {
		return fmt.Errorf("read which server this replication connection reached: %w", err)
	}
	if got == "" || got == w.want {
		return nil
	}
	w.mu.Lock()
	if w.other == "" {
		w.other = got
	}
	w.mu.Unlock()
	slog.Warn("capture's replication connection reached another server than the one this run started on; "+
		"capture stops before reading from it and starts again", "started_on", w.want, "reached", got)
	return nil
}

// check is the parser's connection check (StreamParser.SetConnectionCheck).
func (w *serverWatch) check() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.other == "" {
		return nil
	}
	return &SourceServerChangedError{From: w.want, To: w.other}
}
