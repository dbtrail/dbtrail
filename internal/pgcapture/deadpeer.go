package pgcapture

import (
	"context"
	"net"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// deadPeerAfter is how long the replication connection may go with nothing
// answered by the other end's kernel before it is closed. Added to the
// longest the capture goes without writing (StandbyInterval, 20 s with
// PostgreSQL's default wal_sender_timeout), a source that went away without
// closing the connection is noticed in about a minute. Without it Linux keeps
// resending what the capture wrote for about 16 minutes (tcp_retries2), and
// the capture shows as running all along. A variable so a test need not wait.
//
// The question is asked of the other end's kernel and never of PostgreSQL: a
// server that is quiet, or that takes long to decode a large transaction,
// acknowledges what it receives all the same, whatever its wal_sender_timeout.
// What it cannot see is a process that hangs on a host that answers, and a
// proxy in between that stays up after the server behind it went away.
var deadPeerAfter = 40 * time.Second

// watchDeadPeer makes cfg's connections notice a peer that stopped answering:
// keepalive probes on a connection with nothing in flight, and a limit on how
// long written data may go unacknowledged on one that has (Linux only).
func watchDeadPeer(cfg *pgconn.Config) {
	d := &net.Dialer{
		// What pgconn's own dialer does with connect_timeout.
		Timeout: cfg.ConnectTimeout,
		KeepAliveConfig: net.KeepAliveConfig{
			Enable:   true,
			Idle:     deadPeerAfter / 2,
			Interval: deadPeerAfter / 4,
			Count:    2,
		},
		Control: limitUnacknowledged(deadPeerAfter),
	}
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return d.DialContext(ctx, network, addr)
	}
}
