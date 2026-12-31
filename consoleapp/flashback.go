package consoleapp

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	// The port resolves SET time_zone names (#2035). Embedded here, in the
	// package every console binary is built from, so a host with no zoneinfo
	// (a slim container image) still knows the zones; not in internal/shim,
	// which the core CLI links too and which never resolves one there.
	_ "time/tzdata"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/observe"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/shim"
)

// This file is the MySQL-protocol serving layer for the embedded time-travel
// port (issue #996). It lives in the binary — NOT in internal/console — because
// it links go-mysql and internal/shim, which the read-layer guard (#528,
// TestReadLayerDoesNotLinkGoMySQL) bars from internal/console. It consumes the
// go-mysql-free seam console.Server exposes (Token, ResolveFlashback).

// flashbackConfig tunes the embedded time-travel port. The zero value is the
// production default: strict (a coverage gap / archive-fetch failure aborts the
// client's query), a 5-minute per-query deadline, and at most 4 concurrent
// full-table reconstructions.
type flashbackConfig struct {
	// AllowGaps mirrors shim.Config.AllowGaps: false (default) fails a query
	// loudly on a coverage gap / archive failure; true downgrades to a
	// server-side warning and returns partial rows.
	AllowGaps bool
	// QueryTimeout bounds each statement of the port end-to-end, a wait for
	// a worker of the copy aside (the line holds this clock while a
	// statement waits in it, internal/stmtclock). It must never be 0:
	// withDefaults substitutes the 5-minute default when this is 0.
	QueryTimeout time.Duration
	// MaxFullTable caps concurrent full-table reconstructions across every
	// connection of this port (0 → 4, the standalone default): a shared gate,
	// exactly like the standalone shim's --max-fulltable-queries.
	MaxFullTable int
	// AuthMethod selects the MySQL auth plugin the port advertises. Empty
	// (default) keeps mysql_native_password; see shim.NewMySQLServer for values.
	AuthMethod string
	// RouteMaxCopyAge turns read routing on (#2038): with a non-zero value,
	// a connection to a server that has a source DSN forwards every
	// statement to that MySQL except SELECTs whose EXPLAIN says they are
	// expensive, which run on the copy when the copy's snapshot is at most
	// this old, or when the tables they read are unchanged since their
	// snapshot (#2085). Zero (default) = the port serves the copy only, as
	// before.
	RouteMaxCopyAge time.Duration
	// RoutePolicy is the threshold EXPLAIN is read against. The zero value
	// never routes to the copy; watch passes readrouter.DefaultPolicy()
	// adjusted by its flags.
	RoutePolicy readrouter.Policy
	// RouteReadOnly makes the routed port read-only (#2079): the handler
	// refuses every statement that is not a read before the source sees it.
	RouteReadOnly bool
	// RouteAnyCopyAge turns read routing on with no maximum copy age, and
	// RouteBusyRefuses answers error 1040 when the copy has no slot instead
	// of forwarding (#2084, shim.RouterConfig). The router command sets
	// both; the port inside watch sets neither.
	RouteAnyCopyAge  bool
	RouteBusyRefuses bool
	// RouteSwitch, when set, is asked as each connection is made whether
	// read routing is on (#2341): the switch saved in the web interface.
	// False: that connection is not routed and the copy answers it alone,
	// whatever the fields above say. Unset, they decide.
	RouteSwitch func() bool
	// FailedBindFailsPing: a connection whose server could not be bound (no
	// such server) answers a PING with that failure, as it answers every
	// statement. The router sets it: a pool that checks its connections
	// with a PING would keep that one as healthy. The port inside watch
	// answers OK, as it always has.
	FailedBindFailsPing bool
	// RouteStatus answers SHOW ROUTER STATUS on a routed connection with
	// the port's own numbers (console.Server.RouterStatus). The router sets
	// it: it has no web page to show them on.
	RouteStatus bool
	// TLS is the certificate the port offers to a client that asks for
	// encryption (#2636). nil: the one go-mysql makes up at start, which no
	// client can verify (shim.NewMySQLServer).
	TLS *shim.PortTLS
	// PendingCert, set with TLS when the router waits for the certificate
	// DBTrail makes for the port (routerUseMadeCert): the port looks for it
	// while it serves, and serves it from the next connection on.
	PendingCert *pendingPortCert
	// MaxConns is how many clients may be connected at once (#3162); one
	// more is refused with error 1040 before the handshake, as a MySQL
	// server at its max_connections does. 0 = no limit. The router sets it
	// (--max-connections): applications connect to it. The port inside
	// watch leaves it at 0.
	MaxConns int
	// ResultBudget bounds the SQL-on-the-copy results the port holds while
	// it sends them (#2241). nil = withDefaults makes one of
	// defaultFlashbackResultBudget; a test passes its own to read it.
	ResultBudget *shim.ResultBudget
	// Admin lets the web console's login log in, over TLS, to run the
	// replication statements (#3257), even while the port is turned off.
	// nil: no such login (the router was not told where the console is).
	Admin *adminLogin
	// Drain, when set, is the router's stop (port_drain.go, #3585): when
	// the port's context ends after Drain began, idle connections are
	// closed and running statements get Drain's timeout to finish, then
	// end with 1053. A context that ends without it (the password
	// withdrawn, the port turned off) closes every connection at once, as
	// it does with Drain nil, which is the port inside watch.
	Drain *portDrain
	// drainPort is serveFlashback's set of connections for Drain.
	drainPort *flashbackDrain
}

const (
	defaultFlashbackQueryTimeout = 5 * time.Minute
	defaultFlashbackMaxFullTable = 4
	// defaultFlashbackResultBudget is how many bytes of SQL-on-the-copy
	// results the port holds at once while sending them: four results of
	// the largest size one statement returns (64 MiB). The port holds them
	// in the process that captures, so this, and not the number of
	// connections, is what a burst of clients reading large results costs.
	defaultFlashbackResultBudget = 256 << 20
)

// flashbackLoginTimeout is how long a client has, from connecting, to finish
// the handshake and log in (#3162); past it the connection is closed. The
// PostgreSQL port gives the same 30 seconds. A client that connects and
// sends nothing would otherwise hold a connection, and one of the places
// MaxConns counts, for as long as it liked. A variable so a test can shorten
// it.
var flashbackLoginTimeout = 30 * time.Second

// withDefaults resolves the zero-value fields to their production defaults.
// QueryTimeout is the load-bearing one: 0 means "unbounded", and a client
// that stays connected to a statement that never ends would then hold it
// for good — the 5-minute default is the backstop for what runs (a client
// that leaves is seen by shim.WatchConn). serveFlashback always calls this, so the dangerous zero never
// reaches the query path; keeping both substitutions here (rather than one
// inline and one in a side variable) is why they can't drift apart.
func (c flashbackConfig) withDefaults() flashbackConfig {
	if c.QueryTimeout == 0 {
		c.QueryTimeout = defaultFlashbackQueryTimeout
	}
	if c.MaxFullTable == 0 {
		c.MaxFullTable = defaultFlashbackMaxFullTable
	}
	if c.ResultBudget == nil {
		// One for the port: the config is copied to every connection, the
		// budget it points at is shared. Resolved once, in serveFlashback.
		c.ResultBudget = shim.NewResultBudget(defaultFlashbackResultBudget)
	}
	return c
}

// serveFlashback runs a MySQL-protocol time-travel server on ln, routing every
// connection to a monitored server's per-source index by the connection's
// USERNAME (issue #996). Reuse of the console's already-resolved connManager
// (via console.Server.ResolveFlashback) is the whole point: `_flashback` /
// `_snapshot` / `_diff` resolve against the same per-source index + baseline the
// console's Time-travel tab shows, with no separate container and no hand-built
// INDEX_DSN.
//
// Routing: the MySQL username selects the target server — its registry ID, its
// display Name, or "default" for the command-line boot entry. The console's
// static --token is the shared password for every server (the operator can see
// all servers in the UI, so server selection is not a security boundary; the
// token is). The client therefore connects as, e.g., `-u <server-id> -p<token>`.
//
// Auth requires a token: go-mysql validates the handshake by recomputing the
// scramble from the cleartext the credential carries (Credential.Passwords are
// raw and hashed on demand in go-mysql server's auth flow), and the console's
// bcrypt password store cannot produce that cleartext. Callers that leave
// --token empty get an error here rather than an unauthenticated port.
//
// Blocks until ctx is cancelled (which closes ln and drains in-flight
// connections) or ln fails unrecoverably.
func serveFlashback(ctx context.Context, srv *console.Server, ln net.Listener, cfg flashbackConfig) error {
	if len(srv.FlashbackPasswords()) == 0 && !cfg.Admin.ready() {
		// The UI-managed MCP token (#1052) is deliberately NOT accepted here:
		// only its SHA-256 is stored, which cannot drive mysql_native_password
		// authentication. This port needs a password it can read: the STATIC
		// token, or the one the web interface generates for the port (#2101).
		_ = closeListener(ln)
		return errors.New("flashback port requires the static automation token, or a port password created in the web interface: set --token or BINTRAIL_CONSOLE_TOKEN (the web interface password store and the UI-managed MCP token cannot drive MySQL-protocol authentication)")
	}
	cfg = cfg.withDefaults()
	if cfg.PendingCert != nil {
		go cfg.PendingCert.wait(ctx, madeCertEvery)
	}

	// One *server.Server for the whole port: it owns the caching_sha2_password
	// cache and the RSA keypair (see shim.NewMySQLServer). One shared *Gate so
	// the full-table cap is process-wide, not per-connection.
	var cert *tls.Config
	if cfg.TLS != nil {
		cert = cfg.TLS.Config
	}
	var adminAuth *shim.AdminAuth
	if cfg.Admin != nil {
		adminAuth = cfg.Admin.auth
	}
	mysrv, err := shim.NewMySQLServerWithAdmin(cfg.AuthMethod, cert, adminAuth)
	if err != nil {
		// ln is already bound by the caller; close it so a construction failure
		// (an unsupported auth method) doesn't leak the listener nor leave the
		// caller's "listening" banner pointing at a port that rejects every
		// handshake. Unreachable from `watch` today (it passes an empty
		// AuthMethod), but a latent trap if a --flashback-auth-method flag lands.
		_ = ln.Close()
		return fmt.Errorf("flashback: %w", err)
	}
	gate := shim.NewGate(cfg.MaxFullTable)
	// The credential must advertise the same plugin mysrv was built with —
	// go-mysql auth-switches the client to the credential's plugin on mismatch.
	creds := flashbackCreds{srv: srv, authMethod: cfg.AuthMethod, admin: cfg.Admin}
	logger := slog.Default()

	// Close the listener when the daemon context ends so Accept unblocks and
	// the loop returns; the deferred wg.Wait then drains open connections.
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	var wg sync.WaitGroup
	defer wg.Wait()

	// The connections end with ctx, unless the router drains them
	// (flashback_drain.go): then they end when the drain says so, and ctx
	// ending without a drain begun ends them at once, as before.
	connCtx := ctx
	if cfg.Drain != nil {
		var closeAll context.CancelFunc
		connCtx, closeAll = context.WithCancel(context.WithoutCancel(ctx))
		cfg.drainPort = newFlashbackDrain(cfg.Drain)
		drained := make(chan struct{})
		// Runs before wg.Wait: the drain ends the connections it waits for.
		defer func() { <-drained }()
		go func() {
			defer close(drained)
			<-ctx.Done()
			// A port closed from the web interface closes its connections
			// at once, even when a stop began a moment after: the cause
			// says which came first.
			if cfg.Drain.draining() && !errors.Is(context.Cause(ctx), errPortWithdrawn) {
				cfg.drainPort.run(logger, closeAll)
			}
			closeAll()
		}()
	}

	// cfg.MaxConns bounds the clients connected at once, the way the
	// standalone shim's --max-connections does (#3162): a place is taken
	// here, before the goroutine starts, and given back when the connection
	// ends however it ends, so a refused connection costs neither.
	// A full port makes room for a new client by closing a connection that
	// has not logged in (preLoginSet.evictOne), never one that has.
	var connSem chan struct{}
	var pre *preLoginSet
	if cfg.MaxConns > 0 {
		connSem = make(chan struct{}, cfg.MaxConns)
		pre = newPreLoginSet()
	}
	refusedLog := refusalLog{every: flashbackRefusedLogEvery}
	var backoff time.Duration
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil // graceful shutdown
			}
			backoff = nextFlashbackBackoff(backoff)
			logger.Error("flashback accept failed", "err", err, "backoff", backoff)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(backoff):
			}
			continue
		}
		backoff = 0
		if connSem != nil {
			if !takeFlashbackPlace(connSem, pre, logger) {
				// Not a line per refusal: a burst of them would fill the log.
				if n, say := refusedLog.refused(time.Now()); say {
					logger.Warn("flashback connections refused: the connection limit is reached",
						"refused_since_last_line", n, "last_remote", conn.RemoteAddr(), "max_connections", cfg.MaxConns)
				}
				shim.RefuseTooManyConnections(conn)
				_ = conn.Close()
				continue
			}
			conn = pre.add(conn, time.Now())
		}
		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			if p, ok := c.(*preLoginConn); ok {
				// The place first, then the word that it is back: the
				// accept loop takes it only after this goroutine is done
				// with the connection.
				defer func() {
					<-connSem
					pre.ended(p)
				}()
			}
			handleFlashbackConn(connCtx, srv, c, mysrv, creds, gate, cfg, logger)
		}(conn)
	}
}

// flashbackRefusedLogEvery is the least time between two log lines about
// connections refused for the limit.
const flashbackRefusedLogEvery = 10 * time.Second

// refusalLog counts refused connections and says when to log them: the
// first at once, then at most one line per every, each with how many were
// refused since the line before. The accept loop alone uses it.
type refusalLog struct {
	every time.Duration
	last  time.Time
	n     int
}

func (r *refusalLog) refused(now time.Time) (n int, say bool) {
	r.n++
	if !r.last.IsZero() && now.Sub(r.last) < r.every {
		return 0, false
	}
	n, r.n, r.last = r.n, 0, now
	return n, true
}

// takeFlashbackPlace takes one of the port's places for a new client. When
// none is free it closes a connection that has not logged in, if there is
// one to close (preLoginSet.evictOne), and takes the place only once that
// connection's goroutine has ended and given it back: the closed one does
// no more work, and no place is counted twice. Called from the accept loop
// alone, so nothing else can take the place in between. False: the port is
// full of clients that logged in, or of ones that connected a moment ago.
func takeFlashbackPlace(sem chan struct{}, pre *preLoginSet, logger *slog.Logger) bool {
	select {
	case sem <- struct{}{}:
		return true
	default:
	}
	closed := pre.evictOne(time.Now())
	if closed == nil {
		return false
	}
	logger.Debug("flashback connection closed to make room: it had not logged in", "remote", closed.RemoteAddr(), "connected_for", time.Since(closed.since))
	wait := time.NewTimer(flashbackEvictWait)
	defer wait.Stop()
	select {
	case <-closed.gone:
	case <-wait.C:
		return false
	}
	select {
	case sem <- struct{}{}:
		return true
	default:
		return false
	}
}

// handleFlashbackConn performs the handshake, then binds the connection's
// Handler to the server the authenticated username selects. The Handler cannot
// be built before the handshake — the username is only known afterwards, yet
// go-mysql binds the Handler at construction — so a routingHandler proxy is
// passed to NewCustomizedConn and its inner *shim.Handler is set once GetUser()
// reveals the target. Commands are dispatched sequentially in this goroutine
// strictly after that, so no synchronisation is needed.
func handleFlashbackConn(ctx context.Context, srv *console.Server, c net.Conn, mysrv *server.Server, creds server.AuthenticationHandler, gate *shim.Gate, cfg flashbackConfig, logger *slog.Logger) {
	proxy := &routingHandler{replication: replicationGate{readOnly: cfg.RouteReadOnly}}
	// The first defer, so the last to run: by then this connection's own
	// defers have closed the client's socket, dropped the upstream connection
	// and given back its slot, as they do when it ends any other way.
	defer func() {
		if r := recover(); r != nil {
			flashbackConnPanicked(logger, c.RemoteAddr(), r, debug.Stack(), proxy.onPanic)
		}
	}()
	defer c.Close()

	// The connection context ends when the daemon context dies (SIGTERM), when
	// this goroutine returns, or when the client hangs up, even in the middle
	// of a statement (#2033): WatchConn reads the socket on its own goroutine,
	// so the disconnect is seen while nothing else is reading. BindConnContext
	// (connCtx) below ties every in-flight statement to it, so a client that
	// leaves stops its SQL worker and frees the server's slot at once instead
	// of holding it until the query cap. The socket is closed with it, so a
	// graceful shutdown and a stalled handshake can't wedge serveFlashback's
	// wg.Wait.
	wc, connCtx, stop := shim.WatchConn(ctx, c)
	defer stop()
	stopCloser := context.AfterFunc(connCtx, func() { _ = c.Close() })
	defer stopCloser()
	// What the connection's statements run under. With the router's drain
	// (flashback_drain.go) it is a context of its own, so the drain can stop
	// a statement and still answer it with 1053 over the open socket:
	// connCtx ending closes the socket.
	stmtCtx := connCtx
	var drain *connDrain
	if cfg.drainPort != nil {
		var cutStmt context.CancelCauseFunc
		stmtCtx, cutStmt = context.WithCancelCause(connCtx)
		defer cutStmt(nil)
		drain = cfg.drainPort.add(func() { _ = c.Close() }, cutStmt)
		defer cfg.drainPort.remove(drain)
	}

	// Before the handshake checks the password: a connection opened with
	// an application login is served only if no login changed since
	// (console.Server.LoginEpoch).
	loginEpoch := srv.LoginEpoch()
	cc := &connCreds{AuthenticationHandler: creds}
	// A client has flashbackLoginTimeout to log in (#3162): the socket is
	// closed under a handshake that takes longer, which fails it below.
	var loginTimedOut atomic.Bool
	loginTimer := time.AfterFunc(flashbackLoginTimeout, func() {
		loginTimedOut.Store(true)
		_ = c.Close()
	})
	// shim.NewConn: the handshake announces autocommit (#2110).
	mysqlConn, err := shim.NewConn(wc, mysrv, cc, proxy)
	loginTimer.Stop()
	if p, ok := c.(*preLoginConn); ok && err == nil && !p.loggedIn() {
		// Closed to make room at the moment its login finished: not served.
		return
	}
	if err != nil {
		level := slog.LevelWarn
		if p, ok := c.(*preLoginConn); ok && p.evicted() {
			// Closed to make room: said where it was closed.
			return
		}
		if loginTimedOut.Load() {
			// One line per connection that stalls: not a WARN each, which a
			// client that opens many would fill the log with.
			logger.Debug("flashback connection closed: the client did not log in in time", "timeout", flashbackLoginTimeout, "remote", c.RemoteAddr())
			return
		}
		if isFlashbackProbe(err) {
			// Bare TCP probes (health checks, port scanners) close before the
			// handshake completes; don't log those at WARN.
			level = slog.LevelDebug
		}
		logger.Log(context.Background(), level, "flashback handshake failed", "err", err, "remote", c.RemoteAddr())
		return
	}

	// The web console's login (#3257): bound to no server, its console
	// session closed when the connection ends.
	if cfg.Admin != nil {
		if t, ok := cfg.Admin.auth.Take(mysqlConn); ok {
			s, _ := t.(*adminSession)
			defer cfg.Admin.logout(s)
			proxy.admin, proxy.adminVia = s, cfg.Admin
			proxy.user, proxy.loginServer = mysqlConn.GetUser(), console.AdminLoginKey
			session := shim.NewSession(mysqlConn, proxy)
			if drain != nil {
				session.SetDrainer(drain)
			}
			for {
				if err := session.HandleCommand(); err != nil {
					logFlashbackConnEnd(logger, "flashback admin connection ended", err, "remote", c.RemoteAddr(), "user", proxy.user)
					return
				}
			}
		}
	}
	if cc.loginServer == console.AdminLoginKey {
		// The admin credential with no login checked behind it: not served.
		logger.Warn("flashback: a connection with the web console's username logged in without its check; closed", "remote", c.RemoteAddr())
		return
	}

	closeConn := func() { _ = c.Close() }
	proxy.collation = uint16(mysqlConn.Charset())
	// The attributes the handshake carried. go-mysql reads them only when the
	// login did not switch authentication method: a client that asks for
	// another method than the port's (--default-auth) has none here, and gets
	// no note.
	proxy.terminal = shim.TerminalClient(mysqlConn.Attributes())
	untrack, err := bindFlashbackHandler(stmtCtx, srv, proxy, mysqlConn, mysqlConn.GetUser(), cc.loginServer, loginEpoch, gate, cfg, logger, closeConn)
	proxy.untrack = untrack
	// The connection's tracking as it is when it ends: a change of user
	// replaces it (proxy.rebind).
	defer func() { proxy.untrack() }()
	// COM_CHANGE_USER / COM_RESET_CONNECTION (shim.UserChanger): the same
	// binding, for another user or afresh. Everything the connection held
	// for its previous user is let go first.
	proxy.user, proxy.loginServer = mysqlConn.GetUser(), cc.loginServer
	proxy.epoch, proxy.loginEpochNow = loginEpoch, srv.LoginEpoch
	proxy.credentials = func(user string) (server.Credential, bool, any) {
		// The epoch before the credential, and one reading for the
		// credential and the server a login password opens: the handshake's
		// rule (connCreds, bindFlashbackHandler).
		return changeUserCredential(creds, srv.LoginEpoch(), user)
	}
	proxy.rebind = func(user, schema string, t changeTicket) error {
		proxy.untrack()
		proxy.untrack = func() {}
		if proxy.inner != nil {
			proxy.inner.Close()
			proxy.inner = nil
		}
		proxy.fail, proxy.onPanic, proxy.pendingDB, proxy.currentDB = nil, nil, "", ""
		u, err := bindFlashbackHandler(stmtCtx, srv, proxy, mysqlConn, user, t.loginServer, t.epoch, gate, cfg, logger, closeConn)
		proxy.untrack = u
		if err != nil {
			return err
		}
		// The schema the change asked for, refused as MySQL refuses it (the
		// handshake's own default database stays best-effort, as before):
		// a change of user that answered OK on another schema would send
		// unqualified statements somewhere the client did not ask for.
		// A monitor session opens no database: the schema a proxy names when
		// it moves a connection to the monitor login is not one to refuse.
		if schema != "" && !proxy.monitor {
			if err := proxy.inner.UseDB(schema); err != nil {
				return err
			}
			proxy.currentDB = schema
		}
		proxy.user, proxy.loginServer, proxy.epoch = user, t.loginServer, t.epoch
		return nil
	}
	if err != nil {
		// Auth already succeeded; surface the routing failure on the client's
		// first query (a typed MySQL error) rather than a bare disconnect.
		proxy.fail, proxy.failPing = err, cfg.FailedBindFailsPing
	}
	// The handler may hold an upstream MySQL connection (read routing); it
	// ends with this one.
	defer func() {
		if proxy.inner != nil {
			proxy.inner.Close()
		}
	}()

	session := shim.NewSession(mysqlConn, proxy)
	if drain != nil {
		session.SetDrainer(drain)
	}
	for {
		if err := session.HandleCommand(); err != nil {
			logFlashbackConnEnd(logger, "flashback connection ended", err, "remote", c.RemoteAddr(),
				"user", proxy.user, "login_server", proxy.loginServer)
			return
		}
	}
}

// logFlashbackConnEnd logs how a client connection ended, from the error
// shim.Session.HandleCommand ended it with. The client quitting or hanging
// up is routine: Debug. A change of user that was refused (a wrong password,
// say) is a WARN, like a failed handshake. Anything else is the port closing
// the connection on its own (a packet out of sequence, an answer it could
// not build): a WARN with the reason, so a client that loses its connection
// has a line to find (#3437). A socket closed under the connection
// (net.ErrClosed: the port shutting down, or the console closing the
// connections of a server whose login or account changed, which it logs
// itself) logs nothing here.
func logFlashbackConnEnd(logger *slog.Logger, msg string, err error, attrs ...any) {
	switch {
	case errors.Is(err, net.ErrClosed):
	case errors.Is(err, shim.ErrServerShutdown):
		// The router's drain ended it (flashback_drain.go), which logs
		// what it did once for the port.
		logger.Debug(msg, append([]any{"err", err.Error()}, attrs...)...)
	case errors.Is(err, shim.ErrChangeUserRefused):
		logger.Warn(msg, append([]any{"err", err.Error()}, attrs...)...)
	case shim.ClientEnded(err):
		logger.Debug(msg, append([]any{"err", err.Error()}, attrs...)...)
	default:
		// err.Error(), not err: the client library's errors print their
		// stack under %+v, which is how slog writes an error value.
		logger.Warn("flashback: the port closed a client connection", append([]any{"reason", err.Error()}, attrs...)...)
	}
}

// flashbackConnPanicked is what the port does with a panic on a client
// connection's goroutine: it says so with the stack, and the connection ends.
//
// In `watch` this process is also capture, so a panic that is let go ends
// capture for every server. The connection is the unit that fails: its
// client reads a closed socket (every driver reconnects on that), and the
// port goes on accepting. Nothing is left held: handleFlashbackConn's defers
// ran before this, as on any other end of a connection.
//
// The code this goroutine runs that reads bytes it did not write is the
// client library's packet reader, for the client's packets and, under read
// routing, the source's. Since #2127 asked sources for session tracking it
// also decodes their session-state data, and it indexes that data without
// checking its length. onPanic, when set, is the connection's own note for
// that case (bindFlashbackHandler).
func flashbackConnPanicked(logger *slog.Logger, remote net.Addr, r any, stack []byte, onPanic func()) {
	logger.Error("flashback: a client connection panicked and was closed; the port and every other connection go on",
		"remote", remote, "panic", fmt.Sprint(r), "stack", string(stack))
	if onPanic != nil {
		onPanic()
	}
}

// bindFlashbackHandler resolves the target server from the authenticated
// username (via the console's go-mysql-free seam) and wires proxy.inner to a
// shim.Handler bound to that server's per-source index + baseline. A returned
// error is a typed *mysql.MyError the caller stores on the proxy so the client
// sees it on the first query.
//
// closeConn closes the client connection. A connection bound to a read router
// is registered with the console under its server (untrack undoes it), so
// that a change to the account the port forwards with closes it instead of
// leaving it on the previous account (#2079). A connection opened with a
// server's application login is registered too, so a change to that login
// closes it; loginEpoch is console.Server.LoginEpoch read before the
// handshake.
func bindFlashbackHandler(ctx context.Context, srv *console.Server, proxy *routingHandler, mysqlConn *server.Conn, user, loginServer string, loginEpoch uint64, gate *shim.Gate, cfg flashbackConfig, logger *slog.Logger, closeConn func()) (untrack func(), err error) {
	untrack = func() {}
	proxy.monitor = false
	if loginServer == console.MonitorLoginKey {
		// The monitor login (connCreds): a session that opens no server and
		// answers the proxy's health checks alone (monitorAnswer). Tracked,
		// so a changed or removed monitor login closes it.
		u, ok := srv.TrackLoginConn(console.MonitorLoginKey, loginEpoch, closeConn)
		if !ok {
			// Like an application login (TrackLoginConn): a connection that
			// cannot be tracked is not served at all.
			closeConn()
			return untrack, gomysql.NewError(gomysql.ER_ACCESS_DENIED_ERROR, "flashback: a login of this port changed while connecting; reconnect")
		}
		proxy.monitor = true
		return u, nil
	}
	var tgt console.FlashbackTarget
	copyOnly := false
	if loginServer != "" {
		// The handshake was offered this server's application login
		// password: the connection opens this server or nothing, whatever
		// the username resolves to now (connCreds).
		tgt, err = srv.ResolveFlashbackLogin(ctx, loginServer)
	} else {
		tgt, err = srv.ResolveFlashback(ctx, user)
	}
	// "<server>@copy": this connection asks for the copy alone (#2341). A
	// server whose own name ends that way is found first, under its name.
	if loginServer == "" && errors.Is(err, console.ErrUnknownServer) {
		if name, ok := strings.CutSuffix(user, copyOnlySuffix); ok && name != "" {
			if t, e := srv.ResolveFlashback(ctx, name); !errors.Is(e, console.ErrUnknownServer) {
				user, tgt, err, copyOnly = name, t, e, true
			}
		}
	}
	// A server group (#3925), looked for only once no server answers to the
	// name, and never for an application login. The copy is all that answers
	// a group, so "<group>@copy" is the same connection.
	if loginServer == "" && errors.Is(err, console.ErrUnknownServer) {
		if g, ok := srv.ResolveFlashbackGroup(strings.TrimSuffix(user, copyOnlySuffix)); ok {
			bindFlashbackGroup(ctx, proxy, mysqlConn, g, gate, cfg, logger)
			return untrack, nil
		}
	}
	if err != nil && loginServer != "" && errors.Is(err, console.ErrUnknownServer) {
		return untrack, gomysql.NewError(gomysql.ER_BAD_DB_ERROR, "flashback: the server of this application login was removed while connecting")
	}
	if err != nil {
		if errors.Is(err, console.ErrUnknownServer) {
			// Every username gets the port's passwords at the handshake (and a
			// login its own), so an unknown or typo'd server name is the normal
			// way we land here — report it as a missing database on the
			// client's first query.
			return untrack, gomysql.NewError(gomysql.ER_BAD_DB_ERROR, fmt.Sprintf("flashback: no such server %q", user))
		}
		// The connManager already scrubbed DSN secrets from the open error.
		return untrack, gomysql.NewError(gomysql.ER_UNKNOWN_ERROR, fmt.Sprintf("flashback: cannot open server %q: %s", user, err))
	}

	shimCfg := flashbackShimConfig(tgt, cfg, gate)

	h := shim.NewHandlerWithConfig(tgt.IndexDB, shimCfg, logger)
	h.BindConnContext(ctx)
	// Stream full-table _snapshot resultsets over this connection instead of
	// buffering them and tripping FullTableRowCap (#998). The conn is bound to
	// the INNER handler (routingHandler forwards HandleQuery to it), so its
	// streamed rows and go-mysql's trailing EOF share one packet sequence.
	h.BindConn(mysqlConn)
	// The flashback port routes BY username: flashbackCreds accepts ANY username
	// with the port's own passwords, so `user` is a server selector (registry
	// id/name, or the reserved boot id), not a person — every human holding
	// the token connects under whatever server name they target.
	// It is still bound as the audit identity (without it every event from this
	// port would carry the unbound-actor sentinel), but PREFIXED so a sink
	// treating Actor as a principal cannot attribute the read to a "person"
	// named after a database (#1123). The standalone shim and the PG front-end
	// bind their real per-tenant credential, unprefixed.
	//
	// A connection opened with a server's application login names the
	// application's username, not a server: it is bound, and logged, under
	// the server it opened, and it is tracked so that changing or removing
	// the login closes it (console.Server.TrackLoginConn).
	if tgt.ViaLogin {
		user = tgt.ID
		var ok bool
		var untrackLogin func()
		if untrackLogin, ok = srv.TrackLoginConn(tgt.ID, loginEpoch, closeConn); !ok {
			h.Close()
			closeConn()
			return untrack, gomysql.NewError(gomysql.ER_UNKNOWN_ERROR, "flashback: an application login changed while connecting; reconnect")
		}
		untrack = untrackLogin
	}
	h.BindActor("server:" + user)
	// Hidden rules (#2529): time travel reads past the views that apply
	// them, so a server with rules refuses it, whatever free SQL can do.
	h.BindTimeTravelGate(tgt.TimeTravelRefusal)

	// Free SQL on the copy (freesql.go): the console's own executor when
	// the port can offer it, else the reason the 1235 refusal will carry.
	if tgt.SQL != nil {
		if !tgt.ViaLogin {
			// The port's own password opens any server, so its statements
			// may read another one by a three-part name (#3928). An
			// application login opens its server and no other.
			tgt.SQL.AllowOtherServers()
		}
		h.BindFreeSQL(tgt.SQL)
		// A person at the mysql client or MySQL Shell is told, with each
		// statement, whether the copy or MySQL answered it (#3435).
		h.SetAnswerNotes(proxy.terminal)
	} else {
		h.BindFreeSQLUnavailable(tgt.SQLUnavailable)
	}
	// Read routing (#2038): one upstream MySQL connection per client
	// connection, opened on first use with the server's forwarding account
	// (#2079), never with its source credentials (#2317). Bound
	// BEFORE the schema seeds below so the upstream follows them. A server that cannot route stays copy-only and says so
	// once per connection: silently serving the copy to a client who was
	// promised MySQL semantics is the one thing this must not do.
	var fw *readrouter.Forwarder
	if !copyOnly {
		fw, _ = bindReadRouterWhy(h, srv, tgt, user, cfg, logger)
	}
	if fw != nil {
		// The session MySQL opens for this client is under the collation
		// and character set the client asked for, as on a connection to
		// MySQL itself (#2810): its handshake's, a change of user's, or
		// after a reset the source's global values. A read-only port gives
		// none outside the character sets its screen reads safely.
		fw.ClientCollation, fw.GlobalSession = proxy.collation, proxy.globalSession
		fw.SafeCharsetsOnly = cfg.RouteReadOnly
		// And the source itself refuses a write the screen did not see.
		fw.ReadOnlySession = cfg.RouteReadOnly
	}
	if fw == nil && cfg.RouteStatus {
		// SHOW ROUTER STATUS on a connection the copy answers alone: the
		// same numbers, under a first line that says nothing is routed
		// here and why.
		why := "off: the copy answers every statement on this port (Engine Routing is turned off)"
		if copyOnly {
			why = "off for this connection: it asked for the copy alone (" + copyOnlySuffix + ")"
		} else if cfg.RouteSwitch == nil || cfg.RouteSwitch() {
			why = "off for this server: it cannot be forwarded for, so the copy answers alone"
		}
		id, sql := tgt.ID, tgt.SQL
		h.BindStatus(func(ctx context.Context) [][2]string {
			return append([][2]string{{"routing", why}}, srv.RouterStatus(ctx, id, sql)...)
		})
	}
	if fw != nil {
		if fw.TrackSession {
			// A panic on a connection that asked the source for session
			// tracking: the one new thing such a connection does is decode
			// the source's session-state data, so this server's next
			// connections do not ask (flashbackConnPanicked).
			proxy.onPanic = func() {
				fw.OnUntracked("a connection that asked the source for them ended in a panic (logged with its stack)", true)
			}
		}
		// tgt was read at generation tgt.ForwardGen. If the account changed
		// since, this handler may carry the previous one: the connection is
		// closed here, and the client reconnects into the account in force.
		// The console is also given the id of this connection's thread on
		// the source, so that a statement in flight when the connection is
		// dropped is ended there too.
		var ok bool
		untrackLogin := untrack
		untrackRouted, ok := srv.TrackRoutedConn(tgt.ID, tgt.ForwardGen, closeConn, fw.ThreadID)
		untrack = func() { untrackRouted(); untrackLogin() }
		if !ok {
			h.Close()
			closeConn()
			return untrack, gomysql.NewError(gomysql.ER_UNKNOWN_ERROR, "flashback: this server's forwarding account changed while connecting; reconnect")
		}
	}
	// Seed the source schema so fully qualified `_flashback.<table>` queries
	// work without a prior `USE <db>` (mirrors the standalone shim's #263
	// behaviour). Best-effort: the boot entry has no registry SourceDSN.
	if tgt.DefaultSchema != "" {
		_ = h.UseDB(tgt.DefaultSchema)
	}
	// A default schema the client sent in the handshake (CLIENT_CONNECT_WITH_DB,
	// stashed on the proxy before inner was bound) wins over the SourceDSN seed,
	// matching the standalone shim where an explicit client USE overrides the
	// #263 seed.
	if proxy.pendingDB != "" {
		_ = h.UseDB(proxy.pendingDB)
	}
	proxy.inner = h
	return untrack, nil
}

// bindFlashbackGroup gives a connection opened with a group's name its
// handler: SQL over the group's copies and nothing else. There is no index
// of a group to travel in time, and no source to route to.
func bindFlashbackGroup(ctx context.Context, proxy *routingHandler, mysqlConn *server.Conn, g console.FlashbackGroupTarget, gate *shim.Gate, cfg flashbackConfig, logger *slog.Logger) {
	h := shim.NewHandlerWithConfig(nil, flashbackShimConfig(console.FlashbackTarget{NoArchive: true}, cfg, gate), logger)
	h.BindConnContext(ctx)
	h.BindConn(mysqlConn)
	h.BindActor("group:" + g.Name)
	h.BindTimeTravelGroup(groupTimeTravel(g, cfg, gate, logger))
	if g.SQL != nil {
		h.BindFreeSQL(g.SQL)
		h.SetAnswerNotes(proxy.terminal)
		if cfg.RouteStatus {
			h.BindStatus(func(context.Context) [][2]string { return g.SQL.Status() })
		}
	} else {
		h.BindFreeSQLUnavailable(g.SQLUnavailable)
	}
	db := g.DefaultSchema
	if proxy.pendingDB != "" {
		db = proxy.pendingDB
	}
	if db != "" {
		_ = h.UseDB(db)
	}
	proxy.inner = h
}

// groupTimeTravel is the servers of g for one connection's time travel, on
// either port: each with an engine of its own, kept for the connection while
// the server's index connection is the same.
func groupTimeTravel(g console.FlashbackGroupTarget, cfg flashbackConfig, gate *shim.Gate, logger *slog.Logger) func(context.Context) ([]shim.GroupMember, error) {
	type engine struct {
		db *sql.DB
		h  *shim.Handler
	}
	kept := map[string]engine{}
	return func(ctx context.Context) ([]shim.GroupMember, error) {
		members, err := g.Members(ctx)
		if err != nil {
			return nil, err
		}
		out := make([]shim.GroupMember, len(members))
		for i, m := range members {
			e := kept[m.ID]
			if e.h == nil || e.db != m.IndexDB {
				// No connection is bound: its rows are held, not streamed,
				// so the group's can be put together.
				e = engine{db: m.IndexDB, h: shim.NewHandlerWithConfig(m.IndexDB, flashbackShimConfig(m.FlashbackTarget, cfg, gate), logger)}
				kept[m.ID] = e
			}
			out[i] = shim.GroupMember{Name: m.Name, Handler: e.h, Refusal: m.TimeTravelRefusal}
		}
		return out, nil
	}
}

// flashbackShimConfig is the shim configuration of one port connection to
// the server tgt is for.
func flashbackShimConfig(tgt console.FlashbackTarget, cfg flashbackConfig, gate *shim.Gate) shim.Config {
	return shim.Config{
		IndexDBName:   tgt.IndexDBName,
		NoArchive:     tgt.NoArchive,
		AllowGaps:     cfg.AllowGaps,
		QueryTimeout:  cfg.QueryTimeout,
		FullTableGate: gate,
		ResultBudget:  cfg.ResultBudget,
		AuthMethod:    cfg.AuthMethod,
		// Already split by scheme and dir-preferred by ResolveFlashback so
		// `_snapshot` matches the console's Time-travel tab.
		BaselineDir: tgt.BaselineDir,
		BaselineS3:  tgt.BaselineS3,
		// The folder, then the server's S3 destination (#2678).
		FindBaseline:   tgt.FindBaseline,
		BaselineBucket: tgt.BaselineBucket,
		// The snapshot a `_snapshot` query reads stays until it ends (#2691).
		PinBaseline: tgt.PinBaseline,
	}
}

// bindReadRouter turns h into a routing handler when read routing is on and
// the server can route, with the port's policy: the copy's maximum age and
// whether the port is read-only (cfg.RouteReadOnly, #2079). A server that
// cannot route stays copy-only, and the Connect page is told why. Its own
// function so the wiring from the port's configuration to the handler is
// tested without a database: nothing here opens a connection.
//
// It returns the forwarder of the router it bound, nil when it bound none:
// such a connection holds an account on the source for as long as it lives.
func bindReadRouter(h *shim.Handler, srv *console.Server, tgt console.FlashbackTarget, user string, cfg flashbackConfig, logger *slog.Logger) (bound *readrouter.Forwarder) {
	bound, _ = bindReadRouterWhy(h, srv, tgt, user, cfg, logger)
	return bound
}

// copyOnlySuffix, after a server's id or name in the user a client connects
// as, asks that this connection be answered from the copy alone while read
// routing is on for the others: "shop@copy". It can only take a connection
// out of routing, never put one in.
const copyOnlySuffix = console.CopyOnlySuffix

// forwardRefusedSaid remembers, per server, the reason its connections were
// last told there is no account to forward with, so the router's log says it
// once (forwardRefusedOnce) instead of once per connection.
var forwardRefusedSaid sync.Map

// forwardRefusedOnce reports whether this reason, for this server, is new to
// this process: the first time, and again after it changed.
func forwardRefusedOnce(id, reason string) bool {
	prev, loaded := forwardRefusedSaid.Swap(id, reason)
	return !loaded || prev.(string) != reason
}

// heavyMemories is each server's readrouter.HeavyMemory, with the
// routed-connection generation it was made for (FlashbackTarget.ForwardGen).
var (
	heavyMemoriesMu sync.Mutex
	heavyMemories   = map[string]heavyMemoryGen{}
)

type heavyMemoryGen struct {
	gen uint64
	mem *readrouter.HeavyMemory
}

// heavyMemoryFor is the server's memory of the shapes its plan sent to the
// copy. A new generation (the server's connections dropped: its account
// changed, or it was deleted and added again, maybe over another source)
// starts an empty one.
func heavyMemoryFor(id string, gen uint64) *readrouter.HeavyMemory {
	heavyMemoriesMu.Lock()
	defer heavyMemoriesMu.Unlock()
	if m, ok := heavyMemories[id]; ok && m.gen == gen {
		return m.mem
	}
	m := heavyMemoryGen{gen: gen, mem: readrouter.NewHeavyMemory()}
	heavyMemories[id] = m
	return m.mem
}

// bindReadRouterWhy is bindReadRouter with, when routing is on and the
// server cannot route, the reason the Connect page is given.
func bindReadRouterWhy(h *shim.Handler, srv *console.Server, tgt console.FlashbackTarget, user string, cfg flashbackConfig, logger *slog.Logger) (bound *readrouter.Forwarder, unavailable string) {
	if cfg.RouteMaxCopyAge <= 0 && !cfg.RouteAnyCopyAge {
		return nil, ""
	}
	if cfg.RouteSwitch != nil && !cfg.RouteSwitch() {
		return nil, ""
	}
	switch {
	case tgt.SQL == nil:
		logger.Warn("Engine Routing off for this connection: SQL on the copy unavailable", "server", user, "reason", tgt.SQLUnavailable)
		unavailable = "SQL on the copy is unavailable (" + tgt.SQLUnavailable + ")"
		srv.RecordRouteUnavailable(tgt.ID, unavailable)
	case tgt.ForwardRefused != "":
		// The server has a source and no account of its own for this port
		// (#2317). Ahead of the empty-DSN case below: the DSN is empty
		// here too, and "no source" would send the reader to the wrong fix.
		// Once per server and reason in this process, then at debug: with
		// Engine Routing on from the start (#2686), a server added with no
		// forwarding account is the common case, and a line per connection
		// would bury the log. SHOW ROUTER STATUS says it on every connection.
		warn := logger.Debug
		if forwardRefusedOnce(tgt.ID, tgt.ForwardRefused) {
			warn = logger.Warn
		}
		warn("Engine Routing off for this server's connections: it has no account this port may forward with. Said once; SHOW ROUTER STATUS says it on each connection", "server", user, "reason", tgt.ForwardRefused)
		unavailable = tgt.ForwardRefused
		// A statement that needed forwarding is told so, not refused by
		// the copy in words about SELECT.
		h.SetCopyOnlyReason(tgt.ForwardRefused)
		srv.RecordRouteUnavailable(tgt.ID, unavailable)
	case tgt.ForwardDSN == "":
		logger.Warn("Engine Routing off for this connection: the server has no source DSN to forward to", "server", user)
		unavailable = "the server has no source database to forward to"
		srv.RecordRouteUnavailable(tgt.ID, unavailable)
	default:
		// ForwardDSN is the server's forwarding account (#2079), always an
		// account of its own (#2317). This Forwarder is the only thing the
		// port ever opens on the source, so the capture account is not
		// used here at all. The connection is opened with the TLS capture
		// uses for this server (tgt.SourceSSL), by capture's own rule.
		fw, err := readrouter.NewForwarder(tgt.ForwardDSN, tgt.SourceSSL, cfg.RoutePolicy, cfg.QueryTimeout)
		if err != nil {
			// The DSN is the registry's own and was parsed to open the
			// source; a scheme the forwarder does not speak, or a TLS
			// setting that cannot be used, is the realistic cause. The
			// message carries no secret.
			logger.Warn("Engine Routing off for this connection", "server", user, "err", err)
			why := forwardAddressUnavailable(err)
			if problem, isTLS := strings.CutPrefix(err.Error(), "source TLS settings: "); isTLS {
				why = "this server's TLS settings cannot be used (" + problem + ")"
			}
			unavailable = why
			srv.RecordRouteUnavailable(tgt.ID, why)
		} else {
			srv.RecordRouteAvailable(tgt.ID)
			logger.Debug("Engine Routing: connection bound", "server", user)
			host := config.DSNHost(tgt.ForwardDSN)
			// A statement past the query deadline is stopped on the
			// source and the client keeps its connection; when that
			// cannot be done the connection is lost as before, and the
			// log says why (a second connection refused, a load balancer
			// in front of the source, a KILL that failed).
			fw.StopOnSource = true
			// The shapes the plan sent to the copy are remembered across
			// this server's connections, so a report run again does not pay
			// its EXPLAIN on the source each time (#3378).
			fw.Heavy = heavyMemoryFor(tgt.ID, tgt.ForwardGen)
			fw.OnStopFailed = func(why error) {
				logger.Warn("Engine Routing: a statement past the query deadline could not be stopped on the source; this client connection is lost",
					"server", user, "host", host, "why", why)
			}
			fw.OnCleartext = func(err error) {
				// The same thing capture says when its own connection to
				// this source falls back, once per client connection.
				logger.Warn("Engine Routing: the source offers no TLS; this connection forwards to it WITHOUT encryption, as capture does",
					"server", user, "host", host, "error", err)
			}
			// Every decision is counted twice over, by the canonical
			// server id: the Prometheus counter for dashboards and
			// the console's tally for the Connect page (#2038).
			id := tgt.ID
			// A login the source refuses reaches the client as error 2006
			// on every statement. The page is told what the source said and
			// about which account, so the cause is not left to an
			// upstream_lost count (#2079).
			account := accountLabel(config.DSNUser(tgt.ForwardDSN))
			// Recorded with the generation this connection was bound at:
			// a login that ends after the server's account was changed, or
			// the server deleted, says nothing about the account in force.
			gen := tgt.ForwardGen
			fw.OnConnect = func(err error) {
				if err == nil {
					srv.RecordRouteAccountOK(id, gen)
					return
				}
				if errors.Is(err, readrouter.ErrReadOnlyMarkRefused) {
					// The client gets error 2006 on every statement; the
					// cause is said here (#3093).
					logger.Warn("Engine Routing: the source refused to mark the session read-only, so this read-only port forwards nothing to it on this connection", "server", user, "error", err)
				}
				if _, refused := readrouter.AccountRefused(err); refused {
					text := accountRefusedText(account, err)
					logger.Warn("Engine Routing: the source refused the port's login", "server", user, "account", account, "error", text)
					srv.RecordRouteAccountRefused(id, gen, text)
				}
			}
			// The port's handshake announced a session in autocommit with
			// backslash escapes, before it knew the server. A source that
			// opens its sessions otherwise is said in the log (#2110).
			fw.OnSession = func(status uint16) { warnSessionDefaults(logger, id, user, status) }
			// The source would not give the session the collation the
			// client's handshake asked for (#2810), or, on a connection of
			// no client collation, a MariaDB did not know the one the
			// port's login asked for and would not take the one the port
			// names instead.
			fw.OnCollation = func(collation string, err error) {
				logger.Warn("Engine Routing: this connection's session did not get the collation or character set it was to have; it stays as the port's login left it (the error says why, and whether the port or the source decided)",
					"server", user, "collation", collation, "error", err.Error())
			}
			// A MySQL 9 source would not take the SET that asks for the
			// plan layout the router reads: every statement of this
			// connection stays on MySQL (explain_failed).
			fw.OnExplainFormat = func(err error) {
				logger.Warn("Engine Routing: the source refused SET SESSION explain_json_format_version = 1, so the port cannot read its plans and this connection's statements stay on MySQL",
					"server", user, "error", err.Error())
			}
			// The source is asked to say when a statement changed one of
			// the session settings the copy runs under, so that a change
			// made inside a stored function is seen (#2127). A source that
			// does not do it is said once per server at warn level
			// (warnSessionUntracked) and on GET /api/flashback, and per
			// connection at debug: the connection works as it did before
			// this was asked. A source whose connections BREAK when it is
			// asked (sessionTrackingUnusable) is not asked again.
			_, unusable := sessionTrackingUnusable.Load(id)
			fw.TrackSession = !unusable
			untracked := false
			noteUntracked := func(why string, unusable bool) {
				untracked = true
				if unusable {
					sessionTrackingUnusable.Store(id, true)
				}
				logger.Debug("Engine Routing: the source does not report session changes on this connection; a setting changed inside a stored function is not seen",
					"server", user, "why", why)
				warnSessionUntracked(logger, id, user, why)
				srv.RecordRouteSessionUntracked(id, why)
			}
			fw.OnUntracked = noteUntracked
			onConnect := fw.OnConnect
			fw.OnConnect = func(err error) {
				onConnect(err)
				if err == nil && fw.TrackSession && !untracked {
					srv.RecordRouteSessionTracked(id)
				}
			}
			warnDSNOverridesTLS(logger, id, user, tgt.ForwardDSN, tgt.SourceSSL.Mode)
			bound = fw
			var status func(context.Context) [][2]string
			if cfg.RouteStatus {
				sql := tgt.SQL
				status = func(ctx context.Context) [][2]string { return srv.RouterStatus(ctx, id, sql) }
			}
			h.BindRouter(fw, shim.RouterConfig{
				Status:      status,
				MaxCopyAge:  cfg.RouteMaxCopyAge,
				AnyCopyAge:  cfg.RouteAnyCopyAge,
				BusyRefuses: cfg.RouteBusyRefuses,
				ReadOnly:    cfg.RouteReadOnly,
				// The server's LIKE switch, as saved when this connection
				// opened.
				LikeIgnoresCase: tgt.LikeIgnoresCase,
				Observe: func(route shim.RouteSide, reason shim.RouteReason) {
					observe.ObserveRouteDecision(id, string(route), string(reason))
					srv.RecordRouteDecision(id, string(route), string(reason))
					tgt.SQL.NoteRoute(string(route))
				},
				Answered: func(side shim.RouteSide, reason shim.RouteReason, stmt string, took time.Duration, failed, timedOut bool) {
					observe.ObserveRouteAnswer(id, string(side), took, failed, timedOut)
					shape := srv.RecordRouteAnswer(id, string(side), string(reason), stmt, took, failed, timedOut)
					if side == shim.RouteCopy {
						// Answered before Observe on the copy's path: the run
						// it names is still pending, and NoteRoute commits it.
						tgt.SQL.NoteAnswerShape(shape)
					}
				},
			})
		}
	}
	return bound, unavailable
}

// tlsOverrideWarned: the servers already told that their DSN overrides a
// mandatory TLS mode (warnDSNOverridesTLS), so it is said once per server
// and not once per client connection.
var tlsOverrideWarned sync.Map

// warnDSNOverridesTLS says, once per server, that the DSN the port forwards
// with sets its own tls= parameter while the server's TLS mode is one that
// demands encryption. The DSN wins, and it may be weaker than the mode (a
// tls=false connects in clear text under ssl_mode required). Capture says
// the same about its own connection when it starts; the port's connection is
// opened here.
func warnDSNOverridesTLS(logger *slog.Logger, id, server, dsn, mode string) {
	switch mode {
	case "required", "verify-ca", "verify-identity":
	default:
		return
	}
	if !config.DSNHasExplicitTLS(dsn) {
		return
	}
	if _, told := tlsOverrideWarned.LoadOrStore(id+"\x00"+mode, true); told {
		return
	}
	logger.Warn("Engine Routing: the DSN the port forwards with sets its own tls= parameter, which takes precedence over this server's TLS mode; verify it meets your security requirement",
		"server", server, "ssl_mode", mode)
}

// sessionTrackingUnusable: the servers whose connections broke when the port
// asked them for session tracking (readrouter.Forwarder.OnUntracked with
// unusable set, or a panic on a connection that asked). The port's later
// connections to such a server do not ask, for the life of the process: a
// client that reconnects after the loss gets a connection that works.
var sessionTrackingUnusable sync.Map

// sessionUntrackedWarned: the servers already told about (warnSessionUntracked).
var sessionUntrackedWarned sync.Map

// sessionUntrackedText is what the log says, once per server, when the source
// does not report changes to session settings on the port's connections.
const sessionUntrackedText = "Engine Routing: this source does not tell the port when a statement changes a session setting, " +
	"so a setting changed inside a stored function that a SELECT calls is not seen until the next statement that changes settings (a SET, a write, a CALL); " +
	"until then the copy can answer an expensive read under the setting from before. Everything else about Engine Routing works as before"

// warnSessionUntracked says it, once per server for the life of the process,
// with the reason the port's connection gave.
func warnSessionUntracked(logger *slog.Logger, id, server, why string) {
	if _, told := sessionUntrackedWarned.LoadOrStore(id, true); told {
		return
	}
	logger.Warn(sessionUntrackedText, "server", server, "why", why, "note", "logged once per server")
}

// sessionDefaultsWarned: the servers already told that their sessions do not
// open as the port's handshake announces (warnSessionDefaults), per
// difference, so it is said once per server and not once per connection.
var sessionDefaultsWarned sync.Map

// sessionDefaultsDiffer names how a session the source just opened (its
// status flags at login) differs from what the port's handshake told the
// client, which is "autocommit on, backslash escapes read": the difference,
// what follows from it and what to do. "" when it does not differ.
//
// The handshake is written before the port knows the server, and a driver
// may act on it for good. PyMySQL reads the autocommit flag once, when it
// connects: asked for autocommit and told it is already on, it sends no SET,
// and with a source that opens sessions with autocommit off every write it
// forwards is discarded when the connection closes. A driver that escapes
// strings itself picks the rule from the NO_BACKSLASH_ESCAPES flag.
//
// MySQL does not show an autocommit=0 from its configuration here: it
// announces autocommit all the same (MySQL bug 66884). MariaDB does, and
// both do when init_connect turns it off.
func sessionDefaultsDiffer(status uint16) (difference, consequence string) {
	var diffs, cons []string
	if status&gomysql.SERVER_STATUS_AUTOCOMMIT == 0 {
		diffs = append(diffs, "autocommit off")
		cons = append(cons, "a driver that reads the autocommit flag only when it connects (PyMySQL) and is asked for autocommit sends no SET, "+
			"and its writes are discarded when the connection closes: have clients send SET autocommit=1 (or 0) themselves, "+
			"or make autocommit the source's default")
	}
	if status&gomysql.SERVER_STATUS_NO_BACKSLASH_ESCAPED != 0 {
		diffs = append(diffs, "NO_BACKSLASH_ESCAPES in sql_mode")
		cons = append(cons, "a driver that escapes strings itself writes the first statement of a connection with backslash escapes the source "+
			"does not read as escapes: use server-side prepared statements, or start each connection with a statement that has no string argument")
	}
	return strings.Join(diffs, " and "), strings.Join(cons, "; ")
}

// warnSessionDefaults says, once per server and difference, that the source
// opens its sessions in another state than the port's handshake announces.
func warnSessionDefaults(logger *slog.Logger, id, server string, status uint16) {
	difference, consequence := sessionDefaultsDiffer(status)
	if difference == "" {
		return
	}
	if _, told := sessionDefaultsWarned.LoadOrStore(id+"\x00"+difference, true); told {
		return
	}
	logger.Warn("Engine Routing: the source opens its sessions with "+difference+", and the port's handshake tells every client autocommit on and backslash escapes; "+
		"the port reports the session's real state from the first answer on, which a driver that decided at connect does not read",
		"server", server, "sessions_open_with", difference, "consequence", consequence, "note", "logged once per server")
}

// killSourceThreads is console.Config.KillSourceThreads: the statements of
// routed connections that were just dropped are ended on the source, over
// one connection made as the port makes its own.
func killSourceThreads(ctx context.Context, dsn string, ssl config.SSL, ids []uint32) error {
	err := readrouter.KillThreads(ctx, dsn, ssl, ids, 10*time.Second)
	if _, refused := readrouter.AccountRefused(err); refused {
		return fmt.Errorf("the previous account can no longer log in to the source, so its statements could not be ended there: %w", err)
	}
	return err
}

// probeRouteAccount is console.Config.RouteAccountProbe: one login and one
// trivial statement through the forwarder the port uses, with the same TLS
// rule. It returns the error of the login as the source or the network gave
// it, not the error 2006 a client of the port would see.
func probeRouteAccount(ctx context.Context, dsn string, ssl config.SSL, timeout time.Duration) error {
	fw, err := readrouter.NewForwarder(dsn, ssl, readrouter.Policy{}, timeout)
	if err != nil {
		return err
	}
	defer fw.Close()
	var connectErr error
	fw.OnConnect = func(err error) { connectErr = err }
	if _, err := fw.Forward(ctx, "SELECT 1", &readrouter.BufferSink{}); err != nil {
		if connectErr != nil {
			return connectErr
		}
		return err
	}
	return nil
}

// routeAccountGrants is console.Config.RouteAccountGrants: SHOW GRANTS through
// the forwarder the port uses, logged in as the forwarding account.
func routeAccountGrants(ctx context.Context, dsn string, ssl config.SSL, timeout time.Duration) ([]string, error) {
	fw, err := readrouter.NewForwarder(dsn, ssl, readrouter.Policy{}, timeout)
	if err != nil {
		return nil, err
	}
	defer fw.Close()
	var connectErr error
	fw.OnConnect = func(err error) { connectErr = err }
	sink := &readrouter.BufferSink{}
	if _, err := fw.Forward(ctx, "SHOW GRANTS", sink); err != nil {
		if connectErr != nil {
			return nil, connectErr
		}
		return nil, err
	}
	lines := make([]string, 0, len(sink.Rows))
	for _, row := range sink.Rows {
		if len(row) == 0 {
			continue
		}
		switch v := row[0].(type) {
		case []byte:
			lines = append(lines, string(v))
		case string:
			lines = append(lines, v)
		}
	}
	return lines, nil
}

// accountLabel names the account the port logs in with: the server's
// forwarding account, the only one it ever uses (#2317).
func accountLabel(user string) string {
	return "the forwarding account " + user
}

// accountRefusedText is what the Connect page shows when the source turned
// the port's login away: the account, then MySQL's own error number and
// message. MySQL's message names user and client host and whether a
// password was sent, never the password.
func accountRefusedText(account string, err error) string {
	var me *gomysql.MyError
	if errors.As(err, &me) {
		return fmt.Sprintf("%s: MySQL error %d, %s", account, me.Code, me.Message)
	}
	return account
}

// forwardAddressUnavailable says, in the words the Connect page shows, that
// the forwarding account's DSN cannot be used.
func forwardAddressUnavailable(err error) string {
	return "the forwarding account's address cannot be forwarded to (" + strings.TrimPrefix(err.Error(), "source DSN: ") + ")"
}

// flashbackCreds authenticates the flashback port on the shared console token
// alone: every username is accepted at the handshake (so the error code cannot
// enumerate servers), and the target server is validated AFTER the handshake in
// bindFlashbackHandler via console.Server.ResolveFlashback. It reads srv.Token()
// live rather than snapshotting it.
type flashbackCreds struct {
	srv *console.Server
	// authMethod mirrors flashbackConfig.AuthMethod ("" = native) — the
	// plugin the returned Credential advertises must match the one the
	// port's *server.Server was built with, or go-mysql auth-switches
	// every client.
	authMethod string
	// admin is the web console's login on the port, nil when there is none.
	admin *adminLogin
}

// GetCredential implements server.AuthenticationHandler. It returns the port's
// own passwords (the token, the generated password) for EVERY username, so
// auth turns on them alone — deciding username validity here would leak which
// usernames name a real server through the handshake's error code
// (unknown-user vs bad-password), letting an unauthenticated client enumerate
// monitored servers; the target server is validated AFTER the handshake
// instead (bindFlashbackHandler). A username that is a server's application
// login also gets that login's password, and only that one: a login password
// opens its own username alone, which resolves to its own server alone
// (console.Server.FlashbackPasswordsFor). An unknown username and a wrong
// password still answer alike. found=false with no port password is defence
// in depth behind serveFlashback's startup guard: nothing may authorise a
// passwordless MySQL handshake, and a login never opens a closed port.
func (f flashbackCreds) GetCredential(username string) (server.Credential, bool, error) {
	cred, found, _, err := f.credentialWithLogin(username)
	return cred, found, err
}

// credentialWithLogin is GetCredential that also says which server's
// application login password the credential offers ("" when none). Both come
// from ONE reading of the registry: handleFlashbackConn binds a connection
// authenticated with a login password to exactly that server, never to what
// the username resolves to later, so a login changed, moved or removed
// between the password check and the binding cannot open another server.
//
// Login passwords are offered only under mysql_native_password, which checks
// the stored list on every handshake. caching_sha2_password (and
// sha256_password) let go-mysql accept a user's last good password from its
// own cache without asking again, so a rotated or moved login would keep
// opening its username: under those methods logins are not offered at all.
func (f flashbackCreds) credentialWithLogin(username string) (server.Credential, bool, string, error) {
	plugin := f.authMethod
	if plugin == "" {
		plugin = gomysql.AUTH_NATIVE_PASSWORD
	}
	// The monitor login's username is the monitor's alone: its password and
	// nothing else, decided in this same reading (console.MonitorPasswordFor).
	// Native only, for the same reason as application logins.
	if mp, ok, err := f.srv.MonitorPasswordFor(username); err != nil || ok {
		if err != nil || plugin != gomysql.AUTH_NATIVE_PASSWORD {
			return server.Credential{}, false, "", nil
		}
		return server.Credential{Passwords: []string{mp}, AuthPluginName: plugin}, true, console.MonitorLoginKey, nil
	}
	// The web console's login (#3257): its password is checked by the
	// console, through the port's authentication provider (shim.AdminAuth),
	// and over TLS only. Offered while the port is turned off too: it is the
	// one login the port then takes, for replication statements alone.
	if f.admin != nil && f.admin.isAdmin(username) {
		return shim.AdminCredential(), true, console.AdminLoginKey, nil
	}
	// Read per handshake, so a password replaced in the web interface is the
	// one the next client needs.
	passwords, loginServer := f.srv.FlashbackPasswordsFor(username)
	if plugin != gomysql.AUTH_NATIVE_PASSWORD && loginServer != "" {
		passwords, loginServer = passwords[:len(passwords)-1], ""
	}
	if len(passwords) == 0 {
		if f.admin != nil && len(f.srv.FlashbackPasswords()) == 0 {
			// The port is off and listens for the console's login alone (#3257):
			// every username takes the admin's path, and is refused the way a
			// wrong admin password is (shim.AdminAuth.Decoy).
			return shim.AdminCredential(), true, "", nil
		}
		return server.Credential{}, false, "", nil
	}
	return server.Credential{Passwords: passwords, AuthPluginName: plugin}, true, loginServer, nil
}

// loginCredentialer is what connCreds needs from the port's credentials:
// the login server behind the passwords it offers. connCreds calls it INSTEAD
// of GetCredential: a wrapper of flashbackCreds that changes GetCredential
// must change credentialWithLogin too, or the promoted one bypasses it.
type loginCredentialer interface {
	credentialWithLogin(username string) (server.Credential, bool, string, error)
}

// connCreds is one connection's credentials: it remembers which server's
// application login password its handshake was offered (go-mysql asks once
// per handshake), for bindFlashbackHandler to bind to.
type connCreds struct {
	server.AuthenticationHandler
	loginServer string
}

func (c *connCreds) GetCredential(username string) (server.Credential, bool, error) {
	lc, ok := c.AuthenticationHandler.(loginCredentialer)
	if !ok {
		return c.AuthenticationHandler.GetCredential(username)
	}
	cred, found, loginServer, err := lc.credentialWithLogin(username)
	c.loginServer = loginServer
	return cred, found, err
}

// OnAuthSuccess and OnAuthFailure are server.AuthenticationHandler lifecycle
// hooks; this port needs neither (routing happens in bindFlashbackHandler,
// failure logging in handleFlashbackConn).
func (flashbackCreds) OnAuthSuccess(*server.Conn) error  { return nil }
func (flashbackCreds) OnAuthFailure(*server.Conn, error) {}

// routingHandler is the go-mysql Handler passed to NewCustomizedConn before the
// authenticated username (and thus the target server) is known. Its inner
// *shim.Handler is set by bindFlashbackHandler once the handshake completes; if
// routing failed, fail carries the typed error returned on the first command.
// Every command goes to the bound handler (or is refused while none is
// bound); server.EmptyHandler is embedded for the interface alone.
type routingHandler struct {
	server.EmptyHandler
	inner *shim.Handler
	fail  error
	// monitor: the connection was opened with the port's monitor login
	// (bindFlashbackHandler). It is bound to no server and answers only
	// monitorAnswer's statements and PING.
	monitor bool
	// failPing: flashbackConfig.FailedBindFailsPing.
	failPing bool
	// onPanic, when set, is run after a panic on this connection's
	// goroutine (flashbackConnPanicked).
	onPanic func()
	// user and loginServer are what the connection is bound to now: the
	// username, and the server whose application login password opened it
	// ("" when none). credentials and rebind serve COM_CHANGE_USER and
	// COM_RESET_CONNECTION (UserChanger); untrack ends the current binding's
	// tracking. All set by handleFlashbackConn.
	user, loginServer string
	// epoch is the login epoch the current binding's credential was read
	// under; loginEpochNow reads the current one (console.Server.LoginEpoch).
	epoch         uint64
	loginEpochNow func() uint64
	// currentDB is the database the client chose through this proxy
	// (COM_INIT_DB, the handshake's, or a change of user's). A reset keeps
	// the database, as MySQL does, and reads it from the bound handler when
	// there is one, because a USE sent as statement text reaches only that
	// handler; currentDB is what a reset uses while nothing is bound.
	currentDB   string
	credentials func(user string) (server.Credential, bool, any)
	rebind      func(user, schema string, t changeTicket) error
	untrack     func()
	// pendingDB holds a default schema the client sent in the handshake
	// (CLIENT_CONNECT_WITH_DB): go-mysql invokes UseDB DURING the handshake,
	// before bindFlashbackHandler binds inner. Stashing it (and returning nil)
	// lets the handshake complete instead of failing it; bindFlashbackHandler
	// replays it onto the real handler. Without this, any client that connects
	// with a default schema (mysql -D, a DSN /db path, JDBC) is rejected before
	// auth even runs.
	pendingDB string
	// collation is the collation number the client asked for, which a
	// bound forwarder opens its session under (#2810): the handshake's,
	// then a COM_CHANGE_USER's. globalSession: the last thing that set it
	// was a COM_RESET_CONNECTION, which leaves the source's session under
	// the server's global character sets.
	collation     uint16
	globalSession bool
	// terminal: the client named itself the mysql client or MySQL Shell in
	// its connection attributes (shim.TerminalClient), read once after the
	// handshake. Every handler bound for the connection, after a change of
	// user too, puts the note of who answered on each statement (#3435).
	terminal bool
	// admin is the console session of a connection opened with the web
	// console's login (#3257), nil on any other: such a connection answers
	// adminAnswer alone. adminDiag is what SHOW WARNINGS lists after its last
	// statement.
	admin     *adminSession
	adminDiag []adminNote
	// adminVia is the port's console login, which asks the web interface
	// what an admin connection's statements need; nil on any other.
	adminVia *adminLogin
	// replication refuses the replication statements that change something,
	// on every connection, before anything else reads them (#3257,
	// replica_gate.go).
	replication replicationGate
}

// changeTicket is what a change of user's credential opens: the server whose
// application login password it offered ("" when none) and the login epoch
// read before it (console.Server.LoginEpoch).
type changeTicket struct {
	loginServer string
	epoch       uint64
}

// ChangeUserCredential implements shim.UserChanger.
func (r *routingHandler) ChangeUserCredential(user string) (server.Credential, bool, any) {
	if r.credentials == nil {
		return server.Credential{}, false, nil
	}
	return r.credentials(user)
}

// ChangeUser implements shim.UserChanger: the connection is bound to user as
// a new connection with ticket's credential would be.
func (r *routingHandler) ChangeUser(user, schema string, ticket any) error {
	r.replication.reset()
	t, ok := ticket.(changeTicket)
	if !ok || r.rebind == nil {
		return gomysql.NewError(gomysql.ER_UNKNOWN_COM_ERROR, "changing the user of this connection is not supported")
	}
	return r.rebind(user, schema, t)
}

// ChangeUserCollation implements shim.CollationChanger: the next binding
// opens its session under the collation the change of user carried.
func (r *routingHandler) ChangeUserCollation(id uint16) {
	r.collation, r.globalSession = id, false
}

// ResetConnection implements shim.UserChanger: the connection is bound
// afresh to its user and the server it opened, with the login epoch as it is
// now, so a login revoked since refuses it.
func (r *routingHandler) ResetConnection() error {
	r.replication.reset()
	if r.admin != nil {
		// Bound to nothing: a reset leaves the console session as it is
		// and forgets the last refusal, as MySQL clears its diagnostics.
		r.adminDiag = nil
		return nil
	}
	if r.rebind == nil || r.credentials == nil {
		return gomysql.NewError(gomysql.ER_UNKNOWN_COM_ERROR, "resetting this connection is not supported")
	}
	// A reset asks for no password, so it must not re-open what a
	// password would no longer open. Nothing authenticates the user any
	// more (the port turned off, say): refused. Opened with an application
	// login or the monitor login, and ANY login changed since its credential
	// was read: refused,
	// because a connection whose binding failed was never tracked, so a
	// rotated or revoked login did not close it, and this is where it would
	// come back. The client reconnects with the password in force.
	_, found, ticket := r.credentials(r.user)
	t := ticket.(changeTicket)
	if !found {
		return gomysql.NewError(gomysql.ER_ACCESS_DENIED_ERROR, "this connection's user is not accepted any more; reconnect")
	}
	if r.loginServer != "" && (t.loginServer != r.loginServer || r.loginEpochNow == nil || r.loginEpochNow() != r.epoch) {
		return gomysql.NewError(gomysql.ER_ACCESS_DENIED_ERROR, "an application login changed since this connection logged in; reconnect")
	}
	t.loginServer = r.loginServer
	// Tracked under the epoch the connection's credential was read with,
	// not a fresh one: equal here, by the check above.
	t.epoch = r.epoch
	// The database the bound handler is on: a USE sent as statement text
	// changes it without passing through UseDB here. currentDB only while
	// nothing is bound (a failed binding keeps what the client asked for).
	db := r.currentDB
	if r.inner != nil {
		db = r.inner.CurrentDB()
	}
	// The source's own reset leaves the session's character sets at the
	// server's global values, not the handshake's (#2810).
	r.globalSession = true
	return r.rebind(r.user, db, t)
}

func (r *routingHandler) UseDB(dbName string) error {
	switch {
	case r.monitor:
		return errMonitorOnly
	case r.inner != nil:
		err := r.inner.UseDB(dbName)
		if err == nil {
			r.currentDB = dbName
		}
		return err
	case r.fail != nil:
		// Routing failed after the handshake; reject a later USE too so the
		// failure is consistent across commands.
		return r.fail
	default:
		// Pre-bind: go-mysql calls UseDB during the handshake, before inner is
		// set. Stash it (bindFlashbackHandler replays it) and let the handshake
		// complete rather than aborting the connection.
		r.pendingDB, r.currentDB = dbName, dbName
		return nil
	}
}

// SessionStatus is the state of the client's session in MySQL's status flags
// (#2110), which the Session puts on every answer: the bound handler's, and a
// new session's (autocommit) while none is bound.
func (r *routingHandler) SessionStatus() uint16 {
	if r.inner == nil {
		return gomysql.SERVER_STATUS_AUTOCOMMIT
	}
	return r.inner.SessionStatus()
}

// SourceLost and PingSource are the bound handler's (the session on the
// source of a routed connection: once it is lost every command answers
// 2006, and a PING is the source's to answer). With nothing bound there is
// no such session.
func (r *routingHandler) SourceLost(statement bool) error {
	if r.inner == nil {
		return nil
	}
	return r.inner.SourceLost(statement)
}

func (r *routingHandler) PingSource() error {
	if r.monitor {
		return nil
	}
	if r.inner == nil {
		if r.failPing {
			return r.fail
		}
		return nil
	}
	return r.inner.PingSource()
}

// ReleaseResult forwards to the bound handler: shim.Session calls it once a
// command's answer is written, and the handler that counted the result is
// the inner one (#2241).
func (r *routingHandler) ReleaseResult() {
	if r.inner != nil {
		r.inner.ReleaseResult()
	}
}

func (r *routingHandler) HandleQuery(query string) (*gomysql.Result, error) {
	if r.admin != nil {
		return r.adminAnswer(query)
	}
	// First, on every kind of connection: a replication statement that
	// changes something never reaches the copy, the read-only screen or the
	// source (#3257).
	if res, handled, err := r.replication.screen(query); handled {
		return res, err
	}
	if r.monitor {
		return monitorAnswer(query)
	}
	if r.inner == nil {
		return nil, r.unresolved()
	}
	return r.inner.HandleQuery(query)
}

// Prepared statements (#2036) go to the bound handler like queries do; the
// embedded EmptyHandler's own versions refuse them and write the statement
// and its arguments to the process log, which nothing here should do.
func (r *routingHandler) HandleStmtPrepare(query string) (int, int, any, error) {
	if r.admin != nil {
		return 0, 0, nil, adminPrepare(query)
	}
	if err := r.replication.screenPrepare(query); err != nil {
		return 0, 0, nil, err
	}
	if r.inner == nil {
		return 0, 0, nil, r.unresolved()
	}
	return r.inner.HandleStmtPrepare(query)
}

func (r *routingHandler) HandleStmtExecute(context any, query string, args []any) (*gomysql.Result, error) {
	if r.inner == nil {
		return nil, r.unresolved()
	}
	return r.inner.HandleStmtExecute(context, query, args)
}

func (r *routingHandler) HandleStmtClose(context any) error {
	if r.inner == nil {
		return nil
	}
	return r.inner.HandleStmtClose(context)
}

// HandleFieldList and HandleOtherCommand go to the bound handler, which
// answers them as the embedded EmptyHandler does without writing a line per
// command to the process log at INFO (#3437). With nothing bound the answer
// is the same refusal.
func (r *routingHandler) HandleFieldList(table, wildcard string) ([]*gomysql.Field, error) {
	if r.inner == nil {
		return nil, shim.FieldListRefusal()
	}
	return r.inner.HandleFieldList(table, wildcard)
}

func (r *routingHandler) HandleOtherCommand(cmd byte, data []byte) error {
	if r.inner == nil {
		return shim.OtherCommandRefusal(cmd)
	}
	return r.inner.HandleOtherCommand(cmd, data)
}

func (r *routingHandler) unresolved() error {
	if r.admin != nil {
		return errAdminOnly
	}
	if r.monitor {
		return errMonitorOnly
	}
	if r.fail != nil {
		return r.fail
	}
	return gomysql.NewError(gomysql.ER_UNKNOWN_ERROR, "flashback: no server bound to this connection")
}

// isFlashbackProbe reports whether a handshake error is a bare TCP probe
// (health check / port scan) that closed before completing — logged at Debug
// rather than Warn. Mirrors the `bintrail shim` command's classifyHandshakeErr
// probe arm (internal/cli/shim.go) without the ProxySQL-monitor aggregator,
// which does not apply to an embedded loopback port.
func isFlashbackProbe(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, gomysql.ErrBadConn)
}

const (
	initialFlashbackBackoff = 100 * time.Millisecond
	maxFlashbackBackoff     = 5 * time.Second
)

// nextFlashbackBackoff doubles the accept-retry sleep up to a cap; the zero
// value seeds the first retry. Keeps a wedged listener from spinning the CPU or
// flooding the log without delaying a SIGTERM more than the cap.
func nextFlashbackBackoff(current time.Duration) time.Duration {
	if current <= 0 {
		return initialFlashbackBackoff
	}
	if next := current * 2; next < maxFlashbackBackoff {
		return next
	}
	return maxFlashbackBackoff
}

// closeListener closes ln if there is one (tests pass nil to reach the
// password guard without binding).
func closeListener(ln net.Listener) error {
	if ln == nil {
		return nil
	}
	return ln.Close()
}

// flashbackControl opens and closes the port while the daemon runs, so the
// web interface can turn it on and off (#2101). It is console.FlashbackController.
// One port at a time: each run serves on its own child of the daemon context,
// and cancelling that child closes the listener and its connections.
type flashbackControl struct {
	ctx context.Context
	srv *console.Server
	cfg flashbackConfig
	// cfgErr is a startup setting that makes the port unservable (the read
	// routing flags contradict each other). It refuses every open, with the
	// reason, instead of stopping a daemon whose port may never be turned on.
	cfgErr error

	mu     sync.Mutex
	addr   string // as asked for; "" = closed
	bound  net.Addr
	cancel context.CancelFunc
	done   chan struct{}
	ln     *closeOnceListener
	// draining: runs told to stop whose connections outlasted the wait.
	draining []chan struct{}
}

// Apply makes the port listen on listen, or closes it when listen is empty.
// The new address is bound before the old one is given up, so a refused
// address leaves the port, and every client connected to it, untouched. The
// one case that cannot be done in that order is a change of host on the same
// port number: there the old listener goes first, and comes back if the new
// one is refused.
func (c *flashbackControl) Apply(listen string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if listen == c.addr {
		return nil
	}
	if listen == "" {
		c.stopLocked(flashbackStopWait)
		return nil
	}
	if c.cfgErr != nil {
		return c.cfgErr
	}
	if was := c.addr; was != "" && samePort(was, listen) {
		c.stopLocked(flashbackStopWait)
		ln, err := net.Listen("tcp", listen)
		if err != nil {
			if old, oldErr := net.Listen("tcp", was); oldErr == nil {
				c.serveLocked(was, old)
			} else {
				slog.Warn("flashback port could not be reopened on its previous address; it is closed", "listen", was, "error", oldErr)
			}
			return fmt.Errorf("cannot bind %s: %w", listen, err)
		}
		c.serveLocked(listen, ln)
		return nil
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return fmt.Errorf("cannot bind %s: %w", listen, err)
	}
	c.stopLocked(flashbackStopWait)
	c.serveLocked(listen, ln)
	return nil
}

// Listening is the address the port is serving on now, as it was asked for;
// empty when it is closed. After a failed Apply this is the truth to report.
func (c *flashbackControl) Listening() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.addr
}

// samePort reports two host:port addresses naming the same port number.
func samePort(a, b string) bool {
	_, pa, errA := net.SplitHostPort(a)
	_, pb, errB := net.SplitHostPort(b)
	return errA == nil && errB == nil && pa == pb
}

// flashbackStopWait bounds how long a change made from the web interface
// waits for the old port's connections to end. Cancelling closes the listener
// and every socket at once; the wait is for statements to notice. One that
// does not must not hold the request, and the changes queued behind it, for
// as long as it runs. Shutdown waits without a bound (Close).
const flashbackStopWait = 10 * time.Second

// closeOnceListener makes every Close of the port's listener wait for the
// first one to finish (#2149). A plain net.Listener does not: its Accept
// returns net.ErrClosed as soon as Close has STARTED, while the socket itself
// is released only when that Close returns. A stop that waited for the accept
// loop alone could answer "off" while the kernel still completed connections
// on the port. With this wrapper the stopper's own Close returns only once
// the socket is gone, whichever goroutine got there first.
type closeOnceListener struct {
	net.Listener
	once sync.Once
	err  error
}

func (l *closeOnceListener) Close() error {
	l.once.Do(func() { l.err = l.Listener.Close() })
	return l.err
}

func (c *flashbackControl) serveLocked(addr string, ln net.Listener) {
	ctx, cancel := context.WithCancel(c.ctx)
	done := make(chan struct{})
	wrapped := &closeOnceListener{Listener: ln}
	go func() {
		defer close(done)
		if err := serveFlashback(ctx, c.srv, wrapped, c.cfg); err != nil {
			slog.Warn("flashback port exited with error", "error", err)
		}
	}()
	c.addr, c.bound, c.cancel, c.done, c.ln = addr, ln.Addr(), cancel, done, wrapped
}

// stopLocked closes the port and waits up to wait for its connections (0 =
// until they are gone). A run still draining when the wait ends is kept for
// Close to wait on.
//
// The listening socket is closed HERE, before any wait and whatever the wait
// ends in: when stopLocked returns, a new connection to the port is refused
// by the kernel (#2149), and the same port number can be bound again at once
// (Apply's same-port move). Connections the port had already accepted are
// closed through the cancelled context; those are what the wait is for.
func (c *flashbackControl) stopLocked(wait time.Duration) {
	if c.cancel == nil {
		return
	}
	c.cancel()
	_ = c.ln.Close()
	done := c.done
	c.addr, c.bound, c.cancel, c.done, c.ln = "", nil, nil, nil, nil
	if wait <= 0 {
		<-done
		return
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
		slog.Warn("flashback port closed; some of its connections are still ending", "waited", wait)
		c.draining = append(c.draining, done)
	}
}

// Close stops the port and waits for its connections: the daemon's shutdown
// drain.
func (c *flashbackControl) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopLocked(0)
	for _, d := range c.draining {
		<-d
	}
	c.draining = nil
}

// boundAddr is the address actually listened on (an ephemeral port resolved).
func (c *flashbackControl) boundAddr() net.Addr {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bound
}

// changeUserCredential is the credential a COM_CHANGE_USER to user is checked
// against, with the ticket its binding uses: the handshake's rule
// (connCreds, bindFlashbackHandler), epoch read before the credential. The
// web console's login is never one (#3257): the console checks it, on a new
// connection only, and a change of user does not go through that check.
func changeUserCredential(creds server.AuthenticationHandler, epoch uint64, user string) (server.Credential, bool, any) {
	lc := &connCreds{AuthenticationHandler: creds}
	cred, found, _ := lc.GetCredential(user)
	if lc.loginServer == console.AdminLoginKey {
		return server.Credential{}, false, nil
	}
	return cred, found, changeTicket{loginServer: lc.loginServer, epoch: epoch}
}
