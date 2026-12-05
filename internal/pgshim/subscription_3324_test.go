package pgshim

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// subLogin binds every connection to an executor that records what it ran
// and a Routed that records what the port's status was told.
type subLogin struct {
	echoLogin
	mu     sync.Mutex
	routed []string
}

func (l *subLogin) login(ctx context.Context, user, db string, password *Password, f func()) (*Binding, *Error) {
	b, err := l.echoLogin.login(ctx, user, db, password, f)
	if b != nil {
		b.Routed = func(n RouteNote) {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.routed = append(l.routed, n.Statement)
		}
	}
	return b, err
}

func dialSub(t *testing.T, l *subLogin, mode pgx.QueryExecMode) *pgx.Conn {
	t.Helper()
	addr := serveAddrCfg(t, Config{Login: l.login})
	cfg, err := pgx.ParseConfig(fmt.Sprintf("postgres://app:%s@%s/orders?sslmode=disable", portPassword, addr))
	if err != nil {
		t.Fatal(err)
	}
	cfg.DefaultQueryExecMode = mode
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

var subModes = map[string]pgx.QueryExecMode{
	"SimpleProtocol": pgx.QueryExecModeSimpleProtocol,
	"CacheStatement": pgx.QueryExecModeCacheStatement,
	"CacheDescribe":  pgx.QueryExecModeCacheDescribe,
	"DescribeExec":   pgx.QueryExecModeDescribeExec,
	"Exec":           pgx.QueryExecModeExec,
}

// Every connection gets 42501 with the port's DETAIL and HINT, in both
// protocols; nothing of the text reaches the copy or the port's status; the
// connection goes on.
func TestSubscriptionStatementsRefused(t *testing.T) {
	const pw = "MARCA3324"
	cases := []struct{ sql, msg string }{
		{"CREATE SUBSCRIPTION shop CONNECTION 'host=db user=rep password=" + pw + " dbname=app' PUBLICATION p", "permission denied to create subscription"},
		{"ALTER SUBSCRIPTION Shop CONNECTION 'password=" + pw + "'", "must be owner of subscription shop"},
		{"ALTER SUBSCRIPTION shop ENABLE", "must be owner of subscription shop"},
		{"DROP SUBSCRIPTION IF EXISTS shop", "must be owner of subscription shop"},
		{`DROP SUBSCRIPTION "Big Shop"`, "must be owner of subscription Big Shop"},
		{"SELECT 1; CREATE SUBSCRIPTION shop CONNECTION 'password=" + pw + "' PUBLICATION p", "permission denied to run a subscription statement"},
		{"SELECT 'remember to drop subscription shop'", "permission denied to run a subscription statement"},
		{"CREATE SUBSCRIPTION shop CONNECTION host=db password=" + pw + " PUBLICATION p", "permission denied to run a subscription statement"},
	}
	for name, mode := range subModes {
		t.Run(name, func(t *testing.T) {
			l := &subLogin{}
			conn := dialSub(t, l, mode)
			ctx := context.Background()
			for _, c := range cases {
				if mode != pgx.QueryExecModeSimpleProtocol && strings.Contains(c.sql, ";") {
					continue // one statement a Parse
				}
				_, err := conn.Exec(ctx, c.sql)
				var pe *pgconn.PgError
				if !errors.As(err, &pe) {
					t.Fatalf("%s: %v, want a PostgreSQL error", c.sql, err)
				}
				if pe.Code != "42501" || pe.Message != c.msg || pe.Detail == "" || pe.Hint == "" {
					t.Errorf("%s:\n got %s %q\n DETAIL %q\n HINT %q\n want 42501 %q with a DETAIL and a HINT", c.sql, pe.Code, pe.Message, pe.Detail, pe.Hint, c.msg)
				}
				if strings.HasPrefix(c.sql, "DROP") != strings.Contains(pe.Hint, "SELECT pg_drop_replication_slot('<slot>');") {
					t.Errorf("%s: the HINT says how to drop the slot only for DROP SUBSCRIPTION: %q", c.sql, pe.Hint)
				}
				if !strings.HasPrefix(c.sql, "DROP") && !strings.Contains(pe.Hint, "bintrail-console server add --flavor postgres,") {
					t.Errorf("%s: the HINT does not name the PostgreSQL add: %q", c.sql, pe.Hint)
				}
				if strings.HasPrefix(c.sql, "DROP") && !strings.Contains(pe.Hint, "bintrail-console server remove ") {
					t.Errorf("%s: the HINT does not say how to remove the server: %q", c.sql, pe.Hint)
				}
				if strings.Contains(pe.Message+pe.Detail+pe.Hint, pw) {
					t.Errorf("%s: the answer repeats the password", c.sql)
				}
				if strings.Contains(strings.ToLower(pe.Message+pe.Detail+pe.Hint), "mysql") {
					t.Errorf("%s: the answer names another database: %q %q %q", c.sql, pe.Message, pe.Detail, pe.Hint)
				}
				if err := conn.QueryRow(ctx, "SELECT 1").Scan(new(string)); err != nil {
					t.Fatalf("%s: the connection did not go on: %v", c.sql, err)
				}
			}
			for _, st := range l.statements() {
				if strings.Contains(strings.ToLower(st), "subscription") {
					t.Errorf("the copy was asked to run %q", st)
				}
			}
			l.mu.Lock()
			defer l.mu.Unlock()
			for _, st := range l.routed {
				if strings.Contains(strings.ToLower(st), "subscription") {
					t.Errorf("the port's status was told %q", st)
				}
			}
		})
	}
}

// In a transaction block the refusal fails the block, as PostgreSQL's
// own error does; ROLLBACK ends it.
func TestSubscriptionRefusalFailsTheBlock(t *testing.T) {
	conn := dialSub(t, &subLogin{}, pgx.QueryExecModeSimpleProtocol)
	ctx := context.Background()
	if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "DROP SUBSCRIPTION shop"); err == nil {
		t.Fatal("not refused")
	}
	if s := conn.PgConn().TxStatus(); s != 'E' {
		t.Fatalf("status %c, want E", s)
	}
	_, err := conn.Exec(ctx, "SELECT 1")
	var pe *pgconn.PgError
	if !errors.As(err, &pe) || pe.Code != "25P02" {
		t.Fatalf("a statement in the failed block: %v, want 25P02", err)
	}
	if _, err := conn.Exec(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if s := conn.PgConn().TxStatus(); s != 'I' {
		t.Fatalf("after ROLLBACK: %c", s)
	}
}

// The connection string as an argument: the Parse is refused, nothing is
// kept, and the Bind that carries the password is never read (the client's
// Sync ends the cycle).
func TestSubscriptionParseKeepsNothing(t *testing.T) {
	l := &subLogin{}
	conn := dialSub(t, l, pgx.QueryExecModeSimpleProtocol)
	ctx := context.Background()
	pc := conn.PgConn()
	res := pc.ExecParams(ctx, "CREATE SUBSCRIPTION s CONNECTION $1 PUBLICATION p", [][]byte{[]byte("password=MARCA3324")}, nil, nil, nil).Read()
	var pe *pgconn.PgError
	if !errors.As(res.Err, &pe) || pe.Code != "42501" {
		t.Fatalf("Parse with $1: %v", res.Err)
	}
	if _, err := pc.Prepare(ctx, "sub", "ALTER SUBSCRIPTION s DISABLE", nil); !errors.As(err, &pe) || pe.Code != "42501" {
		t.Fatalf("named Parse: %v", err)
	}
	r := pc.ExecPrepared(ctx, "sub", nil, nil, nil).Read()
	if !errors.As(r.Err, &pe) || pe.Code != "26000" {
		t.Fatalf("the refused statement was kept: %v", r.Err)
	}
}

// After the refused Parse, the client's Bind, Describe and Execute are
// discarded up to its Sync, as after any error of the extended protocol:
// the client sees one error, not one a message.
func TestSubscriptionParseRefusalSkipsToSync(t *testing.T) {
	conn := dialSub(t, &subLogin{}, pgx.QueryExecModeSimpleProtocol)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pc := conn.PgConn()
	fe := pc.Frontend()
	fe.Send(&pgproto3.Parse{Query: "CREATE SUBSCRIPTION s CONNECTION $1 PUBLICATION p"})
	fe.Send(&pgproto3.Bind{Parameters: [][]byte{[]byte("password=MARCA3324")}})
	fe.Send(&pgproto3.Describe{ObjectType: 'P'})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	if err := fe.Flush(); err != nil {
		t.Fatal(err)
	}
	if d, ok := ctx.Deadline(); ok {
		_ = pc.Conn().SetReadDeadline(d)
	}
	var got []string
	for {
		m, err := fe.Receive()
		if err != nil {
			t.Fatal(err)
		}
		switch m := m.(type) {
		case *pgproto3.ErrorResponse:
			got = append(got, "error "+m.Code)
		case *pgproto3.ReadyForQuery:
			got = append(got, "ready "+string(m.TxStatus))
		default:
			got = append(got, fmt.Sprintf("%T", m))
		}
		if _, ok := m.(*pgproto3.ReadyForQuery); ok {
			break
		}
	}
	if strings.Join(got, ", ") != "error 42501, ready I" {
		t.Fatalf("the client was sent %v, want one 42501 and ReadyForQuery", got)
	}
}

// A refused Parse into the unnamed statement ends the unnamed statement
// before it, as PostgreSQL's failed Parse does: the next Bind of the unnamed
// statement finds none (26000), never runs the one before.
func TestSubscriptionParseEndsTheUnnamedStatement(t *testing.T) {
	conn := dialSub(t, &subLogin{}, pgx.QueryExecModeSimpleProtocol)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pc := conn.PgConn()
	fe := pc.Frontend()
	if d, ok := ctx.Deadline(); ok {
		_ = pc.Conn().SetReadDeadline(d)
	}
	cycle := func(msgs ...pgproto3.FrontendMessage) []string {
		t.Helper()
		for _, m := range msgs {
			fe.Send(m)
		}
		fe.Send(&pgproto3.Sync{})
		if err := fe.Flush(); err != nil {
			t.Fatal(err)
		}
		var got []string
		for {
			m, err := fe.Receive()
			if err != nil {
				t.Fatal(err)
			}
			switch m := m.(type) {
			case *pgproto3.ErrorResponse:
				got = append(got, "error "+m.Code)
			case *pgproto3.ReadyForQuery:
				return got
			default:
				got = append(got, fmt.Sprintf("%T", m))
			}
		}
	}
	if got := cycle(&pgproto3.Parse{Query: "SELECT 1"}); strings.Join(got, ",") != "*pgproto3.ParseComplete" {
		t.Fatalf("Parse SELECT 1: %v", got)
	}
	if got := cycle(&pgproto3.Parse{Query: "DROP SUBSCRIPTION s"}); strings.Join(got, ",") != "error 42501" {
		t.Fatalf("Parse DROP SUBSCRIPTION: %v", got)
	}
	if got := cycle(&pgproto3.Bind{}, &pgproto3.Execute{}); strings.Join(got, ",") != "error 26000" {
		t.Fatalf("a Bind of the unnamed statement after the refused Parse: %v, want 26000", got)
	}
}

// A refused message megabytes long is not read whole again for the
// refusal's words: what the refusal costs stays a few times the text.
func TestSubscriptionRefusalMemory(t *testing.T) {
	q := "DROP SUBSCRIPTION s; SELECT * FROM t WHERE id IN (" + strings.Repeat("1,", 8<<20) + "1)"
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	e := subscriptionRefusal(q)
	runtime.ReadMemStats(&after)
	if e == nil || e.Code != "42501" {
		t.Fatalf("not refused: %v", e)
	}
	perByte := float64(after.TotalAlloc-before.TotalAlloc) / float64(len(q))
	t.Logf("%d MB: %.2f bytes allocated a byte", len(q)>>20, perByte)
	if perByte > 4 {
		t.Errorf("%.2f bytes allocated for each byte of the text, want at most 4", perByte)
	}
}

// The DROP refusal names the server to remove as a shell reads it back.
func TestShellWord(t *testing.T) {
	for in, want := range map[string]string{
		"shop": "shop", "shop-1.eu_2": "shop-1.eu_2", "Big Shop": "'Big Shop'", "it's": `'it'\''s'`, "": "''", "ñandú": "'ñandú'",
	} {
		if got := shellWord(in); got != want {
			t.Errorf("shellWord(%q) = %s, want %s", in, got, want)
		}
	}
}

// What a client sees, generated from the port's own answers: run with -v.
func TestSubscriptionRefusalTexts(t *testing.T) {
	for _, q := range []string{
		"CREATE SUBSCRIPTION shop CONNECTION 'host=db password=x' PUBLICATION p",
		"ALTER SUBSCRIPTION shop DISABLE",
		"DROP SUBSCRIPTION shop",
		`DROP SUBSCRIPTION "Big Shop"`,
		"SELECT 1; DROP SUBSCRIPTION shop",
		"SELECT 'drop subscription shop'",
	} {
		e := subscriptionRefusal(q)
		if e == nil {
			t.Fatalf("%s: not refused", q)
		}
		t.Logf("\n%s\nERROR:  %s\nDETAIL:  %s\nHINT:  %s", q, e.Message, e.Detail, e.Hint)
	}
	if e := subscriptionRefusal("SELECT * FROM subscription"); e != nil {
		t.Fatalf("a table called subscription is refused: %s", e.Message)
	}
}
