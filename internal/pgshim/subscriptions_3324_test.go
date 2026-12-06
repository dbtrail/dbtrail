package pgshim

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3324 views: the admin's connection lists each PostgreSQL server dbtrail
// captures as a subscription, with PostgreSQL's columns, and no password.

// subsFixture holds what breaks a listing: a name with capitals and quotes,
// a publication with a blank, values libpq must quote, no slot, a failure.
var subsFixture = []Subscription{
	{Name: "zeta", Owner: "console", Enabled: false, Host: "db.internal", Port: "5432", User: "dbtrail", Database: "shop",
		Slot: "bintrail_shop", Publication: "bintrail_pub", State: "stopped"},
	{Name: `My "Srv"`, Owner: "console", Enabled: true, Host: "10.0.0.5", Port: "5433", User: "o'brien", Database: `we ird\db`,
		Publication: "my pub", State: "failed", LastError: "connection refused"},
}

func subsPort(t *testing.T, subs func(context.Context) ([]Subscription, *Error)) *pgx.Conn {
	t.Helper()
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	addr := adminPort(t, &adminFake{subs: subs}, cfg, nil)
	conn, err := adminConnect(t, addr, "console", adminPassword, "sslmode=require", nil)
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

func fixedSubs(list []Subscription) func(context.Context) ([]Subscription, *Error) {
	return func(context.Context) ([]Subscription, *Error) { return list, nil }
}

// queryAll runs q in mode and returns its columns (name:OID) and rows as
// text, NULL as "NULL".
func queryAll(t *testing.T, conn *pgx.Conn, q string, mode pgx.QueryExecMode) (cols []string, rows [][]string) {
	t.Helper()
	// Text results in both protocols, so a row reads the same either way;
	// the extended one still describes each column's type.
	r, err := conn.Query(context.Background(), q, mode, pgx.QueryResultFormats{pgx.TextFormatCode})
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer r.Close()
	for _, fd := range r.FieldDescriptions() {
		cols = append(cols, fmt.Sprintf("%s:%d", fd.Name, fd.DataTypeOID))
	}
	for r.Next() {
		var row []string
		for _, raw := range r.RawValues() {
			if raw == nil {
				row = append(row, "NULL")
			} else {
				row = append(row, string(raw))
			}
		}
		rows = append(rows, row)
	}
	if err := r.Err(); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return cols, rows
}

var bothModes = []pgx.QueryExecMode{pgx.QueryExecModeSimpleProtocol, pgx.QueryExecModeDescribeExec}

func TestAdminSubscriptions_pgSubscription(t *testing.T) {
	conn := subsPort(t, fixedSubs(subsFixture))
	want := "[oid:26 subdbid:26 subskiplsn:3220 subname:19 subowner:26 subenabled:16 subbinary:16 substream:16 subtwophasestate:18 subdisableonerr:16 subconninfo:25 subslotname:19 subsynccommit:25 subpublications:1009]"
	for _, q := range []string{"SELECT * FROM pg_subscription", "select *\n  from PG_CATALOG.pg_subscription;"} {
		for _, mode := range bothModes {
			cols, rows := queryAll(t, conn, q, mode)
			if fmt.Sprint(cols) != want {
				t.Fatalf("%q: columns %v, want %s", q, cols, want)
			}
			if len(rows) != 2 || rows[0][3] != `My "Srv"` || rows[1][3] != "zeta" {
				t.Fatalf("%q: rows %v, want both, by name", q, rows)
			}
			first := rows[0]
			if got := first[10]; got != `host=10.0.0.5 port=5433 user='o\'brien' dbname='we ird\\db'` {
				t.Errorf("subconninfo %s", got)
			}
			if first[11] != "NULL" || rows[1][11] != "bintrail_shop" {
				t.Errorf("subslotname %s / %s, want NULL for none", first[11], rows[1][11])
			}
			if first[13] != `{"my pub"}` || rows[1][13] != "{bintrail_pub}" {
				t.Errorf("subpublications %s / %s", first[13], rows[1][13])
			}
			if first[5] != "t" || rows[1][5] != "f" {
				t.Errorf("subenabled %s / %s", first[5], rows[1][5])
			}
			if first[0] == rows[1][0] {
				t.Errorf("two subscriptions with one oid %s", first[0])
			}
		}
	}
	// The OID stays put between statements: a client may join on it.
	_, a := queryAll(t, conn, "SELECT * FROM pg_subscription", pgx.QueryExecModeSimpleProtocol)
	_, b := queryAll(t, conn, "SELECT * FROM pg_stat_subscription", pgx.QueryExecModeSimpleProtocol)
	if a[0][0] != b[0][0] {
		t.Errorf("pg_subscription.oid %s and pg_stat_subscription.subid %s differ", a[0][0], b[0][0])
	}
}

func TestAdminSubscriptions_pgStatSubscription(t *testing.T) {
	conn := subsPort(t, fixedSubs(subsFixture))
	want := "[subid:26 subname:19 pid:23 relid:26 received_lsn:3220 last_msg_send_time:1184 last_msg_receipt_time:1184 latest_end_lsn:3220 latest_end_time:1184]"
	for _, mode := range bothModes {
		cols, rows := queryAll(t, conn, "SELECT * FROM pg_stat_subscription", mode)
		if fmt.Sprint(cols) != want {
			t.Fatalf("columns %v, want %s", cols, want)
		}
		if len(rows) != 2 {
			t.Fatalf("rows %v", rows)
		}
		for _, r := range rows {
			for _, c := range r[2:] {
				if c != "NULL" {
					t.Errorf("row %v: no worker runs, every worker column is NULL", r)
				}
			}
		}
	}
	// pg_lsn and timestamptz are 8 bytes, as PostgreSQL describes them.
	r, err := conn.Query(context.Background(), "SELECT * FROM pg_stat_subscription")
	if err != nil {
		t.Fatal(err)
	}
	fds := r.FieldDescriptions()
	r.Close()
	if fds[4].DataTypeSize != 8 || fds[5].DataTypeSize != 8 {
		t.Errorf("received_lsn is %d bytes and last_msg_send_time %d, want 8 each", fds[4].DataTypeSize, fds[5].DataTypeSize)
	}
}

func TestAdminSubscriptions_status(t *testing.T) {
	conn := subsPort(t, fixedSubs(subsFixture))
	for _, q := range []string{"SHOW dbtrail.subscription_status", "show  DBTRAIL.SUBSCRIPTION_STATUS ;"} {
		for _, mode := range bothModes {
			cols, rows := queryAll(t, conn, q, mode)
			if fmt.Sprint(cols) != "[subname:19 enabled:16 state:25 last_error:25]" {
				t.Fatalf("%q: columns %v", q, cols)
			}
			if fmt.Sprint(rows) != `[[My "Srv" t failed connection refused] [zeta f stopped NULL]]` {
				t.Fatalf("%q: rows %v", q, rows)
			}
		}
	}
}

// What psql 15 to 18 send for \dRs and \dRs+ (testdata/subscription_3324,
// collected from each one against a server that says it is a 14, as this
// port does) is answered, with psql's column names.
func TestAdminSubscriptions_psql(t *testing.T) {
	conn := subsPort(t, fixedSubs(subsFixture))
	for major := 15; major <= psqlNewest; major++ {
		b, err := os.ReadFile(filepath.Join("testdata", "subscription_3324", fmt.Sprintf("psql%d.sql", major)))
		if err != nil {
			t.Fatal(err)
		}
		stmts := splitFixture(string(b))
		if len(stmts) != 2 {
			t.Fatalf("psql %d: %d statements in the fixture, want \\dRs and \\dRs+", major, len(stmts))
		}
		wantCols := []string{
			"[Name:19 Owner:19 Enabled:16 Publication:1009]",
			"[Name:19 Owner:19 Enabled:16 Publication:1009 Binary:16 Streaming:16 Synchronous commit:25 Conninfo:25]",
		}
		for i, q := range stmts {
			cols, rows := queryAll(t, conn, q, pgx.QueryExecModeSimpleProtocol)
			if fmt.Sprint(cols) != wantCols[i] {
				t.Fatalf("psql %d statement %d: columns %v, want %s", major, i, cols, wantCols[i])
			}
			if len(rows) != 2 || rows[0][0] != `My "Srv"` || rows[0][1] != "console" {
				t.Fatalf("psql %d statement %d: rows %v", major, i, rows)
			}
		}
	}
}

// splitFixture is the statements of a fixture file: separated by a line of
// "-- next", comment lines left out.
func splitFixture(s string) []string {
	var out []string
	for _, part := range strings.Split(s, "\n-- next\n") {
		var lines []string
		for _, l := range strings.Split(part, "\n") {
			if !strings.HasPrefix(l, "--") {
				lines = append(lines, l)
			}
		}
		if q := strings.TrimSpace(strings.Join(lines, "\n")); q != "" {
			out = append(out, q)
		}
	}
	return out
}

// No server is an empty listing with its columns, not an error.
func TestAdminSubscriptions_none(t *testing.T) {
	conn := subsPort(t, fixedSubs(nil))
	for _, q := range []string{"SELECT * FROM pg_subscription", "SELECT * FROM pg_stat_subscription", "SHOW dbtrail.subscription_status", psqlListSubscriptions} {
		cols, rows := queryAll(t, conn, q, pgx.QueryExecModeSimpleProtocol)
		if len(cols) == 0 || len(rows) != 0 {
			t.Errorf("%q: columns %v, rows %v; want the columns and no row", q, cols, rows)
		}
	}
}

// The host's error reaches the client as it is, and the connection stays.
func TestAdminSubscriptions_hostError(t *testing.T) {
	conn := subsPort(t, func(context.Context) ([]Subscription, *Error) {
		return nil, &Error{Code: "58000", Message: "the subscriptions cannot be read"}
	})
	ctx := context.Background()
	_, err := conn.Exec(ctx, "SELECT * FROM pg_subscription", pgx.QueryExecModeSimpleProtocol)
	if pe, ok := err.(*pgconn.PgError); !ok || pe.Code != "58000" || pe.Message != "the subscriptions cannot be read" {
		t.Fatalf("got %v, want the host's 58000", err)
	}
	if err := conn.Ping(ctx); err != nil {
		t.Fatalf("the connection did not outlive the error: %v", err)
	}
}

// With no Subscriptions the statements are refused like any other on the
// admin's connection.
func TestAdminSubscriptions_noSource(t *testing.T) {
	conn := subsPort(t, nil)
	for _, q := range []string{"SELECT * FROM pg_subscription", "SHOW dbtrail.subscription_status"} {
		if _, err := conn.Exec(context.Background(), q, pgx.QueryExecModeSimpleProtocol); pgCode(err) != "42501" {
			t.Errorf("%q: %v, want 42501", q, err)
		}
	}
}

// Only the listing's own statements: one that adds a condition, or names a
// column, is not answered as if it were the whole list.
func TestAdminSubscriptions_onlyTheseStatements(t *testing.T) {
	conn := subsPort(t, fixedSubs(subsFixture))
	for _, q := range []string{
		"SELECT * FROM pg_subscription WHERE subname = 'zeta'",
		"SELECT subname FROM pg_subscription",
		"SELECT * FROM pg_subscription; SELECT 1",
		"SHOW dbtrail.subscription_status_x",
	} {
		if _, err := conn.Exec(context.Background(), q, pgx.QueryExecModeSimpleProtocol); err == nil {
			t.Errorf("%q was answered", q)
		}
	}
}

// A server's connection does not answer them with the admin's list.
func TestAdminSubscriptions_otherConnections(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	called := false
	addr := adminPort(t, &adminFake{subs: func(context.Context) ([]Subscription, *Error) {
		called = true
		return subsFixture, nil
	}}, cfg, nil)
	other, err := adminConnect(t, addr, "app", portPassword, "sslmode=require", nil)
	if err != nil {
		t.Fatal(err)
	}
	// They take the path they took before, not the admin's: never its
	// refusal (42501) for want of a list, and the plain SELECT runs on the
	// copy as any statement there did.
	if _, err := other.Exec(context.Background(), "SELECT * FROM pg_subscription", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Errorf("another login, SELECT * FROM pg_subscription: %v, want it run as before", err)
	}
	for _, q := range []string{"SELECT * FROM pg_subscription", psqlListSubscriptions, "SHOW dbtrail.subscription_status"} {
		if _, err := other.Exec(context.Background(), q, pgx.QueryExecModeSimpleProtocol); pgCode(err) == "42501" {
			t.Errorf("another login, %q: %v, the admin's refusal", q, err)
		}
	}
	for _, q := range []string{"SELECT * FROM pg_subscription", psqlListSubscriptions, "SHOW dbtrail.subscription_status"} {
		r, err := other.Query(context.Background(), q, pgx.QueryExecModeSimpleProtocol)
		if err == nil {
			for _, fd := range r.FieldDescriptions() {
				if fd.Name == "subname" || fd.Name == "Name" {
					t.Errorf("%q on another login was answered as the admin's listing", q)
				}
			}
			for r.Next() {
				if v := r.RawValues(); len(v) > 0 && strings.Contains(string(v[0]), "Srv") {
					t.Errorf("%q on another login listed the admin's subscriptions", q)
				}
			}
			r.Close()
		}
	}
	if called {
		t.Fatal("another login read the subscriptions")
	}
}

func TestSubscriptionConnInfo(t *testing.T) {
	for _, c := range []struct {
		s    Subscription
		want string
	}{
		{Subscription{Host: "h", Port: "5432", User: "u", Database: "d"}, "host=h port=5432 user=u dbname=d"},
		{Subscription{Host: "h"}, "host=h"},
		{Subscription{}, ""},
		{Subscription{User: "a b", Database: `x'y\z`}, `user='a b' dbname='x\'y\\z'`},
		{Subscription{Database: "password=MARK"}, "dbname=password=MARK"},
	} {
		if got := c.s.connInfo(); got != c.want {
			t.Errorf("%+v: %q, want %q", c.s, got, c.want)
		}
	}
	for in, want := range map[string]string{"p": "{p}", "": "{}", "a b": `{"a b"}`, "NULL": `{"NULL"}`, `x"y`: `{"x\"y"}`, "a,b": `{"a,b"}`} {
		if got := (Subscription{Publication: in}).publications(); got != want {
			t.Errorf("publication %q: %s, want %s", in, got, want)
		}
	}
}
