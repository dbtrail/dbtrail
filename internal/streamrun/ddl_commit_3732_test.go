package streamrun

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/parser"
)

// #3732: which table's lock says the statement has committed.
func TestDDLCommitTable_3732(t *testing.T) {
	names := func(n ...string) (out []event.DDLTable) {
		for _, x := range n {
			out = append(out, event.DDLTable{Schema: "shop", Table: x})
		}
		return out
	}
	for _, tc := range []struct {
		name string
		ev   parser.Event
		want string
	}{
		{"create", parser.Event{DDLType: parser.DDLCreateTable, Schema: "shop", Table: "a"}, "shop.a"},
		{"create or replace", parser.Event{DDLType: parser.DDLReplaceTable, Schema: "shop", Table: "a"}, "shop.a"},
		{"alter", parser.Event{DDLType: parser.DDLAlterTable, Schema: "shop", Table: "a"}, "shop.a"},
		{"rename: a name it gives", parser.Event{DDLType: parser.DDLRenameTable, Schema: "shop", Table: "a", DDLTables: names("a", "b", "c", "a")}, "shop.b"},
		{"rename whose names were not read", parser.Event{DDLType: parser.DDLRenameTable, Schema: "shop", Table: "a"}, ""},
		{"drop", parser.Event{DDLType: parser.DDLDropTable, Schema: "shop", Table: "a", DDLTables: names("a")}, ""},
		{"truncate", parser.Event{DDLType: parser.DDLTruncateTable, Schema: "shop", Table: "a"}, ""},
		{"no table read", parser.Event{DDLType: parser.DDLAlterTable, Schema: "shop"}, ""},
		{"no schema", parser.Event{DDLType: parser.DDLCreateTable, Table: "a"}, ""},
	} {
		schema, table, ok := ddlCommitTable(tc.ev)
		got := ""
		if ok {
			got = schema + "." + table
		}
		if got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

// #3732: the wait goes on while the lock is held, ends with any answer that
// needed the lock, and only a source that cannot be asked is an error.
func TestWaitForDDLCommit_3732(t *testing.T) {
	const show = "SHOW CREATE TABLE `shop`.`it``ems`"
	refused := func(n uint16) error { return &mysql.MySQLError{Number: n, Message: "refused"} }
	for _, tc := range []struct {
		name    string
		answers []error
		log     string // a warning it must hold; empty: none at all
		wantErr bool
	}{
		{name: "committed", answers: []error{nil}},
		{name: "still running, then committed", answers: []error{refused(1205), refused(1205), nil}, log: "waiting for a DDL statement"},
		{name: "table gone since", answers: []error{refused(1146)}},
		{name: "database gone since", answers: []error{refused(1049)}},
		{name: "a broken view now", answers: []error{refused(1356)}},
		{name: "no privilege", answers: []error{refused(1142)}, log: "could not wait"},
		{name: "connection lost", answers: []error{errors.New("connection reset")}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
			defer slog.SetDefault(prev)
			db, mock := definitionMock(t)
			mock.ExpectExec("SET SESSION lock_wait_timeout = 10").WillReturnResult(sqlmock.NewResult(0, 0))
			for _, a := range tc.answers {
				e := mock.ExpectExec(show)
				if a != nil {
					e.WillReturnError(a)
				} else {
					e.WillReturnResult(sqlmock.NewResult(0, 0))
				}
			}
			err := waitForDDLCommit(context.Background(), db, "shop", "it`ems")
			if (err != nil) != tc.wantErr {
				t.Fatalf("error %v, want one: %v", err, tc.wantErr)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Error(err)
			}
			if got := buf.String(); (tc.log == "") != (got == "") || !strings.Contains(got, tc.log) {
				t.Errorf("log %q, want %q", got, tc.log)
			}
			if n := db.Stats().OpenConnections; n != 0 {
				t.Errorf("%d connections kept, want the one with the changed session discarded", n)
			}
		})
	}
}

// Stopping capture ends the wait, as a cancellation and not as a failure.
func TestWaitForDDLCommitStops_3732(t *testing.T) {
	db, mock := definitionMock(t)
	mock.ExpectExec("SET SESSION lock_wait_timeout").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("SHOW CREATE TABLE").WillDelayFor(time.Minute).WillReturnResult(sqlmock.NewResult(0, 0))
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := waitForDDLCommit(ctx, db, "shop", "a"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %v, want the context's", err)
	}
}
