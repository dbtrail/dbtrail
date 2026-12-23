package streamrun

import (
	"bytes"
	"context"
	"database/sql"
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

const createItems = "CREATE TABLE `items` (\n  `id` int NOT NULL,\n  `n` int DEFAULT '7',\n  PRIMARY KEY (`id`),\n  KEY `ix_n` (`n`)\n) ENGINE=InnoDB"

func definitionMock(t *testing.T) (*sql.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db, mock
}

// #3757: the definition, then the position after it, on one connection
// whose read is bounded on the server too; the cases that record nothing or
// fail.
func TestReadTableDefinition_3757(t *testing.T) {
	ctx := context.Background()
	bound := func(mock sqlmock.Sqlmock) {
		mock.ExpectExec("SET SESSION lock_wait_timeout = 10").WillReturnResult(sqlmock.NewResult(0, 0))
	}
	t.Run("a table", func(t *testing.T) {
		db, mock := definitionMock(t)
		bound(mock)
		mock.ExpectQuery("SHOW CREATE TABLE `shop`.`it``ems`").
			WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("it`ems", createItems))
		mock.ExpectQuery("SHOW BINARY LOG STATUS").
			WillReturnRows(sqlmock.NewRows([]string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"}).AddRow("binlog.000007", 4242, "", "", ""))
		d, skip, err := readTableDefinition(ctx, db, "shop", "it`ems")
		if err != nil || skip != "" || d.text != createItems || d.file != "binlog.000007" || d.pos != 4242 || d.schema != "shop" || d.table != "it`ems" {
			t.Fatalf("= %+v, %q, %v", d, skip, err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
	})
	t.Run("MariaDB: the position from SHOW MASTER STATUS", func(t *testing.T) {
		db, mock := definitionMock(t)
		bound(mock)
		mock.ExpectQuery("SHOW CREATE TABLE").
			WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("items", createItems))
		mock.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnError(&mysql.MySQLError{Number: 1064})
		mock.ExpectQuery("SHOW MASTER STATUS").
			WillReturnRows(sqlmock.NewRows([]string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB"}).AddRow("mariadb-bin.000002", 77, "", ""))
		d, skip, err := readTableDefinition(ctx, db, "shop", "items")
		if err != nil || skip != "" || d.file != "mariadb-bin.000002" || d.pos != 77 {
			t.Fatalf("= %+v, %q, %v", d, skip, err)
		}
	})
	t.Run("the table is gone: a reason, no error", func(t *testing.T) {
		db, mock := definitionMock(t)
		bound(mock)
		mock.ExpectQuery("SHOW CREATE TABLE").WillReturnError(&mysql.MySQLError{Number: 1146})
		if _, skip, err := readTableDefinition(ctx, db, "shop", "items"); !strings.Contains(skip, "no longer exists") || err != nil {
			t.Fatalf("= %q, %v; want the reason", skip, err)
		}
	})
	t.Run("a view: a reason, no error", func(t *testing.T) {
		db, mock := definitionMock(t)
		bound(mock)
		mock.ExpectQuery("SHOW CREATE TABLE").
			WillReturnRows(sqlmock.NewRows([]string{"View", "Create View", "character_set_client", "collation_connection"}).AddRow("v", "CREATE VIEW v", "utf8mb4", "utf8mb4_0900_ai_ci"))
		if _, skip, err := readTableDefinition(ctx, db, "shop", "v"); !strings.Contains(skip, "view") || err != nil {
			t.Fatalf("= %q, %v; want the reason", skip, err)
		}
	})
	t.Run("a refused read is an error", func(t *testing.T) {
		db, mock := definitionMock(t)
		bound(mock)
		mock.ExpectQuery("SHOW CREATE TABLE").WillReturnError(&mysql.MySQLError{Number: 1142, Message: "SELECT command denied"})
		if _, skip, err := readTableDefinition(ctx, db, "shop", "items"); skip != "" || err == nil {
			t.Fatalf("= %q, %v; want an error", skip, err)
		}
	})
	t.Run("a lock wait the server ends is an error", func(t *testing.T) {
		db, mock := definitionMock(t)
		bound(mock)
		mock.ExpectQuery("SHOW CREATE TABLE").WillReturnError(&mysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded"})
		if _, _, err := readTableDefinition(ctx, db, "shop", "items"); err == nil {
			t.Fatal("want an error")
		}
	})
	t.Run("the bound cannot be set: no read", func(t *testing.T) {
		db, mock := definitionMock(t)
		mock.ExpectExec("SET SESSION lock_wait_timeout").WillReturnError(errors.New("connection reset"))
		if _, _, err := readTableDefinition(ctx, db, "shop", "items"); err == nil {
			t.Fatal("want an error")
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
	})
	t.Run("no position, no definition", func(t *testing.T) {
		db, mock := definitionMock(t)
		bound(mock)
		mock.ExpectQuery("SHOW CREATE TABLE").
			WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("items", createItems))
		mock.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnError(errors.New("connection reset"))
		mock.ExpectQuery("SHOW MASTER STATUS").WillReturnError(errors.New("connection reset"))
		if d, _, err := readTableDefinition(ctx, db, "shop", "items"); err == nil || d.text != "" {
			t.Fatalf("= %+v, %v; want an error and no text", d, err)
		}
	})
}

// Which tables a statement is read for, and what a failure does: said,
// nothing recorded, never an error to the hook.
func TestDefinitionRecorder_3757(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	var reads []string
	var readErr error
	var skip string
	r := definitionRecorder{
		read: func(_ context.Context, _ *sql.DB, schema, table string) (tableDefinition, string, error) {
			reads = append(reads, schema+"."+table)
			if readErr != nil || skip != "" {
				return tableDefinition{}, skip, readErr
			}
			return tableDefinition{schema: schema, table: table, text: createItems, file: "binlog.000001", pos: 9}, "", nil
		},
	}
	all := func(string, string) (bool, string) { return true, "" }
	none := func(string, string) (bool, string) { return false, "" }
	ctx := context.Background()
	alter := parser.Event{DDLType: parser.DDLAlterTable, Schema: "shop", Table: "items", EndPos: 5}
	for _, c := range []struct {
		name     string
		ev       parser.Event
		followed func(string, string) (bool, string)
	}{
		{"CREATE TABLE", parser.Event{DDLType: parser.DDLCreateTable, Schema: "shop", Table: "items"}, all},
		{"DROP TABLE", parser.Event{DDLType: parser.DDLDropTable, Schema: "shop", Table: "items", DDLTables: []event.DDLTable{{Schema: "shop", Table: "items"}}}, all},
		{"TRUNCATE TABLE", parser.Event{DDLType: parser.DDLTruncateTable, Schema: "shop", Table: "items"}, all},
		{"no schema", parser.Event{DDLType: parser.DDLAlterTable, Table: "items"}, all},
		{"no table", parser.Event{DDLType: parser.DDLAlterTable, Schema: "shop"}, all},
		{"a table capture does not follow", alter, none},
	} {
		if got := r.readFor(ctx, c.ev, c.followed); len(got) != 0 {
			t.Errorf("%s: read for %+v", c.name, got)
		}
	}
	if len(reads) != 0 {
		t.Fatalf("reads for statements that need none: %v", reads)
	}
	if got := r.readFor(ctx, alter, all); len(got) != 1 || got[0].text != createItems {
		t.Fatalf("ALTER TABLE: %+v", got)
	}
	// The swap an online schema change tool ends with: the new names are
	// read, each once, and only those capture follows.
	reads = nil
	swap := parser.Event{DDLType: parser.DDLRenameTable, Schema: "shop", Table: "items", DDLTables: []event.DDLTable{
		{Schema: "shop", Table: "items"}, {Schema: "shop", Table: "_items_del"},
		{Schema: "shop", Table: "_items_gho"}, {Schema: "shop", Table: "items"},
	}}
	got := r.readFor(ctx, swap, func(_, table string) (bool, string) { return !strings.HasPrefix(table, "_"), "" })
	if len(got) != 1 || got[0].table != "items" || strings.Join(reads, ",") != "shop.items" {
		t.Fatalf("RENAME swap: read %v, got %+v; want shop.items alone", reads, got)
	}

	readErr = errors.New("SELECT command denied")
	if got := r.readFor(ctx, alter, all); len(got) != 0 {
		t.Fatal("a failed read gave a definition")
	}
	if !strings.Contains(buf.String(), "could not read the table's definition") {
		t.Fatalf("a failed read was not said:\n%s", buf.String())
	}
	// A table in the filters that the snapshot after the statement lacks:
	// the reason is said, nothing is read.
	buf.Reset()
	reads = nil
	if got := r.readFor(ctx, alter, func(string, string) (bool, string) { return false, "renamed by it" }); len(got) != 0 || len(reads) != 0 ||
		!strings.Contains(buf.String(), "reason=\"renamed by it\"") {
		t.Fatalf("not followed with a reason: %+v, %v, said:\n%s", got, reads, buf.String())
	}
	readErr, skip = nil, "the name is a view now"
	buf.Reset()
	if got := r.readFor(ctx, alter, all); len(got) != 0 || !strings.Contains(buf.String(), "reason=\"the name is a view now\"") {
		t.Fatalf("a skipped read: %+v, said:\n%s", got, buf.String())
	}
	buf.Reset()
	r.record = func(*sql.DB, parser.Event, string, string, string, string, uint64) error {
		return errors.New("no schema_changes row for it")
	}
	r.store(alter, []tableDefinition{{schema: "shop", table: "items", text: createItems}})
	if !strings.Contains(buf.String(), "could not record the table's definition") {
		t.Fatalf("a failed write was not said:\n%s", buf.String())
	}
}

// One deadline for the whole statement: a read that uses it up leaves the
// other tables of a RENAME unread, and they are named.
func TestDefinitionRecorder_oneDeadline_3757(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	var reads int
	r := definitionRecorder{read: func(ctx context.Context, _ *sql.DB, schema, table string) (tableDefinition, string, error) {
		reads++
		<-ctx.Done() // the first read spends the whole budget
		return tableDefinition{}, "", ctx.Err()
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	ev := parser.Event{DDLType: parser.DDLRenameTable, DDLTables: []event.DDLTable{
		{Schema: "shop", Table: "a"}, {Schema: "shop", Table: "a2"},
		{Schema: "shop", Table: "b"}, {Schema: "shop", Table: "b2"},
		{Schema: "shop", Table: "c"}, {Schema: "shop", Table: "c2"},
	}}
	if got := r.readFor(ctx, ev, all3757); len(got) != 0 || reads != 1 {
		t.Fatalf("got %+v after %d reads; want none after one", got, reads)
	}
	if !strings.Contains(buf.String(), "shop.b2, shop.c2") {
		t.Fatalf("the tables left unread were not named:\n%s", buf.String())
	}
}

func all3757(string, string) (bool, string) { return true, "" }

// The server's lock wait is what is left of the statement's deadline.
func TestLockWaitSeconds_3757(t *testing.T) {
	if got := lockWaitSeconds(context.Background()); got != 10 {
		t.Errorf("no deadline: %d, want 10", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()
	if got := lockWaitSeconds(ctx); got != 3 {
		t.Errorf("2.5 s left: %d, want 3", got)
	}
	past, cancel2 := context.WithTimeout(context.Background(), -time.Second)
	defer cancel2()
	if got := lockWaitSeconds(past); got != 1 {
		t.Errorf("none left: %d, want 1", got)
	}
}
