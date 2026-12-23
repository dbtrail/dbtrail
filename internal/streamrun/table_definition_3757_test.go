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

// #3757: the definition, then the position after it; the cases that record
// nothing or fail.
func TestReadTableDefinition_3757(t *testing.T) {
	ctx := context.Background()
	t.Run("a table", func(t *testing.T) {
		db, mock := definitionMock(t)
		mock.ExpectQuery("SHOW CREATE TABLE `shop`.`it``ems`").
			WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("it`ems", createItems))
		mock.ExpectQuery("SHOW BINARY LOG STATUS").
			WillReturnRows(sqlmock.NewRows([]string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"}).AddRow("binlog.000007", 4242, "", "", ""))
		d, ok, err := readTableDefinition(ctx, db, "shop", "it`ems")
		if err != nil || !ok || d.text != createItems || d.file != "binlog.000007" || d.pos != 4242 {
			t.Fatalf("= %+v, %v, %v", d, ok, err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
	})
	t.Run("MariaDB: the position from SHOW MASTER STATUS", func(t *testing.T) {
		db, mock := definitionMock(t)
		mock.ExpectQuery("SHOW CREATE TABLE").
			WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("items", createItems))
		mock.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnError(&mysql.MySQLError{Number: 1064})
		mock.ExpectQuery("SHOW MASTER STATUS").
			WillReturnRows(sqlmock.NewRows([]string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB"}).AddRow("mariadb-bin.000002", 77, "", ""))
		d, ok, err := readTableDefinition(ctx, db, "shop", "items")
		if err != nil || !ok || d.file != "mariadb-bin.000002" || d.pos != 77 {
			t.Fatalf("= %+v, %v, %v", d, ok, err)
		}
	})
	t.Run("the table is gone: nothing, no error", func(t *testing.T) {
		db, mock := definitionMock(t)
		mock.ExpectQuery("SHOW CREATE TABLE").WillReturnError(&mysql.MySQLError{Number: 1146})
		if _, ok, err := readTableDefinition(ctx, db, "shop", "items"); ok || err != nil {
			t.Fatalf("= %v, %v; want nothing", ok, err)
		}
	})
	t.Run("a view: nothing, no error", func(t *testing.T) {
		db, mock := definitionMock(t)
		mock.ExpectQuery("SHOW CREATE TABLE").
			WillReturnRows(sqlmock.NewRows([]string{"View", "Create View", "character_set_client", "collation_connection"}).AddRow("v", "CREATE VIEW v", "utf8mb4", "utf8mb4_0900_ai_ci"))
		if _, ok, err := readTableDefinition(ctx, db, "shop", "v"); ok || err != nil {
			t.Fatalf("= %v, %v; want nothing", ok, err)
		}
	})
	t.Run("a refused read is an error", func(t *testing.T) {
		db, mock := definitionMock(t)
		mock.ExpectQuery("SHOW CREATE TABLE").WillReturnError(&mysql.MySQLError{Number: 1142, Message: "SELECT command denied"})
		if _, ok, err := readTableDefinition(ctx, db, "shop", "items"); ok || err == nil {
			t.Fatalf("= %v, %v; want an error", ok, err)
		}
	})
	t.Run("no position, no definition", func(t *testing.T) {
		db, mock := definitionMock(t)
		mock.ExpectQuery("SHOW CREATE TABLE").
			WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("items", createItems))
		mock.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnError(errors.New("connection reset"))
		mock.ExpectQuery("SHOW MASTER STATUS").WillReturnError(errors.New("connection reset"))
		if d, ok, err := readTableDefinition(ctx, db, "shop", "items"); ok || err == nil || d.text != "" {
			t.Fatalf("= %+v, %v, %v; want an error and no text", d, ok, err)
		}
	})
}

// Which statements are read for, and what a failure does: said, nothing
// recorded, never an error to the hook.
func TestDefinitionRecorder_3757(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	var reads int
	var readErr error
	r := definitionRecorder{
		read: func(ctx context.Context, _ *sql.DB, schema, table string) (tableDefinition, bool, error) {
			reads++
			if dl, ok := ctx.Deadline(); ok && time.Until(dl) > tableDefinitionTimeout {
				t.Errorf("read deadline %v away, more than %v", time.Until(dl), tableDefinitionTimeout)
			}
			return tableDefinition{text: createItems, file: "binlog.000001", pos: 9}, readErr == nil, readErr
		},
	}
	alter := parser.Event{DDLType: parser.DDLAlterTable, Schema: "shop", Table: "items", EndPos: 5}
	for _, c := range []struct {
		name     string
		ev       parser.Event
		followed bool
	}{
		{"CREATE TABLE", parser.Event{DDLType: parser.DDLCreateTable, Schema: "shop", Table: "items"}, true},
		{"RENAME TABLE", parser.Event{DDLType: parser.DDLRenameTable, Schema: "shop", Table: "items"}, true},
		{"no schema", parser.Event{DDLType: parser.DDLAlterTable, Table: "items"}, true},
		{"a table capture does not follow", alter, false},
	} {
		if _, ok := r.readFor(c.ev, c.followed); ok {
			t.Errorf("%s: read for", c.name)
		}
	}
	if reads != 0 {
		t.Fatalf("%d reads for statements that need none", reads)
	}
	if d, ok := r.readFor(alter, true); !ok || d.text != createItems {
		t.Fatalf("ALTER TABLE: %+v, %v", d, ok)
	}
	readErr = errors.New("SELECT command denied")
	if _, ok := r.readFor(alter, true); ok {
		t.Fatal("a failed read gave a definition")
	}
	if !strings.Contains(buf.String(), "could not read the table's definition") {
		t.Fatalf("a failed read was not said:\n%s", buf.String())
	}
	buf.Reset()
	r.record = func(*sql.DB, parser.Event, string, string, uint64) error { return errors.New("index down") }
	r.store(alter, tableDefinition{text: createItems})
	if !strings.Contains(buf.String(), "could not record the table's definition") {
		t.Fatalf("a failed write was not said:\n%s", buf.String())
	}
}
