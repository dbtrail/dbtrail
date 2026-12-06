//go:build integration

package reconstruct_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestMydumperOutput_loadsIntoTheDatabaseTheLoaderSelects is #3545 on a real
// MySQL: the files reconstruct writes go where the loader says, and nowhere
// else.
//
//   - Into a scratch database (the careful way to look at the past: mysql
//     scratch < file): scratch gets the past rows, the live table is left
//     byte for byte as it was. Before the fix the INSERT named the live
//     database, so the rows went into the live table (or stopped at a
//     duplicate key where a row was still there).
//   - With no database selected: the load stops at "No database selected"
//     instead of picking one.
//   - Over the original on purpose (mysql shop < file): the live table gets
//     the past rows, so a restore still works.
//
// The table name has a capital and a dot, the shapes a hand-written USE or
// sed would most likely get wrong.
func TestMydumperOutput_loadsIntoTheDatabaseTheLoaderSelects(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	liveDB, live := testutil.CreateTestDB(t)
	_, scratch := testutil.CreateTestDB(t)

	const table = "Cust.Omers"
	const create = "CREATE TABLE `Cust.Omers` (`id` INT PRIMARY KEY, `name` VARCHAR(20), `credit` INT);\n"
	testutil.MustExec(t, liveDB, create)
	// The live table today: every row of the target deleted since, 6 and 7
	// added. No key is in both, so a load that writes into the live table
	// changes its checksum instead of stopping at a duplicate key.
	testutil.MustExec(t, liveDB, "INSERT INTO `Cust.Omers` VALUES (6,'fay',60),(7,'gus',70)")
	past := [][]any{{int64(1), "ana", int64(10)}, {int64(2), "bob", int64(21)}, {int64(4), "dee", int64(40)}, {int64(5), "eve", int64(50)}}

	dir := t.TempDir()
	// A small chunk size gives several data files, each with its own INSERT.
	w, err := reconstruct.NewMydumperWriter(dir, live, table, []string{"id", "name", "credit"}, 16)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteSchema(create); err != nil {
		t.Fatal(err)
	}
	for _, r := range past {
		if err := w.WriteRow(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	var schemaFile string
	var chunks []string
	for _, f := range w.Files() {
		if strings.HasSuffix(f, "-schema.sql") {
			schemaFile = f
		} else {
			chunks = append(chunks, f)
		}
	}
	if len(chunks) < 2 {
		t.Fatalf("want several data files, got %v", w.Files())
	}

	root, err := config.Connect(testutil.BaseDSN() + "/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })

	checksum := func() int64 {
		t.Helper()
		var name string
		var sum sql.NullInt64
		if err := root.QueryRowContext(ctx, "CHECKSUM TABLE `"+live+"`.`Cust.Omers`").Scan(&name, &sum); err != nil {
			t.Fatal(err)
		}
		return sum.Int64
	}
	rowsOf := func(db string) []string {
		t.Helper()
		rs, err := root.QueryContext(ctx, "SELECT CONCAT_WS(',', id, name, credit) FROM `"+db+"`.`Cust.Omers` ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		defer rs.Close()
		var out []string
		for rs.Next() {
			var s string
			if err := rs.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		if err := rs.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	// load applies the files on ONE new connection, as `mysql <db> < file`
	// does: USE db (when given), then the statements. A new pool each time:
	// a pooled connection keeps the database an earlier USE selected.
	load := func(db string, files ...string) error {
		t.Helper()
		pool, err := config.Connect(testutil.BaseDSN() + "/")
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		conn, err := pool.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if db != "" {
			if _, err := conn.ExecContext(ctx, "USE `"+db+"`"); err != nil {
				t.Fatal(err)
			}
		}
		for _, f := range files {
			b, err := os.ReadFile(filepath.Join(dir, f))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := conn.ExecContext(ctx, string(b)); err != nil {
				return err
			}
		}
		return nil
	}
	wantPast := []string{"1,ana,10", "2,bob,21", "4,dee,40", "5,eve,50"}
	wantLive := []string{"6,fay,60", "7,gus,70"}

	// 1. Into scratch: the live table does not move.
	before := checksum()
	if err := load(scratch, append([]string{schemaFile}, chunks...)...); err != nil {
		t.Fatalf("load into scratch database %s: %v", scratch, err)
	}
	if after := checksum(); after != before {
		t.Errorf("loading into %s changed the live table %s.%s: checksum %d -> %d, rows now %v",
			scratch, live, table, before, after, rowsOf(live))
	}
	if got := rowsOf(live); !slices.Equal(got, wantLive) {
		t.Errorf("live rows = %v, want %v", got, wantLive)
	}
	if got := rowsOf(scratch); !slices.Equal(got, wantPast) {
		t.Errorf("scratch rows = %v, want the past %v", got, wantPast)
	}

	// 2. No database selected: refused, nothing written anywhere.
	err = load("", chunks[0])
	var me *mysql.MySQLError
	if !errors.As(err, &me) || me.Number != 1046 {
		t.Errorf("data file with no database selected: err = %v, want MySQL error 1046 (No database selected)", err)
	}
	if after := checksum(); after != before {
		t.Errorf("load with no database changed the live table: checksum %d -> %d", before, after)
	}

	// 3. Over the original on purpose: a restore still works.
	testutil.MustExec(t, liveDB, "DELETE FROM `Cust.Omers`")
	if err := load(live, chunks...); err != nil {
		t.Fatalf("restore into %s: %v", live, err)
	}
	if got := rowsOf(live); !slices.Equal(got, wantPast) {
		t.Errorf("after the restore, live rows = %v, want the past %v", got, wantPast)
	}
}
