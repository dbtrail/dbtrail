//go:build integration

package reconstruct

import (
	"database/sql"
	"fmt"
	"testing"

	"github.com/dbtrail/dbtrail/internal/ddltext"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestAddedColumnFill_matchesMySQL_3520 runs every ALTER TABLE ... ADD COLUMN
// the update fills in on a real MySQL table with rows, and checks that the
// fill is the value MySQL gave those rows, and that the CREATE TABLE line the
// copy publishes declares the same column (type, NULL, default, comment).
func TestAddedColumnFill_matchesMySQL_3520(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	db, _ := testutil.CreateTestDB(t)
	for i, def := range []string{
		"TINYINT NULL",
		"TINYINT",
		"INT DEFAULT NULL",
		"DATETIME NULL",
		"ENUM('a','b') NULL",
		"JSON",
		"TEXT NULL",
		"BLOB",
		"DECIMAL(10,2) NULL",
		"INTEGER UNSIGNED",
		"INT NULL COMMENT 'it''s new'",
		"INT NOT NULL DEFAULT 5",
		"INT NOT NULL DEFAULT '7'",
		"INT NOT NULL DEFAULT -3",
		"INT NOT NULL DEFAULT +007",
		"INT NULL DEFAULT 5",
		"SMALLINT NOT NULL DEFAULT -32768",
		"MEDIUMINT UNSIGNED NULL DEFAULT 16777215",
		"BIGINT UNSIGNED NOT NULL DEFAULT 18446744073709551615",
		"BIGINT NOT NULL DEFAULT -9223372036854775808",
		"VARCHAR(10) NOT NULL DEFAULT 'new'",
		"VARCHAR(10) NOT NULL DEFAULT 'it''s'",
		"VARCHAR(10) NULL DEFAULT 'a '",
		"CHAR(3) NOT NULL DEFAULT 'ab'",
		"INT NOT NULL",
		"TINYINT UNSIGNED NOT NULL",
		"BIGINT NOT NULL",
		"VARCHAR(10) NOT NULL",
		"CHAR(2) NOT NULL",
		"VARCHAR(10) NOT NULL DEFAULT 'x' FIRST",
		"INT NULL AFTER id",
	} {
		t.Run(def, func(t *testing.T) {
			tbl := fmt.Sprintf("t3520_%d", i)
			testutil.MustExec(t, db, "CREATE TABLE "+tbl+" (id INT PRIMARY KEY, note VARCHAR(5)) DEFAULT CHARSET=utf8mb4")
			testutil.MustExec(t, db, "INSERT INTO "+tbl+" VALUES (1, 'x'), (2, 'y')")
			alter := "ALTER TABLE " + tbl + " ADD COLUMN c " + def
			if _, err := db.Exec(alter); err != nil {
				t.Fatalf("MySQL refused %q: %v", alter, err)
			}
			col := readColumn3520(t, db, tbl)
			_, defs, ok := ddltext.AddedColumnDefs(alter, "")
			if !ok || len(defs) != 1 {
				t.Fatalf("ddltext does not read %q", alter)
			}
			got, why := addedColumnFor(defs[0], col.meta)
			if why != "" {
				t.Fatalf("not filled in: %s", why)
			}
			var isNull bool
			var text sql.NullString
			if err := db.QueryRow("SELECT c IS NULL, CAST(c AS CHAR) FROM "+tbl+" WHERE id = 1").Scan(&isNull, &text); err != nil {
				t.Fatalf("read c: %v", err)
			}
			switch {
			case got.Fill == nil && !isNull:
				t.Errorf("fill is NULL, MySQL gave the row %q", text.String)
			case got.Fill != nil && isNull:
				t.Errorf("fill is %q, MySQL gave the row NULL", got.Fill)
			case got.Fill != nil && got.Fill.(string) != text.String:
				t.Errorf("fill is %q, MySQL gave the row %q", got.Fill, text.String)
			}
			// The published line, loaded by MySQL, declares the same column.
			copyTbl := tbl + "_copy"
			testutil.MustExec(t, db, "CREATE TABLE "+copyTbl+" (id INT PRIMARY KEY, "+got.Line+") DEFAULT CHARSET=utf8mb4")
			cp := readColumn3520(t, db, copyTbl)
			if cp.meta.ColumnType != col.meta.ColumnType || cp.meta.IsNullable != col.meta.IsNullable ||
				cp.def != col.def || cp.comment != col.comment {
				t.Errorf("line %q declares %+v default=%v comment=%q; the ALTER made %+v default=%v comment=%q",
					got.Line, cp.meta, cp.def, cp.comment, col.meta, col.def, col.comment)
			}
		})
	}
}

// TestAddedColumnEmptyDefault_refused_3520: an empty string default (two
// single quotes) is not read by ddltext, which takes an empty quote for a statement it
// cannot account for (#1675), so such a column keeps the refusal. Decided:
// not worth widening the reading #1675 relies on.
func TestAddedColumnEmptyDefault_refused_3520(t *testing.T) {
	if _, _, ok := ddltext.AddedColumnDefs("ALTER TABLE t ADD COLUMN c CHAR(3) NOT NULL DEFAULT ''", ""); ok {
		t.Error("an empty string default is read now; fill it in and move this case to the filled ones")
	}
}

type column3520 struct {
	meta    metadata.ColumnMeta
	def     sql.NullString
	comment string
}

// readColumn3520 reads column c the way a schema snapshot does.
func readColumn3520(t *testing.T, db *sql.DB, tbl string) column3520 {
	t.Helper()
	var c column3520
	var cs sql.NullString
	err := db.QueryRow(`SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE, CHARACTER_SET_NAME, COLUMN_DEFAULT, COLUMN_COMMENT
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = 'c'`, tbl).
		Scan(&c.meta.Name, &c.meta.DataType, &c.meta.ColumnType, &c.meta.IsNullable, &cs, &c.def, &c.comment)
	if err != nil {
		t.Fatalf("information_schema for %s.c: %v", tbl, err)
	}
	c.meta.CharacterSet = cs.String
	return c
}
