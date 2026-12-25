//go:build integration

package shim

import (
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3740: a binary column of a `_flashback` or `_snapshot` answer was
// declared text, so connectors failed on it or returned another value.
// Here a real table with a column of each binary type is read back through
// the port, by text and with a prepared statement, one row, the whole table
// buffered and streamed, and every cell must be the bytes MySQL sends for
// it, in a column declared binary. The rows cover the two sources of an
// answer: the baseline (1 and 3) and the captured changes (2 and 4).
func TestIntegrationTimeTravelBinaryColumns_3740(t *testing.T) {
	sourceDB, sourceName := testutil.CreateTestDB(t)
	indexDB, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	if err := indexer.EnsureSchema(indexDB); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	columns := []struct{ name, decl string }{
		{"b", "BLOB"}, {"tb", "TINYBLOB"}, {"vb", "VARBINARY(20)"}, {"fb", "BINARY(8)"},
		{"bt", "BIT(12)"}, {"b1", "BIT(1)"}, {"g", "GEOMETRY"},
	}
	var names []string
	ddl := "CREATE TABLE tf (id INT PRIMARY KEY, s VARCHAR(20)"
	for _, c := range columns {
		names = append(names, c.name)
		ddl += ", " + c.name + " " + c.decl
	}
	testutil.MustExec(t, sourceDB, ddl+")")
	row := func(id int, s, b, fb, bt, b1, g string) string {
		return fmt.Sprintf("(%d, '%s', %s, %s, %s, %s, %s, %s, %s)", id, s, b, b, b, fb, bt, b1, g)
	}
	insert := func(values string) {
		t.Helper()
		testutil.MustExec(t, sourceDB, "INSERT INTO tf (id, s, "+strings.Join(names, ", ")+") VALUES "+values)
	}
	insert(row(1, "not text", "X'E6100000'", "X'E610'", "b'111100001111'", "b'1'", "ST_GeomFromText('POINT(1 2)')"))
	insert(row(2, "old", "'old'", "'old'", "1", "0", "NULL"))
	insert(row(3, "nulls", "NULL", "NULL", "NULL", "NULL", "NULL"))
	if _, err := metadata.TakeSnapshot(sourceDB, indexDB, []string{sourceName}); err != nil {
		t.Fatalf("TakeSnapshot: %v", err)
	}

	dsn, err := drivermysql.ParseDSN(testutil.IntegrationDSN(sourceName))
	if err != nil {
		t.Fatal(err)
	}
	mc, err := client.Connect(dsn.Addr, dsn.User, dsn.Passwd, sourceName)
	if err != nil {
		t.Fatal(err)
	}
	defer mc.Close()
	list := "id, s, " + strings.Join(names, ", ")
	// cells is every row of an answer by id: column → hexadecimal, or NULL.
	cells := func(label string, res *mysql.Result, err error) map[int64]map[string]string {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		out := map[int64]map[string]string{}
		for r := range res.Values {
			id, err := res.GetIntByName(r, "id")
			if err != nil {
				t.Fatalf("%s: %v", label, err)
			}
			m := map[string]string{}
			for _, n := range append([]string{"s"}, names...) {
				i := res.FieldNames[n]
				m[n] = "NULL"
				if v := res.Values[r][i]; v.Type != mysql.FieldValueTypeNull {
					m[n] = hex.EncodeToString(v.AsString())
				}
			}
			out[id] = m
		}
		return out
	}
	source := func() map[int64]map[string]string {
		t.Helper()
		res, err := mc.Execute("SELECT " + list + " FROM tf")
		return cells("the source", res, err)
	}

	// The baseline, from the hexadecimal literals of a mydumper dump.
	snapTime := time.Now().UTC().Truncate(time.Second)
	cols := []baseline.Column{
		{Name: "id", MySQLType: "int", ParquetType: baseline.MysqlToParquetNode("int")},
		{Name: "s", MySQLType: "varchar", ParquetType: baseline.MysqlToParquetNode("varchar")},
	}
	for _, c := range columns {
		typ := strings.ToLower(strings.SplitN(c.decl, "(", 2)[0])
		cols = append(cols, baseline.Column{Name: c.name, MySQLType: typ, ParquetType: baseline.MysqlToParquetNode(typ)})
	}
	atBaseline := source()
	baselineDir := t.TempDir()
	tableDir := filepath.Join(baselineDir, snapTime.Format("2006-01-02T15-04-05")+"Z", sourceName)
	if err := os.MkdirAll(tableDir, 0o755); err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(filepath.Join(tableDir, "tf.parquet"), cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	for id := int64(1); id <= 3; id++ {
		s, err := hex.DecodeString(atBaseline[id]["s"])
		if err != nil {
			t.Fatal(err)
		}
		values, nulls := []string{fmt.Sprint(id), string(s)}, make([]bool, len(cols))
		for i, n := range names {
			v := atBaseline[id][n]
			nulls[2+i] = v == "NULL"
			values = append(values, "0x"+v)
		}
		if err := w.WriteRow(values, nulls); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	file, pos, err := config.CurrentBinlogPosition(sourceDB)
	if err != nil {
		t.Skipf("skipping: cannot read binlog position: %v", err)
	}
	time.Sleep(1100 * time.Millisecond)
	testutil.MustExec(t, sourceDB, "UPDATE tf SET s = 'zero first', b = X'00010203', tb = X'00010203', vb = X'0001020000', "+
		"fb = X'00FF00', bt = b'101', b1 = b'1', g = ST_GeomFromText('POINT(3 4)') WHERE id = 2")
	insert(row(4, "empty", "''", "''", "0", "0", "ST_GeomFromText('POINT(5 6)', 4326)"))
	captureEvents(t, sourceName, file, pos, indexDB, 2)
	want := source()
	time.Sleep(1100 * time.Millisecond)
	asOf := time.Now().UTC().Format("2006-01-02 15:04:05")

	cfg := Config{AllowGaps: true, NoArchive: true, IndexDBName: indexName, BaselineDir: baselineDir}
	addr := startShimServer(t, indexDB, cfg, sourceName)
	port, err := client.Connect(addr, "u", "p", sourceName)
	if err != nil {
		t.Fatal(err)
	}
	defer port.Close()

	check := func(label string, res *mysql.Result, err error, ids ...int64) {
		t.Helper()
		got := cells(label, res, err)
		if len(got) != len(ids) {
			t.Errorf("%s: %d rows, want %d", label, len(got), len(ids))
		}
		for _, id := range ids {
			for n, w := range want[id] {
				if got[id][n] != w {
					t.Errorf("%s: id=%d %s = %s, MySQL sends %s", label, id, n, got[id][n], w)
				}
			}
		}
		for _, f := range res.Fields {
			name := string(f.Name)
			isBinary := name != "id" && name != "s"
			if declared := f.Type == mysql.MYSQL_TYPE_BLOB && f.Charset == 63 &&
				f.Flag&mysql.BLOB_FLAG != 0 && f.Flag&mysql.BINARY_FLAG != 0; declared != isBinary {
				t.Errorf("%s: column %s declared type %d, charset %d, flags %d; binary: want %v", label, name, f.Type, f.Charset, f.Flag, isBinary)
			}
		}
	}
	all, changed := []int64{1, 2, 3, 4}, []int64{2, 4}
	for _, c := range []struct {
		schema string
		ids    []int64
	}{{"_snapshot", all}, {"_flashback", changed}} {
		for _, sel := range []string{"*", list} {
			stmt := "SELECT " + sel + " FROM " + c.schema + ".tf AS OF '" + asOf + "'"
			res, err := port.Execute(stmt)
			check(stmt, res, err, c.ids...)
			res, err = port.Execute(stmt + " LIMIT 100")
			check(stmt+" LIMIT 100", res, err, c.ids...)
			// go-mysql's client sends a statement with arguments as a
			// prepared one.
			for _, id := range c.ids {
				res, err = port.Execute(fmt.Sprintf("%s WHERE id = %d", stmt, id))
				check(fmt.Sprintf("%s, one row", stmt), res, err, id)
				res, err = port.Execute(stmt+" WHERE id = ?", id)
				check(fmt.Sprintf("%s, one row, prepared", stmt), res, err, id)
			}
			st, err := port.Prepare(stmt)
			if err != nil {
				t.Fatal(err)
			}
			res, err = st.Execute()
			check(stmt+", prepared", res, err, c.ids...)
			st.Close()
		}
	}

	// _diff sends its images as JSON, where a binary value is base64: text
	// any connector reads.
	h := NewHandlerWithConfig(indexDB, cfg, slog.New(slog.DiscardHandler))
	if err := h.UseDB(sourceName); err != nil {
		t.Fatal(err)
	}
	res, err := h.HandleQuery("SELECT * FROM _diff.tf BETWEEN '" +
		snapTime.Format("2006-01-02 15:04:05") + "' AND '" + asOf + "' WHERE id = 2")
	if err != nil {
		t.Fatalf("_diff: %v", err)
	}
	if s := fmt.Sprint(rowCells(t, res.Resultset)); !strings.Contains(s, `"b":"AAECAw=="`) {
		t.Errorf("_diff: %s", s)
	}
}
