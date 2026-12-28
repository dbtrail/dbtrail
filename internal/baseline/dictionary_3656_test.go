package baseline

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

// #3656: with WriterConfig.TextDictionary a MySQL table's CHAR, VARCHAR,
// ENUM and SET columns whose values repeat are written with a dictionary.

const dictDDL = "CREATE TABLE `t` (\n" +
	"  `id` bigint NOT NULL,\n" +
	"  `status` varchar(16) DEFAULT NULL,\n" +
	"  `code` char(2) DEFAULT NULL,\n" +
	"  `kind` enum('a','b','c') DEFAULT NULL,\n" +
	"  `tags` set('x','y') DEFAULT NULL,\n" +
	"  `email` varchar(255) DEFAULT NULL,\n" +
	"  `price` decimal(10,2) DEFAULT NULL,\n" +
	"  `at` time DEFAULT NULL,\n" +
	"  `doc` json DEFAULT NULL,\n" +
	"  `body` text,\n" +
	"  `raw` varbinary(16) DEFAULT NULL,\n" +
	"  `gone` varchar(8) DEFAULT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB;\n"

// dictRow is row i of dictDDL's table. status holds values that differ
// only by case, a trailing space or nothing at all, and a NULL every 7th
// row; email a value per row; every other column repeats; gone is NULL.
func dictRow(i int) ([]string, []bool) {
	statuses := []string{"paid", "Paid", "paid ", ""}
	v := []string{
		strconv.Itoa(i), statuses[i%len(statuses)], []string{"UY", "AR"}[i%2], []string{"a", "b", "c"}[i%3], "x,y",
		fmt.Sprintf("user%d@example.com", i), "1.00", "10:00:00", `{"a": 1}`, "same", "0x0102", "",
	}
	n := make([]bool, len(v))
	n[1] = i%7 == 6
	n[11] = true
	return v, n
}

func writeDictTable(t *testing.T, path string, rows, groupRows int, textDict bool) []Column {
	t.Helper()
	cols, err := ParseSchemaText(dictDDL)
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewWriter(path, cols, WriterConfig{Compression: "zstd", RowGroupSize: groupRows, TextDictionary: textDict,
		Metadata: map[string]string{MetaKeyCreateTableSQL: dictDDL}})
	if err != nil {
		t.Fatal(err)
	}
	for i := range rows {
		v, n := dictRow(i)
		if err := w.WriteRow(v, n); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return cols
}

// openParquetFile opens path with parquet-go; the file stays open for the
// test.
func openParquetFile(t *testing.T, path string) *parquet.File {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	pf, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	return pf
}

// dictColumns names the columns of the file at path written with a
// dictionary, sorted. A column with a dictionary in some row groups and not
// in others fails the test: the choice holds for the whole file.
func dictColumns(t *testing.T, path string) []string {
	t.Helper()
	pf := openParquetFile(t, path)
	seen := map[string]bool{}
	for g, rg := range pf.Metadata().RowGroups {
		for _, c := range rg.Columns {
			name := strings.Join(c.MetaData.PathInSchema, ".")
			d := slices.Contains(c.MetaData.Encoding, format.RLEDictionary)
			if was, ok := seen[name]; ok && was != d {
				t.Fatalf("%s: column %s has a dictionary in some row groups and not in row group %d", path, name, g)
			}
			seen[name] = d
		}
	}
	var out []string
	for n, d := range seen {
		if d {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

func TestTextDictionary_repeatingCharVarcharEnumSet(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.parquet")
	writeDictTable(t, path, 1000, DefaultRowGroupSize, true)
	// gone is all NULL: the sample saw no value of it. email has a value
	// per row; price, at, doc, body and raw repeat but are not candidates.
	if got, want := dictColumns(t, path), []string{"code", "kind", "status", "tags"}; !slices.Equal(got, want) {
		t.Fatalf("dictionary columns %v, want %v", got, want)
	}
}

func TestTextDictionary_offByDefault(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.parquet")
	writeDictTable(t, path, 1000, DefaultRowGroupSize, false)
	if got := dictColumns(t, path); len(got) != 0 {
		t.Fatalf("dictionary columns %v without TextDictionary, want none", got)
	}
}

// The file written with dictionaries holds the same rows, under the same
// schema and the same column types, as the file written without: through
// parquet-go, through the type check a tail runs against its base
// (ColumnsStoredOtherwise) and through DuckDB.
func TestTextDictionary_sameRowsAndTypes(t *testing.T) {
	dir := t.TempDir()
	on, off := filepath.Join(dir, "on.parquet"), filepath.Join(dir, "off.parquet")
	cols := writeDictTable(t, on, 3000, 1000, true)
	writeDictTable(t, off, 3000, 1000, false)
	if len(dictColumns(t, on)) == 0 {
		t.Fatal("the file written with TextDictionary has no dictionary")
	}

	if a, b := openParquetFile(t, on).Schema().String(), openParquetFile(t, off).Schema().String(); a != b {
		t.Fatalf("schemas differ:\nwith    %s\nwithout %s", a, b)
	}
	for _, f := range openParquetFile(t, on).Schema().Fields() {
		if f.Name() == "status" {
			if lt := f.Type().LogicalType(); lt == nil || !isStringLogicalType(lt) {
				t.Fatalf("status is %v with a dictionary, want a UTF8 string", f.Type())
			}
		}
	}
	var names []string
	for _, c := range cols {
		names = append(names, c.Name)
	}
	other, err := ColumnsStoredOtherwise(on, cols, names)
	if err != nil {
		t.Fatal(err)
	}
	if len(other) != 0 {
		t.Fatalf("columns stored otherwise than the writer's types: %v", other)
	}

	describe := func(p string) []string {
		return queryRows(t, "", "SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('"+p+"'))")
	}
	if a, b := describe(on), describe(off); !slices.Equal(a, b) {
		t.Fatalf("DuckDB types differ:\nwith    %v\nwithout %v", a, b)
	}
	for _, q := range []string{
		"SELECT count(*) AS n FROM (SELECT * FROM read_parquet('%[1]s') EXCEPT ALL SELECT * FROM read_parquet('%[2]s'))",
		"SELECT count(*) AS n FROM (SELECT * FROM read_parquet('%[2]s') EXCEPT ALL SELECT * FROM read_parquet('%[1]s'))",
	} {
		if got := queryRows(t, "", fmt.Sprintf(q, on, off)); len(got) != 1 || got[0] != "n=0" {
			t.Fatalf("rows differ between the files: %v", got)
		}
	}
	// Values that differ only by case or a trailing space stay apart.
	got := queryRows(t, "", "SELECT '['||coalesce(status,'NULL')||']' AS s, count(*) AS n FROM read_parquet('"+on+"') GROUP BY ALL ORDER BY s")
	want := []string{"n=428 s=[NULL]", "n=643 s=[Paid]", "n=643 s=[]", "n=643 s=[paid ]", "n=643 s=[paid]"}
	if !slices.Equal(got, want) {
		t.Fatalf("status groups %v, want %v", got, want)
	}
}

// A RawText column (a PostgreSQL table's) never gets a dictionary from
// this writer, TextDictionary or not.
func TestTextDictionary_rawTextNever(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.parquet")
	cols := []Column{{Name: "id", RawText: true}, {Name: "state", MySQLType: "varchar", RawText: true}}
	w, err := NewWriter(path, cols, WriterConfig{Compression: "zstd", RowGroupSize: 1000, TextDictionary: true})
	if err != nil {
		t.Fatal(err)
	}
	if w.pw == nil {
		t.Fatal("the writer holds rows for a sample with no candidate column")
	}
	for i := range 500 {
		if err := w.WriteRow([]string{strconv.Itoa(i), "on"}, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got := dictColumns(t, path); len(got) != 0 {
		t.Fatalf("dictionary columns %v", got)
	}
}

// A hand-built column that says varchar but is not stored as the optional
// string is not a candidate: its node is kept.
func TestDictionaryCandidate(t *testing.T) {
	for _, tc := range []struct {
		c    Column
		want bool
	}{
		{Column{MySQLType: "varchar", ParquetType: mysqlToParquetNode("varchar", false)}, true},
		{Column{MySQLType: " VARCHAR ", ParquetType: mysqlToParquetNode("varchar", false)}, true},
		{Column{MySQLType: "char", ParquetType: mysqlToParquetNode("char", false)}, true},
		{Column{MySQLType: "enum", ParquetType: mysqlToParquetNode("enum", false)}, true},
		{Column{MySQLType: "set", ParquetType: mysqlToParquetNode("set", false)}, true},
		{Column{MySQLType: "varchar", ParquetType: parquet.String()}, false},
		{Column{MySQLType: "varchar", ParquetType: parquet.Optional(parquet.Leaf(parquet.ByteArrayType))}, false},
		{Column{MySQLType: "varchar"}, false},
		{Column{MySQLType: "varchar", ParquetType: mysqlToParquetNode("varchar", false), RawText: true}, false},
		{Column{MySQLType: "text", ParquetType: mysqlToParquetNode("text", false)}, false},
		{Column{MySQLType: "decimal", ParquetType: mysqlToParquetNode("decimal", false)}, false},
		{Column{MySQLType: "time", ParquetType: mysqlToParquetNode("time", false)}, false},
		{Column{MySQLType: "json", ParquetType: mysqlToParquetNode("json", false)}, false},
		{Column{MySQLType: "varbinary", ParquetType: mysqlToParquetNode("varbinary", false)}, false},
		{Column{MySQLType: "", ParquetType: mysqlToParquetNode("", false)}, false},
	} {
		if got := dictionaryCandidate(tc.c); got != tc.want {
			t.Errorf("dictionaryCandidate(%q, raw=%v, %v) = %v, want %v", tc.c.MySQLType, tc.c.RawText, tc.c.ParquetType, got, tc.want)
		}
	}
}

// An empty table and a one-row table are written when the writer closes,
// still sampling: metadata from the config and from SetMetadata both land
// in the footer. One row is one distinct value of one: no dictionary.
func TestTextDictionary_emptyAndOneRow(t *testing.T) {
	cols, err := ParseSchemaText(dictDDL)
	if err != nil {
		t.Fatal(err)
	}
	for _, rows := range []int{0, 1} {
		path := filepath.Join(t.TempDir(), "t.parquet")
		w, err := NewWriter(path, cols, WriterConfig{Compression: "zstd", RowGroupSize: 1000, TextDictionary: true,
			Metadata: map[string]string{MetaKeyBinlogFile: "binlog.000001"}})
		if err != nil {
			t.Fatal(err)
		}
		for i := range rows {
			v, n := dictRow(i)
			if err := w.WriteRow(v, n); err != nil {
				t.Fatal(err)
			}
		}
		w.SetMetadata(MetaKeyRowCount, strconv.Itoa(rows))
		if w.pw != nil {
			t.Fatalf("%d rows: the file opened before Close", rows)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		pf := openParquetFile(t, path)
		if pf.NumRows() != int64(rows) {
			t.Fatalf("%d rows written, the file holds %d", rows, pf.NumRows())
		}
		for k, want := range map[string]string{MetaKeyBinlogFile: "binlog.000001", MetaKeyRowCount: strconv.Itoa(rows)} {
			if got, ok := pf.Lookup(k); !ok || got != want {
				t.Errorf("%d rows: footer %s = %q (%v), want %q", rows, k, got, ok, want)
			}
		}
		if rows == 1 {
			if got := dictColumns(t, path); len(got) != 0 {
				t.Errorf("one row: dictionary columns %v, want none", got)
			}
			if got := queryRows(t, "", "SELECT status, email FROM read_parquet('"+path+"')"); !slices.Equal(got, []string{"email=user0@example.com status=paid"}) {
				t.Errorf("one row read back as %v", got)
			}
		}
		if got := queryRows(t, "", "SELECT count(*) AS n FROM read_parquet('"+path+"')"); !slices.Equal(got, []string{fmt.Sprintf("n=%d", rows)}) {
			t.Errorf("DuckDB counts %v", got)
		}
	}
}

// Metadata set after the file opened goes to the open writer, as before,
// and a sample smaller than a row group still writes row groups of the
// configured size.
func TestTextDictionary_afterTheSample(t *testing.T) {
	cols, err := ParseSchemaText(dictDDL)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "t.parquet")
	w, err := NewWriter(path, cols, WriterConfig{Compression: "zstd", RowGroupSize: 100, TextDictionary: true})
	if err != nil {
		t.Fatal(err)
	}
	w.maxRows = 250
	w.SetMetadata(MetaKeyBinlogFile, "before")
	for i := range 1000 {
		v, n := dictRow(i)
		if err := w.WriteRow(v, n); err != nil {
			t.Fatal(err)
		}
		if (i < 249) != (w.pw == nil) {
			t.Fatalf("after row %d the file is open=%v; the sample is 250 rows", i, w.pw != nil)
		}
	}
	w.SetMetadata(MetaKeyBinlogPos, "after")
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got := rowGroupRows(t, path); !slices.Equal(got, slices.Repeat([]int64{100}, 10)) {
		t.Fatalf("row groups %v, want ten of 100", got)
	}
	if got, want := dictColumns(t, path), []string{"code", "kind", "status", "tags"}; !slices.Equal(got, want) {
		t.Fatalf("dictionary columns %v, want %v", got, want)
	}
	pf := openParquetFile(t, path)
	for k, want := range map[string]string{MetaKeyBinlogFile: "before", MetaKeyBinlogPos: "after"} {
		if got, ok := pf.Lookup(k); !ok || got != want {
			t.Errorf("footer %s = %q (%v), want %q", k, got, ok, want)
		}
	}
}

// The sample counts the bytes of every value it holds: a table of wide
// values decides on few rows, long before mysqlDictionarySampleRows. A
// column whose wide values all differ counts each twice (the row's and the
// count's copy) and gets no dictionary; one that repeats still gets one.
func TestTextDictionary_sampleBoundedByWideValues(t *testing.T) {
	const wide = 64 << 10
	ddl := "CREATE TABLE `w` (\n  `id` int NOT NULL,\n  `k` varchar(8) DEFAULT NULL,\n  `v` varchar(65535) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"
	cols, err := ParseSchemaText(ddl)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "w.parquet")
	w, err := NewWriter(path, cols, WriterConfig{Compression: "none", RowGroupSize: DefaultRowGroupSize, TextDictionary: true})
	if err != nil {
		t.Fatal(err)
	}
	cut := 0
	for i := range 5000 {
		v := fmt.Sprintf("%08d", i) + strings.Repeat("x", wide-8)
		if err := w.WriteRow([]string{strconv.Itoa(i), "k" + strconv.Itoa(i%3), v}, []bool{false, false, false}); err != nil {
			t.Fatal(err)
		}
		if w.pw != nil {
			cut = i + 1
			break
		}
	}
	if want := mysqlDictionarySampleBytes / (2 * wide); cut < want*9/10 || cut > want+1 {
		t.Fatalf("sample cut at row %d, want about %d", cut, want)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got := dictColumns(t, path); !slices.Equal(got, []string{"k"}) {
		t.Fatalf("dictionary columns %v, want [k]", got)
	}
}

// A column whose values repeat in the sample and not after keeps its
// dictionary for the whole file. Every row group starts a new dictionary,
// so what it costs is bounded by a row group's distinct values; the file
// grows, it does not blow up, and every value reads back.
func TestTextDictionary_repeatsOnlyInTheSample(t *testing.T) {
	ddl := "CREATE TABLE `a` (\n  `id` int NOT NULL,\n  `phase` varchar(64) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"
	cols, err := ParseSchemaText(ddl)
	if err != nil {
		t.Fatal(err)
	}
	const rows, sample = 20_000, 1000
	phase := func(i int) string {
		if i < sample {
			return []string{"new", "open", "closed"}[i%3]
		}
		return fmt.Sprintf("evt-%016x", uint64(i)*0x9e3779b97f4a7c15)
	}
	write := func(path string, textDict bool) int64 {
		w, err := NewWriter(path, cols, WriterConfig{Compression: "zstd", RowGroupSize: 5000, TextDictionary: textDict})
		if err != nil {
			t.Fatal(err)
		}
		if textDict {
			w.maxRows = sample
		}
		for i := range rows {
			if err := w.WriteRow([]string{strconv.Itoa(i), phase(i)}, []bool{false, false}); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		st, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		return st.Size()
	}
	dir := t.TempDir()
	on, off := filepath.Join(dir, "on.parquet"), filepath.Join(dir, "off.parquet")
	withDict, without := write(on, true), write(off, false)
	if got := dictColumns(t, on); !slices.Equal(got, []string{"phase"}) {
		t.Fatalf("dictionary columns %v, want [phase]", got)
	}
	t.Logf("with a dictionary %d bytes, without %d (%.2fx)", withDict, without, float64(withDict)/float64(without))
	if withDict > 2*without {
		t.Fatalf("with a dictionary the file is %d bytes, more than twice the %d without", withDict, without)
	}
	got := queryRows(t, "", "SELECT count(*) AS n, count(DISTINCT phase) AS d, max(phase) AS m FROM read_parquet('"+on+"')")
	want := queryRows(t, "", "SELECT count(*) AS n, count(DISTINCT phase) AS d, max(phase) AS m FROM read_parquet('"+off+"')")
	if !slices.Equal(got, want) || len(got) != 1 {
		t.Fatalf("read back %v, want %v", got, want)
	}
}

// A column NULL in every row the sample read gets no dictionary, whatever
// comes after: a column added late, with values only in the rows the
// sample did not read, would otherwise keep a dictionary for values that
// may all differ.
func TestTextDictionary_nullInTheSample(t *testing.T) {
	ddl := "CREATE TABLE `a` (\n  `id` int NOT NULL,\n  `k` varchar(8) DEFAULT NULL,\n  `added` varchar(64) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"
	cols, err := ParseSchemaText(ddl)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "a.parquet")
	w, err := NewWriter(path, cols, WriterConfig{Compression: "zstd", RowGroupSize: 1000, TextDictionary: true})
	if err != nil {
		t.Fatal(err)
	}
	w.maxRows = 500
	for i := range 3000 {
		added, null := "", true
		if i >= 500 {
			added, null = fmt.Sprintf("v-%d", i), false
		}
		if err := w.WriteRow([]string{strconv.Itoa(i), "k" + strconv.Itoa(i%3), added}, []bool{false, false, null}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got := dictColumns(t, path); !slices.Equal(got, []string{"k"}) {
		t.Fatalf("dictionary columns %v, want [k]", got)
	}
	if got := queryRows(t, "", "SELECT count(added) AS n, count(DISTINCT added) AS d FROM read_parquet('"+path+"')"); !slices.Equal(got, []string{"d=2500 n=2500"}) {
		t.Fatalf("added read back as %v", got)
	}
}

// A value a column cannot hold still fails the row while the writer is
// sampling, before anything is held for it.
func TestTextDictionary_badValueWhileSampling(t *testing.T) {
	cols, err := ParseSchemaText(dictDDL)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "t.parquet")
	w, err := NewWriter(path, cols, WriterConfig{Compression: "zstd", RowGroupSize: 1000, TextDictionary: true})
	if err != nil {
		t.Fatal(err)
	}
	v, n := dictRow(1)
	if err := w.WriteRow(v, n); err != nil {
		t.Fatal(err)
	}
	v[0] = "not a number"
	if err := w.WriteRow(v, n); err == nil || !strings.Contains(err.Error(), `column "id"`) {
		t.Fatalf("WriteRow of a bad bigint: %v", err)
	}
	if len(w.held) != 1 {
		t.Fatalf("%d rows held after a refused row, want 1", len(w.held))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got := openParquetFile(t, path).NumRows(); got != 1 {
		t.Fatalf("file holds %d rows, want 1", got)
	}
}

// A chain whose base has dictionaries and whose pair has none (a refresh
// writes its pairs without), and a chain whose base a build before #3656
// wrote without and whose pair has them, read through the views' state as
// the rows their changes say.
func TestTableDeltaState_dictionaryAndPlainInOneChain(t *testing.T) {
	ddl := "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `status` varchar(16) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"
	cols, err := ParseSchemaText(ddl)
	if err != nil {
		t.Fatal(err)
	}
	const rows = 3000
	status := []string{"paid", "shipped", "refunded"}
	for _, tc := range []struct {
		name                  string
		baseDict, upsertsDict bool
	}{
		{"dictionary base, plain pair", true, false},
		{"plain base, dictionary pair", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "orders.parquet")
			w, err := NewWriter(base, cols, WriterConfig{Compression: "zstd", RowGroupSize: 1000, TextDictionary: tc.baseDict,
				Metadata: map[string]string{MetaKeyBinlogFile: "b.1", MetaKeyBinlogPos: "1"}})
			if err != nil {
				t.Fatal(err)
			}
			for i := range rows {
				if err := w.WriteRow([]string{strconv.Itoa(i), status[i%3]}, []bool{false, false}); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			// The pair: rows 0 to 299 (position = id) become "returned".
			dead := make([]int64, 300)
			for i := range dead {
				dead[i] = int64(i)
			}
			upsCols, err := TableDeltaColumns(cols)
			if err != nil {
				t.Fatal(err)
			}
			idx := map[string]int{}
			for i, c := range upsCols {
				idx[c.Name] = i
			}
			md := WithDeltaSeq(pairMetadata(0), 0)
			posdel, upsPath := TableDeltaPaths(base, 0)
			if _, err := WritePosdel(posdel, md, dead); err != nil {
				t.Fatal(err)
			}
			uw, err := NewWriter(upsPath, upsCols, WriterConfig{Compression: "zstd", RowGroupSize: DefaultRowGroupSize, Metadata: md, TextDictionary: tc.upsertsDict})
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range dead {
				r, nulls := make([]string, len(upsCols)), make([]bool, len(upsCols))
				r[idx[TableDeltaPKColumn]] = strconv.FormatInt(p, 10)
				r[idx[TableDeltaOpColumn]] = TableDeltaOpUpsert
				r[idx["id"]], r[idx["status"]] = strconv.FormatInt(p, 10), "returned"
				if err := uw.WriteRow(r, nulls); err != nil {
					t.Fatal(err)
				}
			}
			if err := uw.Close(); err != nil {
				t.Fatal(err)
			}
			if got := slices.Contains(dictColumns(t, base), "status"); got != tc.baseDict {
				t.Fatalf("base status dictionary = %v, want %v", got, tc.baseDict)
			}
			if got := slices.Contains(dictColumns(t, upsPath), "status"); got != tc.upsertsDict {
				t.Fatalf("upserts status dictionary = %v, want %v", got, tc.upsertsDict)
			}
			state := TableDeltaStateSQL("'"+base+"'", "['"+posdel+"']", "['"+upsPath+"']", base, "")
			got := queryRows(t, "", "SELECT status, count(*) AS n, count(DISTINCT id) AS d FROM ("+state+") GROUP BY status ORDER BY status")
			want := []string{"d=300 n=300 status=returned", "d=900 n=900 status=paid", "d=900 n=900 status=refunded", "d=900 n=900 status=shipped"}
			if !slices.Equal(got, want) {
				t.Fatalf("state %v, want %v", got, want)
			}
			if got := queryRows(t, "", "SELECT count(*) AS n FROM ("+state+") WHERE status = 'paid' AND id >= 300"); !slices.Equal(got, []string{"n=900"}) {
				t.Fatalf("filtered state %v", got)
			}
		})
	}
}

// `bintrail baseline` writes a MySQL table's file with the dictionaries.
func TestRun_writesTextDictionaries(t *testing.T) {
	in, out := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(in, "metadata"), []byte(sampleMetadata), 0o644); err != nil {
		t.Fatal(err)
	}
	const ddl = "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `status` varchar(16) DEFAULT NULL,\n  `email` varchar(64) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"
	if err := os.WriteFile(filepath.Join(in, "shop.orders-schema.sql"), []byte(ddl), 0o644); err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	b.WriteString("INSERT INTO `orders` VALUES ")
	for i := range 500 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d,'%s','u%d@example.com')", i, []string{"paid", "shipped"}[i%2], i)
	}
	b.WriteString(";\n")
	if err := os.WriteFile(filepath.Join(in, "shop.orders.00000.sql"), []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	stats, err := Run(context.Background(), Config{InputDir: in, OutputDir: out})
	if err != nil {
		t.Fatal(err)
	}
	if stats.RowsWritten != 500 {
		t.Fatalf("RowsWritten = %d", stats.RowsWritten)
	}
	files, _ := filepath.Glob(filepath.Join(out, "*", "shop", "orders.parquet"))
	if len(files) == 0 {
		t.Fatal("no orders.parquet written")
	}
	for _, f := range files {
		if got := dictColumns(t, f); !slices.Equal(got, []string{"status"}) {
			t.Errorf("%s: dictionary columns %v, want [status]", f, got)
		}
		md, err := ReadParquetMetadata(f)
		if err != nil {
			t.Fatal(err)
		}
		if md.RowCount != 500 {
			t.Errorf("%s: footer row count %d, want 500", f, md.RowCount)
		}
	}
}

// A column with both a dictionary and a bloom filter (#3657) gets both: the
// filter is there in every row group and holds every value the file holds.
// No writer asks for both today; this pins that asking would not lose the
// filter.
func TestTextDictionary_withBloomFilter(t *testing.T) {
	cols := []Column{
		{Name: "id", MySQLType: "int", ParquetType: MysqlToParquetNode("int")},
		{Name: "name", MySQLType: "varchar", ParquetType: MysqlToParquetNode("varchar")},
	}
	path := filepath.Join(t.TempDir(), "t.parquet")
	w, err := NewWriter(path, cols, WriterConfig{Compression: "zstd", RowGroupSize: 500, TextDictionary: true, BloomFilters: []string{"name"}})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2000 {
		if err := w.WriteRow([]string{strconv.Itoa(i), "n" + strconv.Itoa(i%7)}, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got := dictColumns(t, path); !slices.Equal(got, []string{"name"}) {
		t.Fatalf("dictionary columns %v, want [name]", got)
	}
	pf := openParquetFile(t, path)
	leaf, _ := pf.Schema().Lookup("name")
	for g, rg := range pf.RowGroups() {
		bf := rg.ColumnChunks()[leaf.ColumnIndex].BloomFilter()
		if bf == nil {
			t.Fatalf("row group %d: no bloom filter on name", g)
		}
		for k := range 7 {
			if ok, err := bf.Check(parquet.ValueOf("n" + strconv.Itoa(k))); err != nil || !ok {
				t.Fatalf("row group %d: the filter misses n%d (%v, %v)", g, k, ok, err)
			}
		}
	}
}
