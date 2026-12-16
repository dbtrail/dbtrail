package baseline

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
)

// #3655: the Parquet files of a MySQL server are written with row groups of
// DuckDB's own default, 122,880 rows, instead of 500,000.

// rowGroupRows is the row count of each row group of the Parquet file at path.
func rowGroupRows(t *testing.T, path string) []int64 {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	pf, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	var out []int64
	for _, rg := range pf.Metadata().RowGroups {
		out = append(out, rg.NumRows)
	}
	return out
}

// wantDefaultGroups fails unless path holds one full row group of
// DefaultRowGroupSize rows and then one row.
func wantDefaultGroups(t *testing.T, what, path string) {
	t.Helper()
	if got, want := fmt.Sprint(rowGroupRows(t, path)), fmt.Sprint([]int64{DefaultRowGroupSize, 1}); got != want {
		t.Errorf("%s: row groups %s, want %s", what, got, want)
	}
}

func TestDefaultRowGroupSizeIsDuckDBs(t *testing.T) {
	if DefaultRowGroupSize != 122_880 {
		t.Fatalf("DefaultRowGroupSize = %d, want DuckDB's 122880", DefaultRowGroupSize)
	}
}

// A run that names no size (the daemon's full backups do not) writes
// groups of DefaultRowGroupSize.
func TestRun_noRowGroupSizeWritesTheDefault(t *testing.T) {
	in, out := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(in, "metadata"), []byte(sampleMetadata), 0o644); err != nil {
		t.Fatal(err)
	}
	const ddl = "CREATE TABLE `users` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"
	if err := os.WriteFile(filepath.Join(in, "shop.users-schema.sql"), []byte(ddl), 0o644); err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for i := range DefaultRowGroupSize + 1 {
		b.WriteString(strconv.Itoa(i))
		b.WriteByte('\n')
	}
	if err := os.WriteFile(filepath.Join(in, "shop.users.00000.dat"), []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	stats, err := Run(context.Background(), Config{InputDir: in, OutputDir: out, Compression: "none"})
	if err != nil {
		t.Fatal(err)
	}
	if stats.RowsWritten != DefaultRowGroupSize+1 {
		t.Fatalf("RowsWritten = %d", stats.RowsWritten)
	}
	// The snapshot's folder and its "current" link name the same file.
	files, _ := filepath.Glob(filepath.Join(out, "*", "shop", "users.parquet"))
	if len(files) == 0 {
		t.Fatal("no users.parquet written")
	}
	for _, f := range files {
		wantDefaultGroups(t, f, f)
	}
}

// A refresh's pair writes both of its files with groups of
// DefaultRowGroupSize.
func TestWriteTableDeltaPair_writesTheDefaultRowGroups(t *testing.T) {
	dir := t.TempDir()
	base, cols := writeIntBase(t, dir, DefaultRowGroupSize+1, DefaultRowGroupSize)
	dead := make([]int64, DefaultRowGroupSize+1)
	for i := range dead {
		dead[i] = int64(i)
	}
	writeUpdatePair(t, base, cols, 0, dead, -1)
	posdel, upserts := TableDeltaPaths(base, 0)
	wantDefaultGroups(t, ".posdel", posdel)
	wantDefaultGroups(t, ".upserts", upserts)
}

// writeIntBase writes base.parquet of rows rows (id, n) with n = id, in row
// groups of groupRows rows.
func writeIntBase(t *testing.T, dir string, rows, groupRows int) (string, []Column) {
	t.Helper()
	base := filepath.Join(dir, "items.parquet")
	cols := []Column{
		{Name: "id", MySQLType: "int", ParquetType: parquet.Leaf(parquet.Int32Type)},
		{Name: "n", MySQLType: "bigint", ParquetType: parquet.Leaf(parquet.Int64Type)},
	}
	w, err := NewWriter(base, cols, WriterConfig{Compression: "zstd", RowGroupSize: groupRows,
		Metadata: map[string]string{MetaKeyBinlogFile: "b.1", MetaKeyBinlogPos: "1"}})
	if err != nil {
		t.Fatal(err)
	}
	for i := range rows {
		s := strconv.Itoa(i)
		if err := w.WriteRow([]string{s, s}, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return base, cols
}

func pairMetadata(seq int) map[string]string {
	return map[string]string{MetaKeyBinlogFile: "b.1", MetaKeyBinlogPos: fmt.Sprint(seq + 2),
		MetaKeyDeltaBaseAnchor: "b.1:1", MetaKeyDeltaBaseSize: "1"}
}

// writeUpdatePair writes pair seq of base: every row at a position in dead
// (the base holds id = position) is updated to n = id * mult. Without
// groupRows both files go through WriteTableDeltaPair; with it they are
// written by hand with groups of that size, as a build before #3655 wrote
// them with 500,000.
func writeUpdatePair(t *testing.T, base string, cols []Column, seq int, dead []int64, mult int64, groupRows ...int) {
	t.Helper()
	upsCols, err := TableDeltaColumns(cols)
	if err != nil {
		t.Fatal(err)
	}
	idx := map[string]int{}
	for i, c := range upsCols {
		idx[c.Name] = i
	}
	upsert := func(emit func([]string, []bool) error) error {
		for _, p := range dead {
			r, nulls := make([]string, len(upsCols)), make([]bool, len(upsCols))
			r[idx[TableDeltaPKColumn]] = strconv.FormatInt(p, 10)
			r[idx[TableDeltaOpColumn]] = TableDeltaOpUpsert
			r[idx["id"]], r[idx["n"]] = strconv.FormatInt(p, 10), strconv.FormatInt(p*mult, 10)
			if err := emit(r, nulls); err != nil {
				return err
			}
		}
		return nil
	}
	md := pairMetadata(seq)
	if len(groupRows) == 0 {
		if err := WriteTableDeltaPair(base, seq, cols, md, dead, upsert); err != nil {
			t.Fatal(err)
		}
		return
	}
	md = WithDeltaSeq(md, seq)
	posdel, upsPath := TableDeltaPaths(base, seq)
	posCols, err := PosdelColumns()
	if err != nil {
		t.Fatal(err)
	}
	pw, err := NewWriter(posdel, posCols, WriterConfig{Compression: "zstd", RowGroupSize: groupRows[0], Metadata: md})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range dead {
		if err := pw.WriteRow([]string{strconv.FormatInt(p, 10)}, []bool{false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	uw, err := NewWriter(upsPath, upsCols, WriterConfig{Compression: "zstd", RowGroupSize: groupRows[0], Metadata: md})
	if err != nil {
		t.Fatal(err)
	}
	if err := upsert(uw.WriteRow); err != nil {
		t.Fatal(err)
	}
	if err := uw.Close(); err != nil {
		t.Fatal(err)
	}
}

// A chain whose base and first pair a build before #3655 wrote, with
// 500,000-row groups, and whose second pair this build writes, with groups
// of DefaultRowGroupSize, reads as the state its changes say: the views
// read positions and keys, never the size of a row group. The second pair's
// dead rows cross the boundary of its own row groups and lie inside the
// base's one group; the first pair's dead row is in neither of its groups.
func TestTableDeltaState_oldAndNewRowGroupsInOneChain(t *testing.T) {
	const legacy = 500_000
	rows := 2*DefaultRowGroupSize + 10
	dir := t.TempDir()
	base, cols := writeIntBase(t, dir, rows, legacy)
	writeUpdatePair(t, base, cols, 0, []int64{5}, -1, legacy)
	dead := make([]int64, DefaultRowGroupSize+1)
	for i := range dead {
		dead[i] = int64(10 + i)
	}
	writeUpdatePair(t, base, cols, 1, dead, 1000)

	posdel1, upserts1 := TableDeltaPaths(base, 1)
	if got := len(rowGroupRows(t, base)); got != 1 {
		t.Fatalf("the base has %d row groups, want the one a 500,000-row group makes", got)
	}
	wantDefaultGroups(t, "the new .posdel", posdel1)
	wantDefaultGroups(t, "the new .upserts", upserts1)

	var posdels, upserts []string
	for seq := range 2 {
		p, u := TableDeltaPaths(base, seq)
		posdels, upserts = append(posdels, "'"+p+"'"), append(upserts, "'"+u+"'")
	}
	state := TableDeltaStateSQL("'"+base+"'", "["+strings.Join(posdels, ", ")+"]", "["+strings.Join(upserts, ", ")+"]", base, "")

	// Every id once; n = id, but id 5 (pair 0) is -5 and ids 10 to
	// 10+DefaultRowGroupSize (pair 1) are id*1000.
	var wantSum int64
	for i := range int64(rows) {
		switch {
		case i == 5:
			wantSum -= 5
		case i >= 10 && i <= 10+DefaultRowGroupSize:
			wantSum += i * 1000
		default:
			wantSum += i
		}
	}
	got := queryRows(t, "", "SELECT count(*) AS c, count(DISTINCT id) AS d, sum(n) AS s FROM ("+state+")")
	if want := fmt.Sprintf("c=%d d=%d s=%d", rows, rows, wantSum); len(got) != 1 || got[0] != want {
		t.Fatalf("state over the mixed chain: %v, want %s", got, want)
	}
	spot := queryRows(t, "", "SELECT id, n FROM ("+state+") WHERE id IN (4, 5, 10, "+
		strconv.Itoa(10+DefaultRowGroupSize)+", "+strconv.Itoa(11+DefaultRowGroupSize)+", "+strconv.Itoa(rows-1)+")")
	want := []string{
		fmt.Sprintf("id=%d n=%d", 10, 10000),
		fmt.Sprintf("id=%d n=%d", 10+DefaultRowGroupSize, (10+DefaultRowGroupSize)*1000),
		fmt.Sprintf("id=%d n=%d", 11+DefaultRowGroupSize, 11+DefaultRowGroupSize),
		fmt.Sprintf("id=%d n=%d", rows-1, rows-1),
		"id=4 n=4",
		"id=5 n=-5",
	}
	if fmt.Sprint(spot) != fmt.Sprint(want) {
		t.Errorf("rows of the mixed chain:\n got %v\nwant %v", spot, want)
	}

	// The one-pair read over a range of dead rows (#2478) takes its range
	// from the statistics of every row group of the new posdel, wherever
	// they fall in the old base's one group.
	footer, err := ReadTableDeltaPosdelFooter(posdel1)
	if err != nil {
		t.Fatal(err)
	}
	if footer.Range == nil || footer.Range.Lo != 10 || footer.Range.Hi != 10+DefaultRowGroupSize {
		t.Fatalf("posdel range %+v, want 10 to %d", footer.Range, 10+DefaultRowGroupSize)
	}
	one := TableDeltaOnePairRangeStateSQL("'"+base+"'", "'"+posdel1+"'", "'"+upserts1+"'", *footer.Range, "")
	var wantOne int64
	for i := range int64(rows) {
		if i >= 10 && i <= 10+DefaultRowGroupSize {
			wantOne += i * 1000
		} else {
			wantOne += i
		}
	}
	got = queryRows(t, "", "SELECT count(*) AS c, sum(n) AS s FROM ("+one+")")
	if want := fmt.Sprintf("c=%d s=%d", rows, wantOne); len(got) != 1 || got[0] != want {
		t.Fatalf("one-pair range read over the old base: %v, want %s", got, want)
	}
}
