package reconstruct

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/keyidx"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

// Tests of the stage builder (#3681, step 2). The chains are built the way a
// refresh builds them (deltaWindow -> publishWithTableDelta), then planned and
// staged, and B' is read back.

// writeBaseAt writes a table file of the given CREATE TABLE inside a snapshot
// directory of root at time at, the way a dump writes one: the anchor and the
// time in the footer. rows are mydumper text by column name; a missing name
// is NULL.
func writeBaseAt(t *testing.T, root string, at time.Time, create string, rows []map[string]string, extra map[string]string) string {
	t.Helper()
	cols, err := baseline.ParseSchemaText(create)
	if err != nil {
		t.Fatalf("ParseSchemaText: %v", err)
	}
	md := map[string]string{
		baseline.MetaKeyCreateTableSQL:    create,
		baseline.MetaKeyBinlogFile:        "binlog.000007",
		baseline.MetaKeyBinlogPos:         "4",
		baseline.MetaKeySnapshotTimestamp: at.UTC().Format(time.RFC3339),
	}
	for k, v := range extra {
		if v == "" {
			delete(md, k)
		} else {
			md[k] = v
		}
	}
	path := filepath.Join(root, SnapshotDirName(at), "mydb", "orders.parquet")
	w, err := baseline.NewWriter(path, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 7, Metadata: md})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		vals := make([]string, len(cols))
		nulls := make([]bool, len(cols))
		for i, c := range cols {
			v, ok := r[c.Name]
			vals[i], nulls[i] = v, !ok
		}
		if err := w.WriteRow(vals, nulls); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// planAndStage plans base and stages it under root.
func planAndStage(t *testing.T, base string, pk []metadata.ColumnMeta, at time.Time, root string) (string, *RewritePlan, error) {
	t.Helper()
	plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base, PKCols: pk, At: at})
	if err != nil {
		t.Fatalf("PlanRewrite: %v", err)
	}
	dir, err := StageRewrite(context.Background(), plan, StageConfig{Root: root})
	return dir, plan, err
}

func readStaged(t *testing.T, dir string) StagedRewrite {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, StagedMarkerFile))
	if err != nil {
		t.Fatal(err)
	}
	var s StagedRewrite
	if err := json.Unmarshal(b, &s); err != nil {
		t.Fatal(err)
	}
	return s
}

// dirEntries lists dir's names, nil when it does not exist.
func dirEntries(t *testing.T, dir string) []string {
	t.Helper()
	es, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range es {
		out = append(out, e.Name())
	}
	return out
}

// normRows reads a Parquet file's rows as sorted "col=value" strings, every
// value spelled the way the model spells it: bytes as hex, a fixed BINARY(n)
// without its trailing zero bytes (MySQL pads it; a row image carries it
// unpadded, so both spellings are the same value), NULL as <NULL>.
func normRows(t *testing.T, path string, fixedBinary map[string]bool) []string {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT * FROM read_parquet('" + strings.ReplaceAll(duckdbutil.FileGlob(path), "'", "''") + "')")
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	defer rows.Close()
	names, _ := rows.Columns()
	var out []string
	for rows.Next() {
		vals := make([]any, len(names))
		ptrs := make([]any, len(names))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		m := map[string]string{}
		for i, n := range names {
			m[n] = normValue(vals[i], fixedBinary[n])
		}
		out = append(out, rowString(m))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

func normValue(v any, fixed bool) string {
	switch x := v.(type) {
	case nil:
		return "<NULL>"
	case []byte:
		if fixed {
			x = []byte(strings.TrimRight(string(x), "\x00"))
		}
		return "0x" + hex.EncodeToString(x)
	case time.Time:
		return x.UTC().Format("2006-01-02 15:04:05.999999")
	default:
		return fmt.Sprint(x)
	}
}

func rowString(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + m[k]
	}
	return strings.Join(parts, "; ")
}

// zooChain writes the zoo base and two windows over it, and returns the
// newest table file (with a chain of two pairs).
func stageZooChain(t *testing.T, root string, t0 time.Time, mutate func(*tableDeltaPublish)) string {
	t.Helper()
	return stageChainOver(t, root, writeStampedBaseline(t, root, t0), t0, mutate)
}

// stageChainOver is stageZooChain over a zoo base already written at t0.
func stageChainOver(t *testing.T, root, base string, t0 time.Time, mutate func(*tableDeltaPublish)) string {
	t.Helper()
	cut := func(pos uint64) *query.BinlogPos { return &query.BinlogPos{File: "binlog.000009", Pos: pos} }
	first, _, err := deltaWindow(t, root, base, t0, changeMap(ins(9, "nine"), upd(1, "one-v2")), t0.Add(time.Minute), cut(100), mutate)
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := deltaWindow(t, root, first, t0.Add(time.Minute), changeMap(upd(9, "nine-v2"), del(2), ins(10, "ten")), t0.Add(2*time.Minute), cut(200), mutate)
	if err != nil {
		t.Fatal(err)
	}
	return second
}

// The footer of B' is the one a rewrite at pair N's cut stamps: pair N's time
// (never the clock), its anchor, event mark, cut by id and last id, no fold
// cut, the base's CREATE TABLE, and the source read counted to pair N.
func TestStageRewrite_footerIsPairN_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	n := 0
	mark := func(p *tableDeltaPublish) {
		n++
		p.cfg.eventMark = fmt.Sprintf("mark-%d", n)
		p.cfg.idOrder, p.cfg.cutEventID = true, uint64(500+n)
		p.fold.LastEventID = uint64(400 + n)
		p.ddlMark = fmt.Sprintf("ddl-%d", n)
	}
	// A dump's footer, so the source read is on record and the rewritten file's count of
	// folds since it can be checked.
	zrows, znulls := zooRows()
	var rows []map[string]string
	for i, r := range zrows {
		m := map[string]string{}
		for j, c := range zooColumns(t) {
			if !znulls[i][j] {
				m[c.Name] = r[j]
			}
		}
		rows = append(rows, m)
	}
	// And a lock mode and a capture gap line, which B' must carry: dropping
	// the gap line would publish a knowingly incomplete table as a clean one.
	dump := writeBaseAt(t, root, t0, zooCreateTableSQL, rows, map[string]string{
		baseline.MetaKeySnapshotProducer: baseline.ProducerDump,
		baseline.MetaKeyLockMode:         "test-lock-mode",
		baseline.MetaKeyCaptureGap:       "2026-04-30T00:00:00Z: a test gap",
	})
	base := stageChainOver(t, root, dump, t0, mark)
	bmeta, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatal(err)
	}
	d, err := readTableDelta(context.Background(), base, bmeta)
	if err != nil || d == nil {
		t.Fatal(err)
	}
	pairN := d.Meta
	if pairN.EventMark != "mark-2" || pairN.CutEventID != 502 || pairN.LastEventID != 402 || pairN.DDLMark != "ddl-2" {
		t.Fatalf("the fixture's pair N does not carry its marks: %+v", pairN)
	}
	requireKeyIndexRoom(t, stages)
	dir, plan, err := planAndStage(t, base, pkColsIntID(), t0.Add(3*time.Minute), stages)
	if err != nil {
		t.Fatal(err)
	}
	bPath := filepath.Join(dir, "mydb", "orders.parquet")
	got, err := baseline.ReadParquetMetadata(bPath)
	if err != nil {
		t.Fatal(err)
	}
	wantRead := baseline.ChainSourceRead(bmeta, &pairN).Next()
	if !wantRead.Known() || wantRead.Folds != 3 {
		t.Fatalf("fixture: the source read is %+v, want known and three folds (two pairs, then B')", wantRead)
	}
	for _, c := range []struct {
		name      string
		got, want any
	}{
		{"snapshot time", got.SnapshotTimestamp, pairN.SnapshotTimestamp},
		{"binlog file", got.BinlogFile, pairN.BinlogFile},
		{"binlog pos", got.BinlogPos, pairN.BinlogPos},
		{"event mark", got.EventMark, pairN.EventMark},
		{"cut event id", got.CutEventID, pairN.CutEventID},
		{"last event id", got.LastEventID, pairN.LastEventID},
		{"ddl mark", got.DDLMark, pairN.DDLMark},
		{"fold cut", got.FoldCut, ""},
		{"create table", got.CreateTableSQL, bmeta.CreateTableSQL},
		{"derived from", got.DerivedFrom, pairN.DeltaChainStart},
		{"derived from path", got.DerivedFromPath, base},
		{"producer", got.Producer, SnapshotProducerReconstruct},
		{"delta seq (a table file)", got.DeltaSeq, -1},
		{"last dump at", got.LastDumpAt, wantRead.At},
		{"fold generation", got.FoldGeneration, wantRead.Folds},
		{"lock mode", got.LockMode, "test-lock-mode"},
		{"capture gap", got.CaptureGap, "2026-04-30T00:00:00Z: a test gap"},
	} {
		if fmt.Sprint(c.got) != fmt.Sprint(c.want) {
			t.Errorf("B' footer %s = %v, want %v", c.name, c.got, c.want)
		}
	}
	if !got.SnapshotTimestamp.Equal(t0.Add(2 * time.Minute)) {
		t.Errorf("B' snapshot time = %s, want pair N's %s", got.SnapshotTimestamp, t0.Add(2*time.Minute))
	}
	// The key index is bound to B' where B' ends up, after the rename.
	if bound, err := keyidx.Bound(bPath); err != nil || !bound {
		t.Errorf("the key index beside B' is not bound to it: %v %v", bound, err)
	}
	s := readStaged(t, dir)
	if s.KeyIndex != "written" || s.KeyIndexReason != "" {
		t.Errorf("sidecar key index = %q (%q), want written", s.KeyIndex, s.KeyIndexReason)
	}
	// The checksum is the manifest's (CRC-32C, the standard check value
	// pinned so the polynomial cannot drift unnoticed).
	vec := filepath.Join(t.TempDir(), "check")
	if err := os.WriteFile(vec, []byte("123456789"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := baselineintegrity.CRC32CFile(vec); err != nil || got != "e3069283" {
		t.Fatalf("CRC-32C of the check string = %q, %v; want e3069283", got, err)
	}
	sum, err := baselineintegrity.CRC32CFile(bPath)
	if err != nil {
		t.Fatal(err)
	}
	bfi, _ := os.Stat(bPath)
	size := bfi.Size()
	fi, _ := os.Stat(base)
	if s.Seq != 1 || s.SeqLo != 1 || s.BaseAnchor != baseAnchorString(bmeta) || s.BaseSize != fi.Size() ||
		!s.ChainStart.Equal(pairN.DeltaChainStart) || s.Size != size || s.CRC32C != sum || s.Rows != 4 || !s.Verdict.Match ||
		s.BinlogPos != 200 || !s.RowCountChecked || s.EventMark != "mark-2" || s.CutEventID != 502 || s.DeltaRows != 4 || s.File != filepath.Join("mydb", "orders.parquet") {
		t.Errorf("sidecar = %+v", s)
	}
	if want := StageDir(stages, plan); dir != want || filepath.Base(dir) != SnapshotDirName(t0)+"-000001" {
		t.Errorf("stage dir = %s, want %s", dir, want)
	}
	if got := dirEntries(t, dir); !slices.Equal(got, []string{StagedMarkerFile, baseline.SuccessMarker, "mydb"}) {
		t.Errorf("stage holds %v", got)
	}
	if got := dirEntries(t, filepath.Dir(dir)); len(got) != 1 {
		t.Errorf("the table's staging directory holds %v, want the stage alone", got)
	}
}

// Every reason a chain may not be staged refuses it, before anything is
// written, and says why. The size rules are not among them: they are what a
// stage is for.
func TestPlanRewrite_refusals_3681(t *testing.T) {
	noCompaction(t)
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	ctx := context.Background()
	plan := func(in RewritePlanInput) error {
		if in.Schema == "" {
			in.Schema, in.Table = "mydb", "orders"
		}
		if in.PKCols == nil {
			in.PKCols = pkColsIntID()
		}
		if in.At.IsZero() {
			in.At = t0.Add(5 * time.Minute)
		}
		_, err := PlanRewrite(ctx, in)
		return err
	}
	refused := func(name string, err error, want string) {
		t.Helper()
		if !errors.Is(err, ErrRewriteRefused) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want a refusal naming %q", name, err, want)
		}
	}
	zoo := []map[string]string{{"id": "1", "name": "a"}}

	refused("S3", plan(RewritePlanInput{BasePath: "s3://bucket/x/mydb/orders.parquet"}), "S3")

	root := t.TempDir()
	chained := stageZooChain(t, root, t0, nil)
	refused("no key", plan(RewritePlanInput{BasePath: chained, PKCols: []metadata.ColumnMeta{}}), "no primary key")
	refused("age", plan(RewritePlanInput{BasePath: chained, At: t0.Add(25 * time.Hour)}), "old")
	refused("chain floor", plan(RewritePlanInput{BasePath: chained, ChainStartFloor: t0}), "too close to the oldest events")
	if err := plan(RewritePlanInput{BasePath: chained}); err != nil {
		t.Fatalf("the chain itself: %v", err)
	}
	// Past both size rules (the share of the base and the upserts line), as
	// the refresh judges them: still planned.
	noSizeFloor(t)
	prevFrac := tableDeltaMaxFraction
	tableDeltaMaxFraction = 1e-9
	sized, err := PlanRewrite(ctx, RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: chained, PKCols: pkColsIntID(), At: t0.Add(5*time.Minute)})
	if err != nil {
		t.Errorf("a chain past the size rules was refused: %v", err)
	} else {
		frac := chainCompactReason(sized.delta, sized.BaseSize, nil, t0.Add(time.Hour), true, "", time.Time{}, time.Time{}, 0)
		line := chainCompactReason(sized.delta, 1<<40, nil, t0.Add(time.Hour), true, "", time.Time{}, time.Time{}, 1)
		if !strings.Contains(frac, "% of the table") || !strings.Contains(line, "the most a refresh leaves beside a table") {
			t.Errorf("the fixture is not past the size rules the refresh applies: share %q, line %q", frac, line)
		}
	}
	tableDeltaMaxFraction = prevFrac

	refused("no chain", plan(RewritePlanInput{BasePath: writeStampedBaseline(t, t.TempDir(), t0)}), "no chain")

	pg := writeBaseAt(t, t.TempDir(), t0, zooCreateTableSQL, zoo, map[string]string{baseline.MetaKeyPGRelation: "x"})
	refused("PostgreSQL", plan(RewritePlanInput{BasePath: pg}), "PostgreSQL")

	noCreate := writeBaseAt(t, t.TempDir(), t0, zooCreateTableSQL, zoo, map[string]string{baseline.MetaKeyCreateTableSQL: ""})
	refused("no CREATE TABLE", plan(RewritePlanInput{BasePath: noCreate}), "no CREATE TABLE")

	noAnchor := writeBaseAt(t, t.TempDir(), t0, zooCreateTableSQL, zoo, map[string]string{baseline.MetaKeyBinlogFile: "", baseline.MetaKeyBinlogPos: ""})
	refused("no anchor", plan(RewritePlanInput{BasePath: noAnchor}), "no binlog position")

	reservedSQL := "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `filename` varchar(10) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"
	reserved := writeBaseAt(t, t.TempDir(), t0, reservedSQL, []map[string]string{{"id": "1"}}, nil)
	refused("reserved column", plan(RewritePlanInput{BasePath: reserved}), "column named filename")

	// A VECTOR column a build before it was binary stored as a STRING.
	vecSQL := "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `v` vector(3) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"
	vecBase := filepath.Join(t.TempDir(), SnapshotDirName(t0), "mydb", "orders.parquet")
	w, err := baseline.NewWriter(vecBase, []baseline.Column{
		{Name: "id", MySQLType: "int", ParquetType: baseline.MysqlToParquetNode("int")},
		{Name: "v", MySQLType: "varchar", ParquetType: baseline.MysqlToParquetNode("varchar")},
	}, baseline.WriterConfig{Compression: "none", RowGroupSize: 10, Metadata: map[string]string{
		baseline.MetaKeyCreateTableSQL: vecSQL, baseline.MetaKeyBinlogFile: "binlog.000007", baseline.MetaKeyBinlogPos: "4",
		baseline.MetaKeySnapshotTimestamp: t0.Format(time.RFC3339),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteRow([]string{"1", "0x0000803F00002040000040C0"}, []bool{false, false}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	refused("binary stored as text", plan(RewritePlanInput{BasePath: vecBase}), "as text")

	legacyRoot := t.TempDir()
	legacy := writeStampedBaseline(t, legacyRoot, t0)
	writeLegacyPair(t, legacy, t0, query.BinlogPos{File: "binlog.000009", Pos: 500}, []int64{1}, []map[string]any{zooRow(9, "nine")})
	refused("legacy chain", plan(RewritePlanInput{BasePath: legacy}), "older layout")

	// Half a pair: the chain is set aside.
	halfRoot := t.TempDir()
	half := stageZooChain(t, halfRoot, t0, nil)
	_, ups := baseline.TableDeltaPaths(half, 1)
	if err := os.Remove(ups); err != nil {
		t.Fatal(err)
	}
	refused("set-aside chain", plan(RewritePlanInput{BasePath: half}), "set aside")

	// The sequence limit, through the function PlanRewrite asks.
	full := &tableDelta{Meta: baseline.DumpMetadata{DeltaSeq: baseline.TableDeltaMaxSeq, DeltaChainStart: t0}}
	if got := chainHardReason(full, nil, t0, true, "", time.Time{}, time.Time{}); !strings.Contains(got, "sequence reached") {
		t.Errorf("sequence limit: %q", got)
	}
}

// No disk: refused before anything is written, asked for about twice the
// base plus its chain, on the staging filesystem.
func TestStageRewrite_diskRefusal_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil)
	plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base, PKCols: pkColsIntID(), At: t0.Add(5*time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	full := errors.New("no space left (test)")
	var askedDir string
	var asked int64
	_, err = StageRewrite(context.Background(), plan, StageConfig{Root: stages, SpaceCheck: func(dir string, need int64) error {
		askedDir, asked = dir, need
		return full
	}})
	if !errors.Is(err, full) {
		t.Fatalf("err = %v, want the disk refusal", err)
	}
	if want := 2*plan.BaseSize + plan.delta.PairSize; asked != want || askedDir != filepath.Join(stages, "mydb", "orders") {
		t.Errorf("asked %d bytes on %s, want %d on the table's staging directory", asked, askedDir, want)
	}
	if got := dirEntries(t, filepath.Join(stages, "mydb", "orders")); len(got) != 0 {
		t.Errorf("a refused stage left %v", got)
	}
}

// A damaged B' is never offered: the comparison (or the read under it)
// refuses it, _SUCCESS is never written, and nothing is left.
func TestStageRewrite_damagedFileIsRefused_3681(t *testing.T) {
	noCompaction(t)
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	rewrite := func(t *testing.T, path, sel string) {
		db, err := sql.Open("duckdb", "")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		tmp := path + ".tmp.parquet"
		src := "read_parquet('" + path + "')"
		if _, err := db.Exec(fmt.Sprintf("COPY (%s) TO '%s' (FORMAT PARQUET)", strings.ReplaceAll(sel, "%s", src), tmp)); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, path); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name   string
		damage func(t *testing.T, path string)
		want   string
	}{
		{"short", func(t *testing.T, path string) {
			fi, _ := os.Stat(path)
			if err := os.Truncate(path, fi.Size()/2); err != nil {
				t.Fatal(err)
			}
		}, "compare the rewritten file"},
		{"a row repeated", func(t *testing.T, path string) {
			rewrite(t, path, "SELECT * FROM %s UNION ALL SELECT * FROM %s WHERE id = 9")
		}, "the right state holds a key more than once"},
		{"a row dropped", func(t *testing.T, path string) {
			rewrite(t, path, "SELECT * FROM %s WHERE id <> 9")
		}, "the states hold 4 and 3 rows"},
		{"a value changed", func(t *testing.T, path string) {
			rewrite(t, path, "SELECT * REPLACE (CASE WHEN id = 9 THEN 'x' ELSE name END AS name) FROM %s")
		}, "with different contents"},
		{"bytes flipped", func(t *testing.T, path string) {
			b, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			for i := 4; i < len(b)/2; i += 7 {
				b[i] ^= 0x5a
			}
			if err := os.WriteFile(path, b, 0o644); err != nil {
				t.Fatal(err)
			}
		}, "compare the rewritten file"},
	} {
		t.Run(c.name, func(t *testing.T) {
			root, stages := t.TempDir(), t.TempDir()
			base := stageZooChain(t, root, t0, nil)
			prevWrite, prevCompare := stageAfterWrite, stageBeforeCompare
			t.Cleanup(func() { stageAfterWrite, stageBeforeCompare = prevWrite, prevCompare })
			damaged, compared := false, false
			stageAfterWrite = func(path string, _ *TableReport) error {
				c.damage(t, path)
				damaged = true
				return nil
			}
			stageBeforeCompare = func(dir string) {
				compared = true
				// Nothing says "finished" before the comparison has run.
				for _, f := range []string{baseline.SuccessMarker, StagedMarkerFile} {
					if _, err := os.Stat(filepath.Join(dir, f)); err == nil {
						t.Errorf("%s exists before the comparison", f)
					}
				}
			}
			dir, plan, err := planAndStage(t, base, pkColsIntID(), t0.Add(5*time.Minute), stages)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want %q", err, c.want)
			}
			if !damaged || !compared || dir != "" {
				t.Fatalf("damaged=%v compared=%v dir=%q", damaged, compared, dir)
			}
			if _, err := os.Stat(StageDir(stages, plan)); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("a refused stage is there: %v", err)
			}
			if got := dirEntries(t, filepath.Join(stages, "mydb", "orders")); len(got) != 0 {
				t.Errorf("a refused stage left %v", got)
			}
		})
	}
}

// Pair N's row count is checked: a B' that matches its chain but not the
// count pair N recorded is refused.
func TestStageRewrite_pairRowCountIsChecked_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := writeStampedBaseline(t, root, t0)
	cut := func(pos uint64) *query.BinlogPos { return &query.BinlogPos{File: "binlog.000009", Pos: pos} }
	first, _, err := deltaWindow(t, root, base, t0, changeMap(ins(9, "nine")), t0.Add(time.Minute), cut(100), nil)
	if err != nil {
		t.Fatal(err)
	}
	// One insert counted twice: pair 1 records 5 rows where the state holds 4.
	second, _, err := deltaWindow(t, root, first, t0.Add(time.Minute), changeMap(upd(9, "nine-v2")), t0.Add(2*time.Minute), cut(200),
		func(p *tableDeltaPublish) { p.fold.Inserts++ })
	if err != nil {
		t.Fatal(err)
	}
	bmeta, _ := baseline.ReadParquetMetadata(second)
	d, _ := readTableDelta(context.Background(), second, bmeta)
	if d == nil || d.Meta.DeltaRows != 5 {
		t.Fatalf("fixture: pair N records %+v", d)
	}
	_, _, err = planAndStage(t, second, pkColsIntID(), t0.Add(5*time.Minute), stages)
	if err == nil || !strings.Contains(err.Error(), "holds 4 rows, and pair 1 records 5") {
		t.Fatalf("err = %v, want the row count refusal", err)
	}
	if got := dirEntries(t, filepath.Join(stages, "mydb", "orders")); len(got) != 0 {
		t.Errorf("a refused stage left %v", got)
	}
}

// The plan pins the pairs it listed: one written beside the base afterwards
// is not in B'. Planned again, the same pair is (so it is a pair that would
// have changed the result).
func TestStageRewrite_pinsTheChain_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil) // pairs 0 and 1
	plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base, PKCols: pkColsIntID(), At: t0.Add(5*time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	next, _, err := deltaWindow(t, root, base, t0.Add(2*time.Minute), changeMap(ins(11, "eleven"), del(1)), t0.Add(3*time.Minute),
		&query.BinlogPos{File: "binlog.000009", Pos: 300}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Pair 2 arrives beside the planned base.
	srcPos, srcUps := baseline.TableDeltaPaths(next, 2)
	dstPos, dstUps := baseline.TableDeltaPaths(base, 2)
	for _, p := range [][2]string{{srcPos, dstPos}, {srcUps, dstUps}} {
		b, err := os.ReadFile(p[0])
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p[1], b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	dir, err := StageRewrite(context.Background(), plan, StageConfig{Root: stages})
	if err != nil {
		t.Fatal(err)
	}
	ids := func(path string) []string {
		var out []string
		for _, r := range normRows(t, path, nil) {
			out = append(out, strings.SplitN(strings.SplitN(r, "id=", 2)[1], ";", 2)[0])
		}
		sort.Strings(out)
		return out
	}
	if got, want := ids(filepath.Join(dir, "mydb", "orders.parquet")), []string{"1", "10", "3", "9"}; !slices.Equal(got, want) {
		t.Errorf("B' holds ids %v, want the state at pair 1 %v", got, want)
	}
	if s := readStaged(t, dir); s.Seq != 1 {
		t.Errorf("sidecar seq = %d, want 1", s.Seq)
	}
	// Planned now, pair 2 is in.
	dir2, _, err := planAndStage(t, base, pkColsIntID(), t0.Add(5*time.Minute), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if got, want := ids(filepath.Join(dir2, "mydb", "orders.parquet")), []string{"10", "11", "3", "9"}; !slices.Equal(got, want) {
		t.Errorf("planned after pair 2: ids %v, want %v", got, want)
	}
}

// An empty table, a chain whose net effect is nothing, and a chain that
// empties the table.
func TestStageRewrite_emptyStates_3681(t *testing.T) {
	noCompaction(t)
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	cut := func(pos uint64) *query.BinlogPos { return &query.BinlogPos{File: "binlog.000009", Pos: pos} }
	t.Run("empty table, empty window", func(t *testing.T) {
		root := t.TempDir()
		base := writeBaseAt(t, root, t0, zooCreateTableSQL, nil, nil)
		nb, _, err := deltaWindow(t, root, base, t0, changeMap(), t0.Add(time.Minute), cut(100), nil)
		if err != nil {
			t.Fatal(err)
		}
		dir, _, err := planAndStage(t, nb, pkColsIntID(), t0.Add(5*time.Minute), t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if got := normRows(t, filepath.Join(dir, "mydb", "orders.parquet"), nil); len(got) != 0 {
			t.Errorf("B' = %v, want no rows", got)
		}
		if s := readStaged(t, dir); s.Rows != 0 || !s.Verdict.Match {
			t.Errorf("sidecar = %+v", s)
		}
	})
	t.Run("net nothing", func(t *testing.T) {
		root := t.TempDir()
		base := writeStampedBaseline(t, root, t0)
		before := normRows(t, base, nil)
		a, _, err := deltaWindow(t, root, base, t0, changeMap(ins(9, "nine")), t0.Add(time.Minute), cut(100), nil)
		if err != nil {
			t.Fatal(err)
		}
		b, _, err := deltaWindow(t, root, a, t0.Add(time.Minute), changeMap(del(9)), t0.Add(2*time.Minute), cut(200), nil)
		if err != nil {
			t.Fatal(err)
		}
		dir, _, err := planAndStage(t, b, pkColsIntID(), t0.Add(5*time.Minute), t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if got := normRows(t, filepath.Join(dir, "mydb", "orders.parquet"), nil); !slices.Equal(got, before) {
			t.Errorf("B' = %v\nwant the base %v", got, before)
		}
	})
	t.Run("emptied", func(t *testing.T) {
		root := t.TempDir()
		base := writeStampedBaseline(t, root, t0)
		a, _, err := deltaWindow(t, root, base, t0, changeMap(del(1), del(2), del(3)), t0.Add(time.Minute), cut(100), nil)
		if err != nil {
			t.Fatal(err)
		}
		dir, _, err := planAndStage(t, a, pkColsIntID(), t0.Add(5*time.Minute), t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if got := normRows(t, filepath.Join(dir, "mydb", "orders.parquet"), nil); len(got) != 0 {
			t.Errorf("B' = %v, want no rows", got)
		}
	})
}

// Pair N inside a range pair: after a minor compaction folded pairs 0..3
// into one range pair and a refresh adopted it, the chain is that pair alone,
// and it stages like any other.
func TestStageRewrite_rangePair_3681(t *testing.T) {
	noCompaction(t)
	root, compactDir, stages := t.TempDir(), t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := writeStampedBaseline(t, root, t0)
	prevTime := t0
	windows := []map[string]*query.ResultRow{
		changeMap(ins(9, "nine")), changeMap(upd(9, "nine-v2"), del(2)),
		changeMap(ins(2, "two-again")), changeMap(upd(1, "one-v2"), ins(12, "twelve")),
	}
	for i, w := range windows {
		at := t0.Add(time.Duration(i+1) * time.Minute)
		nb, _, err := deltaWindow(t, root, base, prevTime, w, at, &query.BinlogPos{File: "binlog.000009", Pos: uint64(100 * (i + 1))}, nil)
		if err != nil {
			t.Fatal(err)
		}
		base, prevTime = nb, at
	}
	before := normRows(t, materializedState(t, base), nil)
	chain, err := baseline.ListTableDelta(context.Background(), base)
	if err != nil {
		t.Fatal(err)
	}
	bmeta, _ := baseline.ReadParquetMetadata(base)
	prev, _ := readTableDelta(context.Background(), base, bmeta)
	stage := CompactionDir(compactDir, "mydb", "orders", prev.Meta.DeltaChainStart)
	if _, err := CompactTableDeltaMinor(context.Background(), base, chain, 0, 3, stage); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage, baseline.SuccessMarker), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	at := prevTime.Add(time.Minute)
	nb, rep, err := deltaWindow(t, root, base, prevTime, changeMap(), at, &query.BinlogPos{File: "binlog.000009", Pos: 900},
		func(p *tableDeltaPublish) { p.cfg.CompactDir = compactDir })
	if err != nil {
		t.Fatal(err)
	}
	c, _ := baseline.ListTableDelta(context.Background(), nb)
	if rep.DeltaCompactedRange != "0-3" || c == nil || len(c.Files) != 1 || !c.Last().Range() {
		t.Fatalf("fixture: the chain is not one range pair: %+v %+v", rep, c)
	}
	dir, _, err := planAndStage(t, nb, pkColsIntID(), at.Add(time.Minute), stages)
	if err != nil {
		t.Fatal(err)
	}
	if got := normRows(t, filepath.Join(dir, "mydb", "orders.parquet"), nil); !slices.Equal(got, before) {
		t.Errorf("B' = %v\nwant %v", got, before)
	}
	if s := readStaged(t, dir); s.Seq != 3 || s.SeqLo != 0 || s.BinlogPos != 400 {
		t.Errorf("sidecar = %+v, want pair 0-3 at position 400", s)
	}
}

// materializedState writes base with its chain applied to a file and returns
// its path.
func materializedState(t *testing.T, base string) string {
	t.Helper()
	bmeta, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatal(err)
	}
	d, err := readTableDelta(context.Background(), base, bmeta)
	if err != nil || d == nil {
		t.Fatalf("no chain beside %s: %v", base, err)
	}
	tmp, cleanup, err := materializeBaseWithDelta(context.Background(), base, d, duckdbutil.Tuning{}, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	return tmp
}

// Two stages of the same chain at once: one is offered, the other says a
// stage is already there, and no work is left behind.
func TestStageRewrite_twoAtOnce_3681(t *testing.T) {
	noCompaction(t)
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, root, t0, nil)
	plan, err := PlanRewrite(context.Background(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: base, PKCols: pkColsIntID(), At: t0.Add(5*time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	// Both calls pass the first look before either compares, so one of them
	// reaches the rename after the other's stage took the name.
	prevCompare, prevLost := stageBeforeCompare, stageLostRename
	t.Cleanup(func() { stageBeforeCompare, stageLostRename = prevCompare, prevLost })
	var barrier sync.WaitGroup
	barrier.Add(2)
	stageBeforeCompare = func(string) {
		barrier.Done()
		done := make(chan struct{})
		go func() { barrier.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(time.Minute):
			t.Error("the other stage never reached the comparison")
		}
	}
	var lost int
	var lostMu sync.Mutex
	stageLostRename = func() { lostMu.Lock(); lost++; lostMu.Unlock() }
	var wg sync.WaitGroup
	errs := make([]error, 2)
	dirs := make([]string, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dirs[i], errs[i] = StageRewrite(context.Background(), plan, StageConfig{Root: stages})
		}()
	}
	wg.Wait()
	ok, staged := 0, 0
	for i, err := range errs {
		switch {
		case err == nil:
			ok++
			if dirs[i] != StageDir(stages, plan) {
				t.Errorf("dir = %s", dirs[i])
			}
		case errors.Is(err, ErrRewriteStaged):
			staged++
		default:
			t.Errorf("unexpected error: %v", err)
		}
	}
	if ok != 1 || staged != 1 || lost != 1 {
		t.Fatalf("ok=%d staged=%d lost renames=%d errs=%v", ok, staged, lost, errs)
	}
	stageBeforeCompare, stageLostRename = prevCompare, prevLost
	if got := dirEntries(t, filepath.Join(stages, "mydb", "orders")); len(got) != 1 {
		t.Errorf("staging directory holds %v, want the one stage", got)
	}
	// A finished stage is not done again.
	if _, err := StageRewrite(context.Background(), plan, StageConfig{Root: stages}); !errors.Is(err, ErrRewriteStaged) {
		t.Errorf("staged again: %v", err)
	}
}
