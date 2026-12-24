package reconstruct

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

const dropBase3749 = "/*!40101 SET NAMES binary*/;\n" +
	"CREATE TABLE `orders` (\n" +
	"  `id` int NOT NULL,\n" +
	"  `note` varchar(64) DEFAULT NULL,\n" +
	"  `flag` int NOT NULL DEFAULT '0',\n" +
	"  `extra` int DEFAULT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB;\n"

func snapshot3749(names ...string) *metadata.TableMeta {
	tm := &metadata.TableMeta{Schema: "mydb", Table: "orders", PKColumns: []string{"id"}}
	for _, n := range names {
		c := metadata.ColumnMeta{Name: n, DataType: "int", ColumnType: "int", IsNullable: "YES"}
		switch n {
		case "id":
			c.IsNullable, c.IsPK = "NO", true
		case "flag":
			c.IsNullable = "NO"
		case "note":
			c.DataType, c.ColumnType, c.CharacterSet = "varchar", "varchar(64)", "utf8mb4"
		}
		tm.Columns = append(tm.Columns, c)
	}
	return tm
}

func drops3749(cols ...string) []windowDrop {
	return []windowDrop{{at: "2026-12-24T10:01:00Z (binlog.000003:2000)", cols: cols}}
}

func TestWithoutColumnLines_3749(t *testing.T) {
	for _, c := range []struct {
		name, in string
		drop     []string
		want     string // a fragment the result must hold, or the reason when why is set
		gone     string
		why      bool
	}{
		{name: "a middle column", in: dropBase3749, drop: []string{"flag"},
			want: "  `note` varchar(64) DEFAULT NULL,\n  `extra` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n", gone: "`flag`"},
		{name: "two, by another case", in: dropBase3749, drop: []string{"EXTRA", "Note"},
			want: "  `id` int NOT NULL,\n  `flag` int NOT NULL DEFAULT '0',\n  PRIMARY KEY (`id`)\n", gone: "`extra`"},
		{name: "the last line of a body with no key", drop: []string{"b"},
			in:   "CREATE TABLE `t` (\n  `a` int DEFAULT NULL,\n  `b` int DEFAULT NULL\n) ENGINE=InnoDB;\n",
			want: "CREATE TABLE `t` (\n  `a` int DEFAULT NULL\n) ENGINE=InnoDB;\n", gone: "`b`"},
		{name: "the first of a body with no key", drop: []string{"a"},
			in:   "CREATE TABLE `t` (\n  `a` int DEFAULT NULL,\n  `b` int DEFAULT NULL\n) ENGINE=InnoDB;\n",
			want: "CREATE TABLE `t` (\n  `b` int DEFAULT NULL\n) ENGINE=InnoDB;\n", gone: "`a`"},
		{name: "the head is kept", in: dropBase3749, drop: []string{"flag"}, want: "/*!40101 SET NAMES binary*/;\nCREATE TABLE `orders` (\n"},
		{name: "every column", drop: []string{"a"}, why: true, want: "every column",
			in: "CREATE TABLE `t` (\n  `a` int DEFAULT NULL\n) ENGINE=InnoDB;\n"},
		{name: "a column with no line", in: dropBase3749, drop: []string{"nope"}, why: true, want: "has no line"},
		{name: "one line", in: "CREATE TABLE `t` (`a` int, `b` int);", drop: []string{"a"}, why: true, want: "one column per line"},
		{name: "no statement", in: "", drop: []string{"a"}, why: true, want: "one column per line"},
	} {
		got, why := withoutColumnLines(c.in, c.drop)
		switch {
		case c.why:
			if got != "" || !strings.Contains(why, c.want) {
				t.Errorf("%s: %q, why %q; want a refusal with %q", c.name, got, why, c.want)
			}
		case why != "" || !strings.Contains(got, c.want) || c.gone != "" && strings.Contains(got, c.gone):
			t.Errorf("%s: why %q, got:\n%s", c.name, why, got)
		default:
			if _, err := baseline.ParseSchemaText(got); err != nil {
				t.Errorf("%s: the result does not parse: %v", c.name, err)
			}
		}
	}
}

func TestBuildDroppedColumnsPlan_3749(t *testing.T) {
	keyed := strings.Replace(dropBase3749, "  PRIMARY KEY (`id`)\n", "  PRIMARY KEY (`id`),\n  KEY `ix_flag` (`flag`,`note`)\n", 1)
	composite := strings.Replace(dropBase3749, "PRIMARY KEY (`id`)", "PRIMARY KEY (`id`,`flag`)", 1)
	// No primary key: the unique key is what tells the rows apart.
	unique := strings.Replace(dropBase3749, "PRIMARY KEY (`id`)", "UNIQUE KEY `uk` (`id`,`flag`)", 1)
	uniqueToo := strings.Replace(dropBase3749, "  PRIMARY KEY (`id`)\n", "  PRIMARY KEY (`id`),\n  UNIQUE KEY `uk` (`flag`)\n", 1)
	for _, c := range []struct {
		name   string
		create string
		snap   *metadata.TableMeta
		drops  []windowDrop
		cols   string // the plan's columns, as the backup spells them
		needs  string // a fragment of NeedsRecorded
		why    string
	}{
		{name: "one column", create: dropBase3749, snap: snapshot3749("id", "note", "extra"), drops: drops3749("flag"), cols: "flag"},
		{name: "spelled as the backup has it", create: dropBase3749, snap: snapshot3749("id", "note", "extra"), drops: drops3749("FLAG"), cols: "flag"},
		{name: "two statements", create: dropBase3749, snap: snapshot3749("id", "note"),
			drops: append(drops3749("flag"), windowDrop{at: "later", cols: []string{"extra"}}), cols: "flag, extra"},
		{name: "a key names it", create: keyed, snap: snapshot3749("id", "note", "extra"), drops: drops3749("flag"), cols: "flag",
			needs: "KEY `ix_flag` (`flag`,`note`)"},
		{name: "part of the primary key", create: composite, snap: snapshot3749("id", "note", "extra"), drops: drops3749("flag"),
			why: "flag is part of the primary key"},
		{name: "part of the unique key that tells rows apart", create: unique, snap: snapshot3749("id", "note", "extra"), drops: drops3749("flag"),
			why: "flag is part of a unique key"},
		{name: "part of a unique key beside the primary key", create: uniqueToo, snap: snapshot3749("id", "note", "extra"), drops: drops3749("flag"),
			why: "flag is part of a unique key"},
		{name: "a unique key only named like it", create: strings.Replace(dropBase3749, "  PRIMARY KEY (`id`)\n", "  PRIMARY KEY (`id`),\n  UNIQUE KEY `flag` (`note`)\n", 1),
			snap: snapshot3749("id", "note", "extra"), drops: drops3749("flag"), cols: "flag"},
		{name: "a key only named like it", create: strings.Replace(dropBase3749, "  PRIMARY KEY (`id`)\n", "  PRIMARY KEY (`id`),\n  KEY `flag` (`note`)\n", 1),
			snap: snapshot3749("id", "note", "extra"), drops: drops3749("flag"), cols: "flag"},
		{name: "the table is named like it", create: strings.Replace(dropBase3749, "CREATE TABLE `orders`", "CREATE TABLE `flag`", 1),
			snap: snapshot3749("id", "note", "extra"), drops: drops3749("flag"), cols: "flag"},
		{name: "a comment names it", create: strings.Replace(dropBase3749, "`note` varchar(64) DEFAULT NULL,", "`note` varchar(64) DEFAULT NULL COMMENT 'was (`flag`)',", 1),
			snap: snapshot3749("id", "note", "extra"), drops: drops3749("flag"), cols: "flag", needs: "COMMENT 'was (`flag`)'"},
		{name: "the partitioning names it", create: strings.Replace(dropBase3749, ") ENGINE=InnoDB", ") ENGINE=InnoDB\n/*!50100 PARTITION BY HASH (`flag`)\nPARTITIONS 4 */", 1),
			snap: snapshot3749("id", "note", "extra"), drops: drops3749("flag"), why: "flag is named by the table's partitioning"},
		{name: "not in the backup", create: dropBase3749, snap: snapshot3749("id", "note", "extra"), drops: drops3749("flag", "ghost"),
			why: "the backup does not have it"},
		{name: "still in the snapshot", create: dropBase3749, snap: snapshot3749("id", "note", "flag", "extra"), drops: drops3749("flag"),
			why: "the schema snapshot still has it"},
		{name: "another one is gone too", create: dropBase3749, snap: snapshot3749("id", "note"), drops: drops3749("flag"),
			why: "no ALTER TABLE recorded inside the window drops extra"},
		{name: "the order differs", create: dropBase3749, snap: snapshot3749("id", "extra", "note"), drops: drops3749("flag"),
			why: "the schema snapshot has id, extra, note"},
		{name: "no statement", create: dropBase3749, snap: snapshot3749("id", "note", "extra"),
			why: "no ALTER TABLE recorded inside the window drops flag"},
	} {
		plan, why := buildDroppedColumnsPlan(c.create, c.snap, c.drops)
		if c.why != "" {
			if plan != nil || !strings.Contains(why, c.why) {
				t.Errorf("%s: plan %v, why %q; want a refusal with %q", c.name, plan != nil, why, c.why)
			}
			continue
		}
		if plan == nil {
			t.Errorf("%s: refused: %s", c.name, why)
			continue
		}
		if plan.names() != c.cols || (c.needs == "") != (plan.NeedsRecorded == "") || !strings.Contains(plan.NeedsRecorded, c.needs) {
			t.Errorf("%s: columns %q, needs %q", c.name, plan.names(), plan.NeedsRecorded)
		}
		if !plan.has("FLAG") || plan.has("id") || len(plan.FileColumns) != 4 {
			t.Errorf("%s: has/FileColumns are off: %+v", c.name, plan)
		}
		if strings.Contains(plan.CreateTableSQL, "  `flag` ") || !strings.HasPrefix(plan.CreateTableSQL, "/*!40101 SET NAMES binary*/;\n") {
			t.Errorf("%s: the statement:\n%s", c.name, plan.CreateTableSQL)
		}
	}
	var none *droppedColumnsPlan
	if none.has("flag") {
		t.Error("a nil plan has a column")
	}
}

func writeBase3749(t *testing.T) string {
	t.Helper()
	cols, err := baseline.ParseSchemaText(dropBase3749)
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/orders.parquet"
	w, err := baseline.NewWriter(path, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 10,
		Metadata: map[string]string{baseline.MetaKeyCreateTableSQL: dropBase3749,
			baseline.MetaKeyBinlogFile: "binlog.000007", baseline.MetaKeyBinlogPos: "4"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range [][]string{{"1", "a", "10", "100"}, {"2", "b", "20", "200"}, {"3", "c", "30", "300"}, {"4", "d", "40", "400"}} {
		if err := w.WriteRow(r, []bool{false, false, false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// The real Parquet merge with a plan: the dropped column is in the file, in
// the images from before the DROP, and in neither the written file nor its
// CREATE TABLE.
func TestMergeLeavesDroppedColumnsOut_3749(t *testing.T) {
	src := writeBase3749(t)
	plan, why := buildDroppedColumnsPlan(dropBase3749, snapshot3749("id", "note", "extra"), drops3749("flag"))
	if plan == nil {
		t.Fatalf("refused: %s", why)
	}
	changes := map[string]*query.ResultRow{
		// Updated before the DROP: its image still has flag.
		pkStrForInt(2): {PKValues: pkStrForInt(2), EventType: event.EventUpdate,
			RowAfter: map[string]any{"id": float64(2), "note": "b-before", "flag": float64(21), "extra": float64(201)}},
		// Updated after it: no flag.
		pkStrForInt(3): {PKValues: pkStrForInt(3), EventType: event.EventUpdate,
			RowAfter: map[string]any{"id": float64(3), "note": "c-after", "extra": float64(301)}},
		pkStrForInt(4): {PKValues: pkStrForInt(4), EventType: event.EventDelete},
		pkStrForInt(5): {PKValues: pkStrForInt(5), EventType: event.EventInsert,
			RowAfter: map[string]any{"id": float64(5), "note": "e-after", "extra": nil}},
	}
	at := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	srcMeta, err := baseline.ReadParquetMetadata(src)
	if err != nil {
		t.Fatal(err)
	}
	in := mergeInput{
		LocalBaselinePath: src,
		CreateTableSQL:    plan.CreateTableSQL,
		Dropped:           plan,
		Schema:            "mydb",
		Table:             "orders",
		PKCols:            pkColsIntID(),
		Changes:           changes,
		// What the fold sees: the columns every image has. flag is not one.
		ImageColumns:   map[string]struct{}{"id": {}, "note": {}, "extra": {}},
		SawImage:       true,
		SnapshotDir:    t.TempDir() + "/" + SnapshotDirName(at),
		SnapshotAt:     at,
		Cut:            &query.BinlogPos{File: "binlog.000009", Pos: 4096},
		SourceBaseline: baselineMeta{Path: src, Time: at.Add(-time.Hour), Metadata: srcMeta},
	}
	if err := mergeBaselineIntoParquet(context.Background(), in, &TableReport{Schema: "mydb", Table: "orders"}); err != nil {
		t.Fatalf("merge: %v", err)
	}
	out := in.SnapshotDir + "/mydb/orders.parquet"
	got := map[int32][]any{}
	for _, row := range readSnapshotRows(t, out) {
		if _, ok := row["flag"]; ok {
			t.Fatalf("the written file still has flag: %v", row)
		}
		got[row["id"].(int32)] = []any{row["note"], row["extra"]}
	}
	want := map[int32][]any{1: {"a", int32(100)}, 2: {"b-before", int32(201)}, 3: {"c-after", int32(301)}, 5: {"e-after", nil}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("rows = %v, want %v", got, want)
	}
	md, err := baseline.ReadParquetMetadata(out)
	if err != nil {
		t.Fatal(err)
	}
	if md.CreateTableSQL != plan.CreateTableSQL || strings.Contains(md.CreateTableSQL, "flag") {
		t.Errorf("the published CREATE TABLE:\n%s", md.CreateTableSQL)
	}

	// Without the plan the same merge refuses (#843), and with it a column
	// the plan does not hold still does.
	bare := in
	bare.Dropped, bare.CreateTableSQL, bare.SnapshotDir = nil, dropBase3749, t.TempDir()+"/"+SnapshotDirName(at)
	if _, err := prepareMerge(context.Background(), bare); err == nil || !strings.Contains(err.Error(), "flag") {
		t.Errorf("without a plan: %v, want the refusal naming flag", err)
	}
	other := in
	other.ImageColumns = map[string]struct{}{"id": {}, "note": {}}
	if _, err := prepareMerge(context.Background(), other); err == nil || !strings.Contains(err.Error(), "extra") || strings.Contains(err.Error(), "flag") {
		t.Errorf("another column gone: %v, want the refusal naming extra only", err)
	}
}
