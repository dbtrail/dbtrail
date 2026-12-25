package reconstruct

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/ddltext"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

func renames3749(pairs ...string) []windowRename {
	s := windowRename{at: "2026-12-24T10:01:00Z (binlog.000003:2000)"}
	for i := 0; i+1 < len(pairs); i += 2 {
		s.cols = append(s.cols, ddltext.RenamedColumn{From: pairs[i], To: pairs[i+1]})
	}
	return []windowRename{s}
}

// snapshotRenamed3749 is snapshot3749 with one column under another name,
// its definition kept.
func snapshotRenamed3749(from, to string, names ...string) *metadata.TableMeta {
	return renameIn3749(snapshot3749(names...), from, to)
}

func renameIn3749(tm *metadata.TableMeta, from, to string) *metadata.TableMeta {
	for i := range tm.Columns {
		if tm.Columns[i].Name == from {
			tm.Columns[i].Name = to
		}
	}
	return tm
}

func TestWithRenamedColumnLines_3749(t *testing.T) {
	for _, c := range []struct {
		name, in string
		renames  []renamedColumn
		want     string // a fragment the result must hold, or the reason when why is set
		gone     string
		why      bool
	}{
		{name: "a middle column", in: dropBase3749, renames: []renamedColumn{{"flag", "state"}},
			want: "  `note` varchar(64) DEFAULT NULL,\n  `state` int NOT NULL DEFAULT '0',\n  `extra` int DEFAULT NULL,\n", gone: "`flag`"},
		{name: "two, by another case", in: dropBase3749, renames: []renamedColumn{{"EXTRA", "more"}, {"Note", "memo"}},
			want: "  `memo` varchar(64) DEFAULT NULL,\n  `flag` int NOT NULL DEFAULT '0',\n  `more` int DEFAULT NULL,\n", gone: "`extra`"},
		{name: "the last line of a body with no key", renames: []renamedColumn{{"b", "c"}},
			in:   "CREATE TABLE `t` (\n  `a` int DEFAULT NULL,\n  `b` int DEFAULT NULL\n) ENGINE=InnoDB;\n",
			want: "CREATE TABLE `t` (\n  `a` int DEFAULT NULL,\n  `c` int DEFAULT NULL\n) ENGINE=InnoDB;\n", gone: "`b`"},
		{name: "a name with a backtick", in: dropBase3749, renames: []renamedColumn{{"flag", "a`b"}},
			want: "  `a``b` int NOT NULL DEFAULT '0',\n", gone: "`flag`"},
		{name: "the key lines are kept as they are", renames: []renamedColumn{{"flag", "state"}},
			in:   strings.Replace(dropBase3749, "  PRIMARY KEY (`id`)\n", "  PRIMARY KEY (`id`),\n  KEY `ix_flag` (`flag`)\n", 1),
			want: "  KEY `ix_flag` (`flag`)\n"},
		{name: "the head is kept", in: dropBase3749, renames: []renamedColumn{{"flag", "state"}}, want: "/*!40101 SET NAMES binary*/;\nCREATE TABLE `orders` (\n"},
		{name: "a column with no line", in: dropBase3749, renames: []renamedColumn{{"nope", "x"}}, why: true, want: "has no line"},
		{name: "one line", in: "CREATE TABLE `t` (`a` int, `b` int);", renames: []renamedColumn{{"a", "c"}}, why: true, want: "one column per line"},
		{name: "no statement", in: "", renames: []renamedColumn{{"a", "c"}}, why: true, want: "one column per line"},
	} {
		got, why := withRenamedColumnLines(c.in, c.renames)
		switch {
		case c.why:
			if got != "" || !strings.Contains(why, c.want) {
				t.Errorf("%s: %q, why %q; want a refusal with %q", c.name, got, why, c.want)
			}
		case why != "" || !strings.Contains(got, c.want) || c.gone != "" && strings.Contains(got, "  "+c.gone+" "):
			t.Errorf("%s: why %q, got:\n%s", c.name, why, got)
		default:
			if _, err := baseline.ParseSchemaText(got); err != nil {
				t.Errorf("%s: the result does not parse: %v", c.name, err)
			}
			if strings.Count(got, "\n") != strings.Count(c.in, "\n") {
				t.Errorf("%s: the result has another number of lines:\n%s", c.name, got)
			}
		}
	}
}

func TestBuildRenamedColumnsPlan_3749(t *testing.T) {
	renamed := snapshotRenamed3749("flag", "state", "id", "note", "flag", "extra")
	keyed := strings.Replace(dropBase3749, "  PRIMARY KEY (`id`)\n", "  PRIMARY KEY (`id`),\n  KEY `ix_flag` (`flag`,`note`)\n", 1)
	composite := strings.Replace(dropBase3749, "PRIMARY KEY (`id`)", "PRIMARY KEY (`id`,`flag`)", 1)
	unique := strings.Replace(dropBase3749, "PRIMARY KEY (`id`)", "UNIQUE KEY `uk` (`id`,`flag`)", 1)
	uniqueToo := strings.Replace(dropBase3749, "  PRIMARY KEY (`id`)\n", "  PRIMARY KEY (`id`),\n  UNIQUE KEY `uk` (`flag`)\n", 1)
	typed := func(dataType, columnType string) *metadata.TableMeta {
		tm := snapshotRenamed3749("note", "memo", "id", "note", "flag", "extra")
		for i := range tm.Columns {
			if tm.Columns[i].Name == "memo" {
				tm.Columns[i].DataType, tm.Columns[i].ColumnType = dataType, columnType
			}
		}
		return tm
	}
	for _, c := range []struct {
		name   string
		create string
		snap   *metadata.TableMeta
		steps  []windowRename
		cols   string // the plan's columns, as names() words them
		needs  string // a fragment of NeedsRecorded
		why    string
	}{
		{name: "one column", create: dropBase3749, snap: renamed, steps: renames3749("flag", "state"), cols: "flag to state"},
		{name: "spelled as the backup and the snapshot have them", create: dropBase3749, snap: renamed, steps: renames3749("FLAG", "STATE"), cols: "flag to state"},
		{name: "two in one statement", create: dropBase3749,
			snap:  renameIn3749(snapshotRenamed3749("flag", "state", "id", "note", "flag", "extra"), "extra", "more"),
			steps: renames3749("flag", "state", "extra", "more"), cols: "flag to state, extra to more"},
		{name: "two statements", create: dropBase3749,
			snap:  renameIn3749(snapshotRenamed3749("flag", "state", "id", "note", "flag", "extra"), "extra", "more"),
			steps: append(renames3749("flag", "state"), windowRename{at: "later", cols: []ddltext.RenamedColumn{{From: "extra", To: "more"}}}),
			cols:  "flag to state, extra to more"},
		{name: "a key names it", create: keyed, snap: renamed, steps: renames3749("flag", "state"), cols: "flag to state",
			needs: "KEY `ix_flag` (`flag`,`note`)"},
		{name: "part of the primary key", create: composite, snap: renamed, steps: renames3749("flag", "state"),
			why: "flag is part of the primary key"},
		{name: "the primary key itself", create: dropBase3749, snap: snapshotRenamed3749("id", "key_id", "id", "note", "flag", "extra"),
			steps: renames3749("id", "key_id"), why: "id is part of the primary key"},
		{name: "part of the unique key that tells rows apart", create: unique, snap: renamed, steps: renames3749("flag", "state"),
			why: "flag is part of a unique key"},
		{name: "part of a unique key beside the primary key", create: uniqueToo, snap: renamed, steps: renames3749("flag", "state"),
			why: "flag is part of a unique key"},
		{name: "a key only named like it", create: strings.Replace(dropBase3749, "  PRIMARY KEY (`id`)\n", "  PRIMARY KEY (`id`),\n  KEY `flag` (`note`)\n", 1),
			snap: renamed, steps: renames3749("flag", "state"), cols: "flag to state"},
		{name: "a comment names it", create: strings.Replace(dropBase3749, "`note` varchar(64) DEFAULT NULL,", "`note` varchar(64) DEFAULT NULL COMMENT 'see (`flag`)',", 1),
			snap: renamed, steps: renames3749("flag", "state"), cols: "flag to state", needs: "COMMENT 'see (`flag`)'"},
		{name: "the partitioning names it", create: strings.Replace(dropBase3749, ") ENGINE=InnoDB", ") ENGINE=InnoDB\n/*!50100 PARTITION BY HASH (`flag`)\nPARTITIONS 4 */", 1),
			snap: renamed, steps: renames3749("flag", "state"), why: "flag is named by the table's partitioning"},
		{name: "a text column", create: dropBase3749, snap: typed("text", "text"), steps: renames3749("note", "memo"),
			why: "memo is a TEXT column"},
		{name: "a blob column", create: dropBase3749, snap: typed("blob", "blob"), steps: renames3749("note", "memo"),
			why: "memo is a BLOB column"},
		{name: "a json column", create: dropBase3749, snap: typed("json", "json"), steps: renames3749("note", "memo"),
			why: "memo is a JSON column"},
		{name: "an enum column", create: dropBase3749, snap: typed("enum", "enum('a','b')"), steps: renames3749("note", "memo"),
			why: "memo is a ENUM column"},
		{name: "a set column", create: dropBase3749, snap: typed("set", "set('a','b')"), steps: renames3749("note", "memo"),
			why: "memo is a SET column"},
		{name: "a varbinary column", create: dropBase3749, snap: typed("varbinary", "varbinary(64)"), steps: renames3749("note", "memo"),
			why: "memo is a VARBINARY column"},
		{name: "not in the backup", create: dropBase3749, snap: renamed, steps: renames3749("ghost", "state"),
			why: "the backup does not have it"},
		{name: "to a name the backup has", create: dropBase3749, snap: snapshot3749("id", "note", "extra"), steps: renames3749("flag", "extra"),
			why: "the backup already has a column extra"},
		{name: "still in the snapshot", create: dropBase3749, snap: snapshot3749("id", "note", "flag", "extra"), steps: renames3749("flag", "state"),
			why: "the schema snapshot still has it"},
		{name: "the new name is not in the snapshot", create: dropBase3749, snap: snapshot3749("id", "note", "extra"), steps: renames3749("flag", "state"),
			why: "the schema snapshot has no column state"},
		{name: "another one is gone too", create: dropBase3749, snap: snapshotRenamed3749("flag", "state", "id", "note", "flag"), steps: renames3749("flag", "state"),
			why: "no ALTER TABLE recorded inside the window renames extra"},
		{name: "the order differs", create: dropBase3749, snap: snapshotRenamed3749("flag", "state", "id", "flag", "note", "extra"), steps: renames3749("flag", "state"),
			why: "the schema snapshot has id, state, note, extra"},
		{name: "one more column in the snapshot", create: dropBase3749, snap: snapshotRenamed3749("flag", "state", "id", "note", "flag", "extra", "newer"), steps: renames3749("flag", "state"),
			why: "the schema snapshot has id, note, state, extra, newer"},
	} {
		plan, why := buildRenamedColumnsPlan(c.create, c.snap, c.steps)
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
		if !plan.hasFrom("flag") || plan.hasFrom("state") || !plan.hasTo("state") || plan.hasTo("flag") || plan.hasFrom("id") || len(plan.FileColumns) != 4 {
			t.Errorf("%s: hasFrom/hasTo/FileColumns are off: %+v", c.name, plan)
		}
		if strings.Contains(plan.CreateTableSQL, "  `flag` ") || !strings.Contains(plan.CreateTableSQL, "  `state` int NOT NULL DEFAULT '0',\n") ||
			!strings.HasPrefix(plan.CreateTableSQL, "/*!40101 SET NAMES binary*/;\n") {
			t.Errorf("%s: the statement:\n%s", c.name, plan.CreateTableSQL)
		}
	}
	var none *renamedColumnsPlan
	if none.hasFrom("flag") || none.hasTo("state") {
		t.Error("a nil plan has a column")
	}
	if row, err := none.apply(map[string]any{"a": 1}); err != nil || len(row) != 1 {
		t.Errorf("a nil plan changed a row: %v %v", row, err)
	}
}

func TestRenamedColumnsPlanApply_3749(t *testing.T) {
	plan, why := buildRenamedColumnsPlan(dropBase3749, snapshotRenamed3749("flag", "state", "id", "note", "flag", "extra"), renames3749("flag", "state"))
	if plan == nil {
		t.Fatalf("refused: %s", why)
	}
	old := map[string]any{"id": 1, "note": "a", "flag": 10, "extra": nil}
	got, err := plan.apply(old)
	if err != nil || !reflect.DeepEqual(got, map[string]any{"id": 1, "note": "a", "state": 10, "extra": nil}) {
		t.Errorf("a row under the old name: %v, %v", got, err)
	}
	if _, ok := old["flag"]; !ok || len(old) != 4 {
		t.Errorf("the row handed in was changed: %v", old)
	}
	// NULL under the old name is a value, not an absent column.
	if got, err := plan.apply(map[string]any{"id": 1, "flag": nil}); err != nil || !reflect.DeepEqual(got, map[string]any{"id": 1, "state": nil}) {
		t.Errorf("NULL under the old name: %v, %v", got, err)
	}
	cur := map[string]any{"id": 1, "note": "a", "state": 11, "extra": nil}
	if got, err := plan.apply(cur); err != nil || !reflect.DeepEqual(got, cur) {
		t.Errorf("a row under the new name: %v, %v", got, err)
	}
	for name, row := range map[string]map[string]any{
		"both":    {"id": 1, "flag": 10, "state": 11},
		"neither": {"id": 1, "note": "a"},
	} {
		if _, err := plan.apply(row); !errors.Is(err, ErrSchemaChanged) || !strings.Contains(err.Error(), name) {
			t.Errorf("a row with %s names: %v", name, err)
		}
	}
}

// The real Parquet merge with a plan: the old name is in the file and in the
// images from before the rename, the new one in the images after it, and
// the written file has every value under the new name.
func TestMergeRenamesColumns_3749(t *testing.T) {
	src := writeBase3749(t)
	plan, why := buildRenamedColumnsPlan(dropBase3749, snapshotRenamed3749("flag", "state", "id", "note", "flag", "extra"), renames3749("flag", "state"))
	if plan == nil {
		t.Fatalf("refused: %s", why)
	}
	changes := func() map[string]*query.ResultRow {
		return map[string]*query.ResultRow{
			// Updated before the rename: its image has flag.
			pkStrForInt(2): {PKValues: pkStrForInt(2), EventType: event.EventUpdate,
				RowAfter: map[string]any{"id": float64(2), "note": "b-before", "flag": float64(21), "extra": float64(201)}},
			// Updated after it: state.
			pkStrForInt(3): {PKValues: pkStrForInt(3), EventType: event.EventUpdate,
				RowAfter: map[string]any{"id": float64(3), "note": "c-after", "state": float64(31), "extra": float64(301)}},
			pkStrForInt(4): {PKValues: pkStrForInt(4), EventType: event.EventDelete},
			pkStrForInt(5): {PKValues: pkStrForInt(5), EventType: event.EventInsert,
				RowAfter: map[string]any{"id": float64(5), "note": "e-after", "state": float64(50), "extra": nil}},
		}
	}
	at := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	srcMeta, err := baseline.ReadParquetMetadata(src)
	if err != nil {
		t.Fatal(err)
	}
	in := mergeInput{
		LocalBaselinePath: src,
		CreateTableSQL:    plan.CreateTableSQL,
		Renamed:           plan,
		Schema:            "mydb",
		Table:             "orders",
		PKCols:            pkColsIntID(),
		Changes:           changes(),
		// What the fold sees: the columns every image has. Neither name of
		// the renamed column is one.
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
		got[row["id"].(int32)] = []any{row["note"], row["state"], row["extra"]}
	}
	want := map[int32][]any{
		1: {"a", int32(10), int32(100)}, 2: {"b-before", int32(21), int32(201)},
		3: {"c-after", int32(31), int32(301)}, 5: {"e-after", int32(50), nil},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("rows = %v, want %v", got, want)
	}
	md, err := baseline.ReadParquetMetadata(out)
	if err != nil {
		t.Fatal(err)
	}
	if md.CreateTableSQL != plan.CreateTableSQL || strings.Contains(md.CreateTableSQL, "flag") || !strings.Contains(md.CreateTableSQL, "`state`") {
		t.Errorf("the published CREATE TABLE:\n%s", md.CreateTableSQL)
	}

	// Without the plan the same merge refuses, for the new name (#602).
	bare := in
	bare.Renamed, bare.CreateTableSQL, bare.Changes, bare.SnapshotDir = nil, dropBase3749, changes(), t.TempDir()+"/"+SnapshotDirName(at)
	if _, err := prepareMerge(context.Background(), bare); err == nil || !strings.Contains(err.Error(), "state") {
		t.Errorf("without a plan: %v, want the refusal naming state", err)
	}
	// With it, a column the plan does not hold still refuses, either way.
	other := in
	other.Changes = changes()
	other.ImageColumns = map[string]struct{}{"id": {}, "note": {}}
	if _, err := prepareMerge(context.Background(), other); err == nil || !strings.Contains(err.Error(), "extra") || strings.Contains(err.Error(), "flag") {
		t.Errorf("another column gone: %v, want the refusal naming extra only", err)
	}
	extra := in
	extra.Changes = changes()
	extra.Changes[pkStrForInt(3)].RowAfter["newer"] = float64(1)
	if _, err := prepareMerge(context.Background(), extra); err == nil || !strings.Contains(err.Error(), "newer") || strings.Contains(err.Error(), "state") {
		t.Errorf("another column added: %v, want the refusal naming newer only", err)
	}
	// A row the plan does not describe stops the table and leaves no file.
	bad := in
	bad.Changes, bad.SnapshotDir = changes(), t.TempDir()+"/"+SnapshotDirName(at)
	bad.Changes[pkStrForInt(3)].RowAfter["flag"] = float64(9)
	err = mergeBaselineIntoParquet(context.Background(), bad, &TableReport{Schema: "mydb", Table: "orders"})
	if !errors.Is(err, ErrSchemaChanged) || !strings.Contains(err.Error(), "both flag and state") {
		t.Errorf("a row with both names: %v", err)
	}
}
