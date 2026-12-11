package reconstruct

import (
	"context"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
)

// The copy of public.orders: id (key), note, read with relfilenode 500.
func addedFileRel() baseline.PGRelation {
	return baseline.PGRelation{
		OID: 9000, RelFileNode: 500, PrimaryKey: []string{"id"},
		Columns: []baseline.PGColumn{
			{Name: "id", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 1},
			{Name: "note", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 2},
		},
	}
}

func addedSource(rel baseline.PGRelation, relfilenode uint32, missing map[string]PGMissingValue, added ...baseline.PGColumn) context.Context {
	cols := append(append([]baseline.PGColumn{}, rel.Columns...), added...)
	return WithPGSourceShapes(context.Background(), map[PGTableName]PGSourceShape{
		{"public", "orders"}: {OID: rel.OID, Columns: cols, RelFileNode: relfilenode, Missing: missing},
	})
}

func addedShape(lsn uint64, oid uint32, cols ...string) metadata.PGShape {
	types := map[string]uint32{"id": 23, "note": 25, "gift": 16, "qty": 23, "tag": 25}
	r := metadata.PGRelationSchema{OID: oid, Schema: "public", Table: "orders", SeenLSN: lsn}
	for i, c := range cols {
		r.Columns = append(r.Columns, metadata.PGRelationColumn{Name: c, Ordinal: i + 1, IsPK: c == "id", TypeOID: types[c], TypeMod: -1})
	}
	return metadata.PGShape{Relation: r}
}

var (
	colGift = baseline.PGColumn{Name: "gift", TypeOID: 16, TypeMod: -1, Type: "boolean", Ordinal: 3}
	colQty  = baseline.PGColumn{Name: "qty", TypeOID: 23, TypeMod: -1, Type: "integer", Ordinal: 4}
)

func TestPlanPGAddedColumns_3533(t *testing.T) {
	rel := addedFileRel()
	within := []metadata.PGShape{addedShape(90, 9000, "id", "note"), addedShape(150, 9000, "id", "note", "gift")}
	none := map[string]PGMissingValue{}
	cases := []struct {
		name     string
		ctx      context.Context
		rel      func(r baseline.PGRelation) baseline.PGRelation
		shapes   []metadata.PGShape
		wantFill []any // nil entries = NULL
		wantWhy  string
	}{
		{name: "nullable, no default, same storage: NULL", ctx: addedSource(rel, 500, none, colGift), shapes: within, wantFill: []any{nil}},
		{name: "constant default kept as a missing value", ctx: addedSource(rel, 777, map[string]PGMissingValue{"gift": {Text: "t", OK: true}}, colGift), shapes: within, wantFill: []any{"t"}},
		{name: "two columns, the second's shape only", ctx: addedSource(rel, 500, map[string]PGMissingValue{"qty": {Text: "5", OK: true}}, colGift, colQty),
			shapes: []metadata.PGShape{addedShape(90, 9000, "id", "note"), addedShape(120, 9000, "id", "note", "gift"), addedShape(150, 9000, "id", "note", "gift", "qty")}, wantFill: []any{nil, "5"}},
		{name: "rewritten since the read", ctx: addedSource(rel, 501, none, colGift), shapes: within, wantWhy: "rewritten"},
		{name: "copy records no storage", ctx: addedSource(rel, 500, none, colGift), rel: func(r baseline.PGRelation) baseline.PGRelation { r.RelFileNode = 0; return r }, shapes: within, wantWhy: "does not record the table's storage"},
		{name: "source did not say its missing values", ctx: addedSource(rel, 500, nil, colGift), shapes: within, wantWhy: "did not say"},
		{name: "missing value unreadable", ctx: addedSource(rel, 500, map[string]PGMissingValue{"gift": {}}, colGift), shapes: within, wantWhy: "could not be read"},
		{name: "missing value of a type whose text depends on settings", ctx: addedSource(rel, 500, map[string]PGMissingValue{"gift": {Text: "2026-01-01", OK: true}},
			baseline.PGColumn{Name: "gift", TypeOID: 1082, TypeMod: -1, Ordinal: 3}), shapes: within, wantWhy: "session settings"},
		{name: "missing value too long", ctx: addedSource(rel, 500, map[string]PGMissingValue{"gift": {Text: strings.Repeat("x", pgFillMaxText+1), OK: true}},
			baseline.PGColumn{Name: "gift", TypeOID: 25, TypeMod: -1, Ordinal: 3}), shapes: within, wantWhy: "longer than"},
		{name: "NOT NULL with no missing value", ctx: addedSource(rel, 500, none, baseline.PGColumn{Name: "gift", TypeOID: 16, TypeMod: -1, NotNull: true, Ordinal: 3}), shapes: within, wantWhy: "NOT NULL"},
		{name: "identity column", ctx: addedSource(rel, 500, none, baseline.PGColumn{Name: "gift", TypeOID: 16, TypeMod: -1, Identity: "a", Ordinal: 3}), shapes: within, wantWhy: "identity"},
		{name: "attnum gap: dropped and added again", ctx: addedSource(rel, 500, none, baseline.PGColumn{Name: "gift", TypeOID: 16, TypeMod: -1, Ordinal: 4}), shapes: within, wantWhy: "dropped or added again"},
		{name: "a file column changed type", ctx: WithPGSourceShapes(context.Background(), map[PGTableName]PGSourceShape{{"public", "orders"}: {OID: 9000, RelFileNode: 500, Missing: none,
			Columns: []baseline.PGColumn{rel.Columns[0], {Name: "note", TypeOID: 1043, TypeMod: 14, Ordinal: 2}, colGift}}}), shapes: within, wantWhy: "column note"},
		{name: "a file column dropped", ctx: WithPGSourceShapes(context.Background(), map[PGTableName]PGSourceShape{{"public", "orders"}: {OID: 9000, RelFileNode: 500, Missing: none,
			Columns: []baseline.PGColumn{rel.Columns[0], colGift}}}), shapes: within, wantWhy: "no column was only added"},
		{name: "another table under the name", ctx: WithPGSourceShapes(context.Background(), map[PGTableName]PGSourceShape{{"public", "orders"}: {OID: 9001, RelFileNode: 500, Missing: none,
			Columns: append(append([]baseline.PGColumn{}, rel.Columns...), colGift)}}), shapes: within, wantWhy: "another one"},
		{name: "source not read", ctx: context.Background(), shapes: within, wantWhy: "not read"},
		{name: "copy without column positions", ctx: addedSource(rel, 500, none, colGift), rel: func(r baseline.PGRelation) baseline.PGRelation {
			r.Columns = []baseline.PGColumn{{Name: "id", TypeOID: 23, TypeMod: -1}, {Name: "note", TypeOID: 25, TypeMod: -1}}
			return r
		}, shapes: within, wantWhy: "positions"},
		{name: "ADD not seen before the cut", ctx: addedSource(rel, 500, none, colGift), shapes: []metadata.PGShape{addedShape(90, 9000, "id", "note"), addedShape(250, 9000, "id", "note", "gift")}, wantWhy: "not placed inside the window"},
		{name: "a shape in the window that is neither", ctx: addedSource(rel, 500, none, colGift), shapes: []metadata.PGShape{addedShape(120, 9000, "id", "tag"), addedShape(150, 9000, "id", "note", "gift")}, wantWhy: "neither"},
		{name: "another OID in the window", ctx: addedSource(rel, 500, none, colGift), shapes: []metadata.PGShape{addedShape(120, 9001, "id", "note", "gift"), addedShape(150, 9000, "id", "note", "gift")}, wantWhy: "different table"},
		{name: "added column in the key", ctx: addedSource(rel, 500, none, colGift), shapes: []metadata.PGShape{func() metadata.PGShape {
			s := addedShape(150, 9000, "id", "note", "gift")
			s.Relation.Columns[2].IsPK = true
			return s
		}()}, wantWhy: "primary key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := rel
			if tc.rel != nil {
				r = tc.rel(r)
			}
			plan, why := planPGAddedColumns(tc.ctx, "public", "orders", r, 100, 200, tc.shapes)
			if tc.wantWhy != "" {
				if plan != nil || !strings.Contains(why, tc.wantWhy) {
					t.Fatalf("want refusal %q, got plan=%v why=%q", tc.wantWhy, plan != nil, why)
				}
				return
			}
			if plan == nil {
				t.Fatalf("want a plan, refused: %s", why)
			}
			if len(plan.fill.Columns) != len(tc.wantFill) {
				t.Fatalf("columns %v", plan.fill.Columns)
			}
			for i, c := range plan.fill.Columns {
				if c.Fill != tc.wantFill[i] {
					t.Errorf("column %s fill %#v, want %#v", c.Name, c.Fill, tc.wantFill[i])
				}
			}
			got, ok, err := baseline.ParsePGRelation(plan.relation)
			if err != nil || !ok || len(got.Columns) != len(r.Columns)+len(tc.wantFill) || got.RelFileNode != r.RelFileNode {
				t.Fatalf("published shape %+v ok=%v err=%v", got, ok, err)
			}
			if strings.Join(plan.key, ",") != "id" {
				t.Errorf("key %v", plan.key)
			}
		})
	}
}

func TestPGAddedFill_rows_3533(t *testing.T) {
	plan, why := planPGAddedColumns(addedSource(addedFileRel(), 500, map[string]PGMissingValue{"qty": {Text: "5", OK: true}}, colGift, colQty), "public", "orders", addedFileRel(), 100, 200,
		[]metadata.PGShape{addedShape(150, 9000, "id", "note", "gift", "qty")})
	if plan == nil {
		t.Fatal(why)
	}
	// A row of the file: both filled. A row changed after the ADD keeps its own.
	old := plan.fillPlan().fill(map[string]any{"id": "1", "note": "a"})
	if old["gift"] != nil || old["qty"] != "5" || len(old) != 4 {
		t.Errorf("old row %v", old)
	}
	changed := plan.fillPlan().fill(map[string]any{"id": "2", "note": "b", "gift": "t", "qty": "9"})
	if changed["gift"] != "t" || changed["qty"] != "9" {
		t.Errorf("changed row %v", changed)
	}
	var nilPlan *pgAddedPlan
	if nilPlan.fillPlan() != nil || nilPlan.relationText() != "" {
		t.Error("nil plan must give nothing")
	}
}
