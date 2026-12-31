package shim

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// quietServer is a server whose index records the shapes loaded says, and
// whose one snapshot holds schema.table with the shape rel.
func quietServer(t *testing.T, flavor string, rel *baseline.PGRelation, loaded func() (*metadata.Resolver, error)) (*Handler, *int) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	for range 8 {
		mock.ExpectQuery("SELECT flavor FROM stream_state").WillReturnRows(sqlmock.NewRows([]string{"flavor"}).AddRow(flavor))
	}
	md := map[string]string{baseline.MetaKeySnapshotTimestamp: "2026-11-16T00:00:00Z"}
	if rel != nil {
		if md[baseline.MetaKeyPGRelation], err = rel.Encode(); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "orders.parquet")
	w, err := baseline.NewWriter(path, []baseline.Column{{Name: "id", ParquetType: baseline.MysqlToParquetNode("text")}},
		baseline.WriterConfig{Compression: "none", RowGroupSize: 10, Metadata: md})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	asked := new(int)
	return &Handler{indexDB: db, logger: slog.Default(), resolverFn: loaded, cfg: Config{IndexDBName: "idx",
		FindBaseline: func(_ context.Context, schema, table string, _ time.Time) (string, time.Time, reconstruct.StaleWarning, error) {
			*asked++
			if schema != "public" || table != "orders" {
				return "", time.Time{}, reconstruct.StaleWarning{}, reconstruct.ErrNoBaseline
			}
			return path, time.Time{}, reconstruct.StaleWarning{}, nil
		}}}, asked
}

func quietRelation(key ...string) *baseline.PGRelation {
	return &baseline.PGRelation{OID: 7, PrimaryKey: key, Columns: []baseline.PGColumn{
		{Name: "id", TypeOID: 23, TypeMod: -1, Type: "integer"},
		{Name: "line", TypeOID: 23, TypeMod: -1, Type: "integer"},
		{Name: "Val", TypeOID: 25, TypeMod: -1, Type: "text"}}}
}

func noShapes() (*metadata.Resolver, error) { return nil, metadata.ErrNoSnapshots }

func recorded(tables map[string]*metadata.TableMeta, excluded map[string]string) func() (*metadata.Resolver, error) {
	return func() (*metadata.Resolver, error) {
		return metadata.NewResolverFromTablesAtExcluding(3, time.Now(), tables, excluded), nil
	}
}

// Until PostgreSQL's first change of a table, its key is the one its
// snapshot's file records (#3958); everything that was refused for another
// reason still is.
func TestShapeInFile(t *testing.T) {
	other := map[string]*metadata.TableMeta{"public.items": {Schema: "public", Table: "items", PKColumns: []string{"sku"},
		Columns: []metadata.ColumnMeta{{Name: "sku", OrdinalPosition: 1, IsPK: true}}}}
	own := map[string]*metadata.TableMeta{"public.orders": {Schema: "public", Table: "orders", PKColumns: []string{"code"},
		Columns: []metadata.ColumnMeta{{Name: "code", OrdinalPosition: 1, IsPK: true}}}}
	down := func() (*metadata.Resolver, error) { return nil, errors.New("connection refused") }
	for _, c := range []struct {
		name, flavor string
		rel          *baseline.PGRelation
		loaded       func() (*metadata.Resolver, error)
		table, by    string
		refusal      string // "" = accepted
	}{
		{"no shape at all", "postgres", quietRelation("id"), noShapes, "orders", "id", ""},
		{"other tables have one", "postgres", quietRelation("id"), recorded(other, nil), "orders", "id", ""},
		{"key written in capitals", "postgres", quietRelation("id"), noShapes, "orders", "ID", ""},
		{"not the key", "postgres", quietRelation("id"), noShapes, "orders", "line", "must be the primary key"},
		{"composite key", "postgres", quietRelation("id", "line"), noShapes, "orders", "id", "composite primary key (id, line)"},
		{"no key in the file", "postgres", quietRelation(), noShapes, "orders", "id", "no schema snapshots available yet"},
		{"key not among the columns", "postgres", quietRelation("gen"), noShapes, "orders", "gen", "no schema snapshots available yet"},
		{"file with no shape", "postgres", nil, noShapes, "orders", "id", "no schema snapshots available yet"},
		{"table with no file", "postgres", quietRelation("id"), recorded(other, nil), "nowhere", "id", "not present in any indexed snapshot"},
		{"MySQL", "mysql", quietRelation("id"), noShapes, "orders", "id", "no schema snapshots available yet"},
		{"the recorded shape wins", "postgres", quietRelation("id"), recorded(own, nil), "orders", "id", "expected code"},
		{"left out on purpose", "postgres", quietRelation("id"), recorded(other, map[string]string{"public.orders": "some reason"}), "orders", "id", "not present in any indexed snapshot"},
		{"index not read", "postgres", quietRelation("id"), down, "orders", "id", "lookup failed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, _ := quietServer(t, c.flavor, c.rel, c.loaded)
			msg, reject := h.PKColumnCheck(TimeTravelQuery{Schema: "public", Table: c.table, PKColumn: c.by, PKValue: "1"})
			if reject != (c.refusal != "") || !strings.Contains(msg, c.refusal) {
				t.Errorf("PKColumnCheck = %q, %v; want %q", msg, reject, c.refusal)
			}
		})
	}
}

// The columns come from the file too, it is read once for a run of reads,
// and the first recorded shape takes its place.
func TestShapeInFile_columnsAndOnce(t *testing.T) {
	h, asked := quietServer(t, "postgres", quietRelation("id"), noShapes)
	q := TimeTravelQuery{Schema: "public", Table: "orders", PKColumn: "id", Columns: []string{"val", "nope"}}
	for range 3 {
		got, unknown, err := h.matchColumns(context.Background(), TimeTravelQuery{Schema: q.Schema, Table: q.Table, Columns: []string{"val"}})
		if err != nil || len(unknown) != 0 || got.Columns[0] != "Val" {
			t.Fatalf("matchColumns = %v, %v, %v", got.Columns, unknown, err)
		}
		if order := strings.Join(h.columnOrderFor("public", "orders"), ","); order != "id,line,Val" {
			t.Errorf("columns = %s", order)
		}
	}
	if *asked != 1 {
		t.Errorf("the file was looked for %d times, want 1", *asked)
	}
	h.resolverFn = recorded(map[string]*metadata.TableMeta{"public.orders": {Schema: "public", Table: "orders", PKColumns: []string{"code"},
		Columns: []metadata.ColumnMeta{{Name: "code", OrdinalPosition: 1, IsPK: true}}}}, nil)
	if order := strings.Join(h.columnOrderFor("public", "orders"), ","); order != "code" {
		t.Errorf("columns with a recorded shape = %s, want code", order)
	}
}
