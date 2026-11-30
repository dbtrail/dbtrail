package query

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
)

// A snapshot read of a file that stores columns typed (#3315, the footer
// key) reads every column as text; any other file is read as it is.
func TestPGScanSourceReadsTypedFilesAsText(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	write := func(md map[string]string) string {
		path := filepath.Join(t.TempDir(), "t.parquet")
		type row struct {
			ID string `parquet:"id"`
			N  int32  `parquet:"n"`
		}
		opts := []parquet.WriterOption{}
		for k, v := range md {
			opts = append(opts, parquet.KeyValueMetadata(k, v))
		}
		if err := parquet.WriteFile(path, []row{{"1", 42}}, opts...); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for _, tc := range []struct {
		md   map[string]string
		want string
	}{
		{nil, "INTEGER"},
		{map[string]string{pgTypedColumnsKey: `{"v":1,"columns":{"n":"INTEGER"}}`}, "VARCHAR"},
		{map[string]string{pgTypedColumnsKey: `{"v":2,"columns":{"n":"INTEGER"}}`}, "VARCHAR"},
		{map[string]string{pgTypedColumnsKey: `{"v":3,"columns":{"n":"INTEGER"}}`}, "VARCHAR"},
	} {
		src, err := pgScanSource(context.Background(), db, "'"+write(tc.md)+"'")
		if err != nil {
			t.Fatal(err)
		}
		var id, typ string
		if err := db.QueryRow("SELECT id, typeof(n) FROM "+src).Scan(&id, &typ); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual([]string{id, typ}, []string{"1", tc.want}) {
			t.Fatalf("%v: %s %s", tc.md, id, typ)
		}
	}
	// A stored boolean and timestamptz read as PostgreSQL wrote them, under
	// a session zone that is not UTC.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("SET TimeZone = 'America/Bogota'"); err != nil {
		t.Fatal(err)
	}
	typedPath := filepath.Join(t.TempDir(), "typed.parquet")
	if _, err := db.Exec("COPY (SELECT '1' AS id, true AS b, TIMESTAMPTZ '1880-01-01 00:00:00+00' AS z, 'infinity'::TIMESTAMPTZ AS i) TO '" + typedPath +
		"' (FORMAT PARQUET, KV_METADATA {'" + pgTypedColumnsKey + "': '{\"v\":2,\"columns\":{\"b\":\"BOOLEAN\",\"z\":\"TIMESTAMPTZ\",\"i\":\"TIMESTAMPTZ\"}}'})"); err != nil {
		t.Fatal(err)
	}
	src, err := pgScanSource(context.Background(), db, "'"+typedPath+"'")
	if err != nil {
		t.Fatal(err)
	}
	var b, z, inf string
	if err := db.QueryRow("SELECT b, z, i FROM "+src).Scan(&b, &z, &inf); err != nil {
		t.Fatal(err)
	}
	if b != "t" || z != "1880-01-01 00:00:00+00" || inf != "infinity" {
		t.Fatalf("read %q %q %q", b, z, inf)
	}
	// A list of another version is refused, never read through the cast.
	for _, v := range []string{`{"v":4,"columns":{"n":"INTEGER"}}`, `{"v":0,"columns":{"n":"INTEGER"}}`, `{"columns":{"n":"INTEGER"}}`, `{"v":30,"columns":{"n":"INTEGER"}}`, `not json`} {
		_, err := pgScanSource(context.Background(), db, "'"+write(map[string]string{pgTypedColumnsKey: v})+"'")
		if err == nil || !strings.Contains(err.Error(), "update DBTrail") {
			t.Fatalf("%s: %v", v, err)
		}
		t.Logf("%s: %v", v, err)
	}
	// A file of version 3 that stores its integer key typed reads the key
	// as PostgreSQL's text, the extremes of a bigint too.
	keyPath := filepath.Join(t.TempDir(), "key.parquet")
	if _, err := db.Exec("COPY (SELECT * FROM (VALUES (BIGINT '-9223372036854775808', 'min'), (BIGINT '9223372036854775807', 'max'), (BIGINT '0', 'zero')) v(id, t)) TO '" + keyPath +
		"' (FORMAT PARQUET, KV_METADATA {'" + pgTypedColumnsKey + "': '{\"v\":3,\"columns\":{\"id\":\"BIGINT\"},\"key\":[\"id\"]}'})"); err != nil {
		t.Fatal(err)
	}
	src, err = pgScanSource(context.Background(), db, "'"+keyPath+"'")
	if err != nil {
		t.Fatal(err)
	}
	krows, err := db.Query("SELECT id, typeof(id), t FROM " + src + " ORDER BY t")
	if err != nil {
		t.Fatal(err)
	}
	defer krows.Close()
	var got []string
	for krows.Next() {
		var id, typ, name string
		if err := krows.Scan(&id, &typ, &name); err != nil {
			t.Fatal(err)
		}
		got = append(got, name+"="+id+":"+typ)
	}
	if err := krows.Err(); err != nil {
		t.Fatal(err)
	}
	if want := []string{"max=9223372036854775807:VARCHAR", "min=-9223372036854775808:VARCHAR", "zero=0:VARCHAR"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("read %v, want %v", got, want)
	}
}
