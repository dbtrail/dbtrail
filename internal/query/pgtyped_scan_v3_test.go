package query_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/query"
)

// A snapshot read (query) and a whole-row read (baseline) take the same
// versions of the list of stored columns, and refuse the same others: a
// file one reads as text is never one the other reads as it is.
func TestPGScanSourceSameVersionsAsBaselines(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, tc := range []struct {
		value string
		reads bool
	}{
		{`{"v":1,"columns":{"n":"INTEGER"}}`, true},
		{`{"v":2,"columns":{"n":"BOOLEAN"}}`, true},
		{`{"v":3,"columns":{"n":"INTEGER"}}`, true},
		{`{"v":3,"columns":{"id":"BIGINT","n":"INTEGER"},"key":["id"]}`, true},
		{`{"v":3,"columns":{"id":"SMALLINT","n":"TIMESTAMPTZ"},"key":["id"]}`, true},
		{`{"v":4,"columns":{"n":"INTEGER"}}`, false},
		{`{"v":4,"columns":{"id":"BIGINT"},"key":["id"]}`, false},
		{`{"v":30,"columns":{"n":"INTEGER"}}`, false},
		{`{"v":0,"columns":{"n":"INTEGER"}}`, false},
		{`{"columns":{"n":"INTEGER"}}`, false},
		{`not json`, false},
		// Lists of a version this build reads that are not well formed:
		// both readers refuse them, neither reads past the version.
		{`{"v":3,"columns":{"u":"UUID"},"key":["u"]}`, false},
		{`{"v":3,"columns":{"n":"DECIMAL(15,0)"},"key":["n"]}`, false},
		{`{"v":3,"columns":{"id":"BIGINT"},"key":"id"}`, false},
		{`{"v":3,"columns":{"id":"BIGINT"},"key":["id","id"]}`, false},
		{`{"v":3,"columns":{"n":"INTEGER"},"key":["id"]}`, false},
		{`{"v":3,"columns":{"n":"DOUBLE"}}`, false},
		{`{"v":3,"columns":`, false},
		{`{"v":2,"columns":{"id":"BIGINT"},"key":["id"]}`, false},
		{`{"v":2,"columns":{"n":"INTEGER"},"key":null}`, false},
		{`{"v":1,"columns":{"n":"BOOLEAN"}}`, false},
		{`{"v":1,"columns":{"":"INTEGER"}}`, false},
		{`{"v":3,"columns":{"n":"INTEGER"},"key":null}`, true},
		{`{"v":3,"columns":{"n":"INTEGER"},"key":[]}`, true},
	} {
		path := filepath.Join(t.TempDir(), "t.parquet")
		lit := strings.ReplaceAll(tc.value, "'", "''")
		if _, err := db.Exec("COPY (SELECT BIGINT '7' AS id, 42 AS n) TO '" + path + "' (FORMAT PARQUET, KV_METADATA {'" + baseline.MetaKeyPGTypedColumns + "': '" + lit + "'})"); err != nil {
			t.Fatal(err)
		}
		q, qerr := query.PGScanSource(ctx, db, "'"+path+"'")
		b, berr := baseline.PGScanSource(ctx, db, "'"+path+"'")
		if (qerr == nil) != tc.reads || (berr == nil) != tc.reads {
			t.Errorf("%s: query read %v (%v), baseline read %v (%v), want %v", tc.value, qerr == nil, qerr, berr == nil, berr, tc.reads)
			continue
		}
		if !tc.reads {
			for _, err := range []error{qerr, berr} {
				if !strings.Contains(err.Error(), "update DBTrail") {
					t.Errorf("%s: refused with %q, which does not say to update", tc.value, err)
				}
			}
			t.Logf("%s:\n  query:    %v\n  baseline: %v", tc.value, qerr, berr)
			continue
		}
		if q != b {
			t.Errorf("%s: query reads through\n%s\nbaseline through\n%s", tc.value, q, b)
		}
		var id string
		if err := db.QueryRow("SELECT id FROM " + q).Scan(&id); err != nil || id != "7" {
			t.Errorf("%s: read the key as %q, %v", tc.value, id, err)
		}
	}
}
