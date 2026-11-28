package views

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// A fold writes a table again from PostgreSQL's text (#3315), and stores
// typed what a snapshot would: the engine reads each column's text as its
// type with baseline.PGTypedFromTextSQL. On every edge case it takes and
// refuses what the snapshot's writer takes and refuses, and takes it as the
// same value: a value it stores reads back as the text it came from, and
// every other one stops the statement with baseline.PGNotTypedMark, which
// the fold reads as "write this table as text".
func TestPGTypedFromTextAgreesWithTheWriter(t *testing.T) {
	for _, zone := range pgTypedZones {
		t.Run("zone "+zone, func(t *testing.T) { pgTypedFromTextUnder(t, zone) })
	}
}

func pgTypedFromTextUnder(t *testing.T, zone string) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if zone != "" {
		if _, err := db.Exec("SET TimeZone = " + sqlString(zone)); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	n := 0
	for as, raws := range pgTypedCorpus {
		for _, raw := range raws {
			n++
			path := filepath.Join(dir, fmt.Sprintf("w%d.parquet", n))
			w, err := baseline.NewPGWriter(path, []string{"v"}, map[string]string{"v": as}, baseline.WriterConfig{Compression: "none", RowGroupSize: 10})
			if err != nil {
				t.Fatal(err)
			}
			werr := w.WriteRow([]string{raw}, []bool{false})
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if werr != nil && !errors.Is(werr, baseline.ErrPGNotTyped) {
				t.Fatalf("%s %q: %v", as, raw, werr)
			}
			expr := baseline.PGTypedFromTextSQL(`"v"`, as)
			var text sql.NullString
			var typ string
			gerr := db.QueryRow("SELECT "+baseline.PGTextSQL("g")+", typeof(g) FROM (SELECT "+expr+" AS g FROM (SELECT "+sqlString(raw)+"::VARCHAR AS v))").Scan(&text, &typ)
			if werr != nil {
				if gerr == nil || !strings.Contains(gerr.Error(), baseline.PGNotTypedMark+`: column "v"`) {
					t.Errorf("%s %q: the writer leaves it to text and the fold reads it: %v %v", as, raw, text, gerr)
				}
				continue
			}
			if gerr != nil {
				t.Errorf("%s %q: the writer stores it and the fold refuses it: %v", as, raw, gerr)
				continue
			}
			if !text.Valid || text.String != raw || typ != duckTypeName(as) {
				t.Errorf("%s %q: the fold reads it as %s %v", as, raw, typ, text)
			}
			var same bool
			if err := db.QueryRow("SELECT v IS NOT DISTINCT FROM (" + baseline.PGTypedFromTextSQL("("+sqlString(raw)+"::VARCHAR)", as) + ") FROM read_parquet('" + path + "')").Scan(&same); err != nil || !same {
				t.Errorf("%s %q: the fold's value is not the writer's (%v)", as, raw, err)
			}
		}
	}
	// A NULL is a NULL, of the column's type.
	var typ string
	var null sql.NullString
	if err := db.QueryRow("SELECT typeof(g), CAST(g AS VARCHAR) FROM (SELECT " + baseline.PGTypedFromTextSQL("v", "TIMESTAMPTZ") + " AS g FROM (SELECT NULL::VARCHAR AS v))").Scan(&typ, &null); err != nil || null.Valid || typ != "TIMESTAMP WITH TIME ZONE" {
		t.Fatalf("NULL: %s %v %v", typ, null, err)
	}
}
