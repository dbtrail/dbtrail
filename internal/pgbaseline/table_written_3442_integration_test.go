//go:build integration

package pgbaseline_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/parquet-go/parquet-go"

	"github.com/dbtrail/dbtrail/internal/pgbaseline"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3442: a snapshot counts a table as done when TableWritten tells it, so
// it must come once per table, by the table's own names, and only once its
// Parquet file is whole (the footer is written last, at Close).
func TestPGBaseline_TableWrittenOnceTheFileIsWhole(t *testing.T) {
	baseDSN := testutil.SkipIfNoPostgres(t)
	ctx := context.Background()
	const pub, slot = "bintrail_pgbaseline_it_3442_pub", "bintrail_pgbaseline_it_3442_slot"
	tables := []string{"pgb3442_a", "pgb3442_b", `"PGB3442_Mixed"`}
	setup, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { setup.Close(context.Background()) })
	drop := func() {
		bg := context.Background()
		_, _ = setup.Exec(bg, "DROP PUBLICATION IF EXISTS "+pub)
		for _, tbl := range tables {
			_, _ = setup.Exec(bg, "DROP TABLE IF EXISTS "+tbl)
		}
		_, _ = setup.Exec(bg, "SELECT pg_drop_replication_slot($1) WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)", slot)
	}
	drop()
	t.Cleanup(drop)
	for _, tbl := range tables {
		for _, q := range []string{
			fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v text)", tbl),
			fmt.Sprintf("INSERT INTO %s SELECT g, md5(g::text) FROM generate_series(1, 20000) g", tbl),
		} {
			if _, err := setup.Exec(ctx, q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
	}
	if _, err := setup.Exec(ctx, "CREATE PUBLICATION "+pub+" FOR TABLE pgb3442_a, pgb3442_b, \"PGB3442_Mixed\""); err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	var (
		mu      sync.Mutex
		snapDir string
		told    []string
		bad     []string
	)
	_, err = pgbaseline.Run(ctx, pgbaseline.Config{
		QueryDSN: baseDSN, ReplDSN: replDSN(baseDSN), SlotName: slot, Publication: pub, OutputDir: out, Parallelism: 2,
		DirStarting: func(root, name string) { snapDir = filepath.Join(root, name) },
		TableWritten: func(schema, table string) {
			p := filepath.Join(snapDir, schema, table+".parquet")
			whole := func() error {
				f, err := os.Open(p)
				if err != nil {
					return err
				}
				defer f.Close()
				fi, err := f.Stat()
				if err != nil {
					return err
				}
				_, err = parquet.OpenFile(f, fi.Size())
				return err
			}()
			mu.Lock()
			defer mu.Unlock()
			told = append(told, schema+"."+table)
			if whole != nil {
				bad = append(bad, schema+"."+table+": "+whole.Error())
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(bad) > 0 {
		t.Fatalf("told before the file was whole: %v", bad)
	}
	slices.Sort(told)
	if want := []string{"public.PGB3442_Mixed", "public.pgb3442_a", "public.pgb3442_b"}; !slices.Equal(told, want) {
		t.Fatalf("told %v, want %v", told, want)
	}
}
