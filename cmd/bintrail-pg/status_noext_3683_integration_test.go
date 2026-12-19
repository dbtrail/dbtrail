//go:build integration

package main

import (
	"context"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestStatusCommandHasNoExtensionsSection_Integration (#3683): through the
// real `bintrail-pg status`, neither the text report nor the JSON names the
// DuckDB extensions.
func TestStatusCommandHasNoExtensionsSection_Integration(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	t.Setenv("DO_NOT_TRACK", "1")
	ctx := context.Background()
	index, name := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, index, 4, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := indexer.EnsureSchema(index); err != nil {
		t.Fatal(err)
	}
	for _, format := range []string{"text", "json"} {
		out := stdoutOf(t, func() error {
			rootCmd.SetArgs([]string{"status", "--index-dsn", testutil.IntegrationDSN(name), "--format", format})
			return rootCmd.ExecuteContext(ctx)
		})
		if !strings.Contains(out, "artition") {
			t.Fatalf("%s: not a status report:\n%s", format, out)
		}
		if strings.Contains(out, "DuckDB extensions") || strings.Contains(out, "duckdb_extensions") || strings.Contains(out, "spatial") {
			t.Errorf("%s: bintrail-pg status names the DuckDB extensions:\n%s", format, out)
		}
	}
}

func stdoutOf(t *testing.T, fn func() error) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	prev := os.Stdout
	os.Stdout = w
	done := make(chan string)
	go func() { b, _ := io.ReadAll(r); done <- string(b) }()
	runErr := fn()
	os.Stdout = prev
	w.Close()
	out := <-done
	if runErr != nil {
		t.Fatalf("status: %v\n%s", runErr, out)
	}
	return out
}
