package reconstruct

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// #3610: on a new PostgreSQL install, before the first captured write, the
// index records no table shape at all. Every scheduled update used to fail
// on loading the shapes, so the first one was replaced by a full read of the
// source (the one a day allowed) and the rest repeated the notice at every
// slot. A table with no shape is updated from the shape its own file records
// (pgtable.go), so an index with none is the same case for every table: the
// run goes on with no shapes loaded.
func TestRunResolver_3610(t *testing.T) {
	other := errors.New("dial tcp 10.0.0.5:3306: connect: connection refused")
	cases := []struct {
		name    string
		err     error
		pg      bool
		goesOn  bool // the run goes on with no shapes loaded
		advice  int  // how many times `bintrail snapshot` is named
		noSnaps bool // errors.Is(..., metadata.ErrNoSnapshots) on a refusal
	}{
		{"PostgreSQL, no shape yet", metadata.ErrNoSnapshots, true, true, 0, false},
		{"PostgreSQL, no shape yet, wrapped", fmt.Errorf("latest: %w", metadata.ErrNoSnapshots), true, true, 0, false},
		{"PostgreSQL, the index cannot be read", other, true, false, 0, false},
		{"MySQL, no schema snapshot yet", metadata.ErrNoSnapshots, false, false, 1, true},
		{"MySQL, the index cannot be read", other, false, false, 1, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			pgNoShapesSaid.Clear()
			r, err := runResolver(c.err, c.pg, "idx_"+strings.ReplaceAll(c.name, " ", "_"))
			if c.goesOn {
				if err != nil || r == nil {
					t.Fatalf("got (%v, %v); want an empty resolver and no error", r, err)
				}
				if r.TableCount() != 0 {
					t.Fatalf("resolver holds %d tables, want none", r.TableCount())
				}
				if _, rerr := r.Resolve("public", "orders"); rerr == nil {
					t.Fatal("an empty resolver resolved a table")
				}
				return
			}
			if r != nil || err == nil {
				t.Fatalf("got (%v, %v); want a refusal", r, err)
			}
			msg := err.Error()
			if n := strings.Count(msg, "`bintrail snapshot`"); n != c.advice {
				t.Errorf("%q names `bintrail snapshot` %d times, want %d", msg, n, c.advice)
			}
			if errors.Is(err, metadata.ErrNoSnapshots) != c.noSnaps {
				t.Errorf("errors.Is(ErrNoSnapshots) = %v, want %v", !c.noSnaps, c.noSnaps)
			}
			if !c.noSnaps && !errors.Is(err, c.err) {
				t.Errorf("%q does not wrap %v", msg, c.err)
			}
			if c.pg && strings.Contains(msg, "MySQL") {
				t.Errorf("a PostgreSQL message says MySQL: %q", msg)
			}
		})
	}
}

// The run-level notice is said once per index database per process, not at
// every update: the condition lasts until the first captured write, which on
// a quiet database can be days.
func TestRunResolver_NoticeOncePerIndex_3610(t *testing.T) {
	buf := captureSlog(t)
	pgNoShapesSaid.Clear()
	for range 3 {
		if _, err := runResolver(metadata.ErrNoSnapshots, true, "bintrail_idx_a"); err != nil {
			t.Fatal(err)
		}
	}
	if n := strings.Count(buf.String(), "no table shape yet"); n != 1 {
		t.Fatalf("notice said %d times for one index over three updates, want 1:\n%s", n, buf)
	}
	if _, err := runResolver(metadata.ErrNoSnapshots, true, "bintrail_idx_b"); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(buf.String(), "no table shape yet"); n != 2 {
		t.Fatalf("a second index did not get its own notice (%d lines):\n%s", n, buf)
	}
	out := buf.String()
	if strings.Contains(out, "MySQL") || strings.Contains(out, "bintrail snapshot") {
		t.Fatalf("the PostgreSQL notice names MySQL or a command that does not apply:\n%s", out)
	}
	if !strings.Contains(out, "level=INFO") || strings.Contains(out, "level=WARN") {
		t.Fatalf("the notice is not an Info line (nothing is wrong on a new install):\n%s", out)
	}
	// An index whose name could not be read (an unparsable DSN) is still said
	// once, not at every run.
	buf.Reset()
	for range 2 {
		if _, err := runResolver(metadata.ErrNoSnapshots, true, ""); err != nil {
			t.Fatal(err)
		}
	}
	if n := strings.Count(buf.String(), "no table shape yet"); n != 1 {
		t.Fatalf("notice for an unnamed index said %d times, want 1:\n%s", n, buf)
	}
}

// The per-table line ("the index records no shape of this table…") is said
// once per index and table: a lookup table nothing writes to is in this state
// for as long as capture runs, and it used to repeat at every update.
func TestNoShapeFromFileOnce_3610(t *testing.T) {
	pgNoShapeTableSaid.Clear()
	if !noShapeFromFileFirst("idx_a", "public", "orders") {
		t.Fatal("first time for idx_a public.orders not reported as first")
	}
	if noShapeFromFileFirst("idx_a", "public", "orders") {
		t.Fatal("second time for idx_a public.orders reported as first")
	}
	for _, k := range [][3]string{
		{"idx_a", "public", "items"},   // another table
		{"idx_b", "public", "orders"},  // another index, same table
		{"idx_a", "other", "orders"},   // another schema, same table name
		{"idx_a", "public.orders", ""}, // the same characters split differently
	} {
		if !noShapeFromFileFirst(k[0], k[1], k[2]) {
			t.Errorf("%v reported as already said", k)
		}
	}
}

// captureSlog sends the default logger to a buffer for the test, text-encoded
// at Debug, and puts it back afterwards.
func captureSlog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}
