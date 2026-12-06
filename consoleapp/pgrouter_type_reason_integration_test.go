//go:build integration

package consoleapp

import (
	"context"
	"strings"
	"testing"
	"time"
)

// The refusal of a statement that uses a column the copy does not compare as
// PostgreSQL does names that column's own reason, against a real PostgreSQL
// and the snapshot of it the port serves: an enum, a bytea, an inet or an oid
// holds no padding, and its refusal does not speak of one.

func TestIntegrationPGRouterTypeReasons(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	const table = "pgtr_alone"
	env := startPGPortFor(t, ctx, nil, pgPortFixture{table: table, slot: "pgtr_alone_slot", pub: "pgtr_alone_pub", copyOnly: true, setup: []string{
		"DROP TYPE IF EXISTS pgtr_mood",
		"CREATE TYPE pgtr_mood AS ENUM ('sad', 'ok', 'happy')",
		"CREATE TABLE " + table + " (id int PRIMARY KEY, e pgtr_mood, b bytea, a inet, o oid, j json)",
		"INSERT INTO " + table + ` VALUES (1, 'happy', '\x6162', '10.0.0.1', 10, '{"a": 1}'), (2, 'sad', '\x00', '10.0.0.2/32', 7, '{"a":1}')`,
	}})
	c := pgClient(t, ctx, env.portDSN(), nil)
	for _, tc := range []struct{ stmt, column, reason string }{
		{"SELECT id FROM " + table + " ORDER BY e", "e", "a type made in the database"},
		{"SELECT id FROM " + table + ` WHERE b = '\x6162'`, "b", "bytea"},
		{"SELECT id FROM " + table + " WHERE a = '10.0.0.1/32'", "a", "holds as text"},
		{"SELECT id FROM " + table + " WHERE o = '0010'", "o", "oid"},
		{"SELECT DISTINCT j FROM " + table, "j", "PostgreSQL has no equality for its type"},
	} {
		got := pgRows(t, c, tc.stmt)
		t.Logf("port: %s -> %q", tc.stmt, got)
		if !strings.HasPrefix(got, "error 0A000") || !strings.Contains(got, `"`+tc.column+`"`) {
			t.Errorf("%s: %q, want it refused (0A000), naming the column %q", tc.stmt, got, tc.column)
			continue
		}
		for _, wrong := range []string{"bpchar", "trailing blank", "char(n)", "padding"} {
			if strings.Contains(got, wrong) {
				t.Errorf("%s: the refusal speaks of %q, which the column's type does not have: %q", tc.stmt, wrong, got)
			}
		}
		if !strings.Contains(got, tc.reason) {
			t.Errorf("%s: the refusal does not give the type's reason (%q): %q", tc.stmt, tc.reason, got)
		}
	}
}
