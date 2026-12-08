package consoleapp

import (
	"context"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
)

func TestPGShapeDue_3533(t *testing.T) {
	for _, tc := range []struct {
		name   string
		prev   int64
		looked bool
		m      pgShapeMark
		want   bool
	}{
		{"first look records only", 0, false, pgShapeMark{snapshotID: 9, seenLSN: 100, indexed: 200}, false},
		{"no new shape", 9, true, pgShapeMark{snapshotID: 9, seenLSN: 100, indexed: 200}, false},
		{"older shape (index rebuilt)", 9, true, pgShapeMark{snapshotID: 3, seenLSN: 100, indexed: 200}, false},
		{"new shape, capture not past it", 9, true, pgShapeMark{snapshotID: 10, seenLSN: 300, indexed: 300}, false},
		{"new shape, capture past it", 9, true, pgShapeMark{snapshotID: 10, seenLSN: 300, indexed: 301}, true},
	} {
		if got := pgShapeDue(tc.prev, tc.looked, tc.m); got != tc.want {
			t.Errorf("%s: due=%v, want %v", tc.name, got, tc.want)
		}
	}
}

// Only a PostgreSQL server with updates in its schedule is looked at: the
// index is not even read for the others.
func TestPGShapeEarly_onlyPostgres_3533(t *testing.T) {
	read := 0
	old := pgShapeMarkFn
	pgShapeMarkFn = func(context.Context, string) (pgShapeMark, bool, error) {
		read++
		return pgShapeMark{}, false, nil
	}
	t.Cleanup(func() { pgShapeMarkFn = old })
	b := &backupScheduler{}
	now := time.Now()
	if b.pgShapeEarly(context.Background(), console.ServerEntry{ID: "m", Flavor: console.FlavorMySQL}, console.ParsedBackupSchedule{Every: time.Hour}, now) {
		t.Fatal("a MySQL server started an update")
	}
	if b.pgShapeEarly(context.Background(), console.ServerEntry{ID: "p", Flavor: console.FlavorPostgres}, console.ParsedBackupSchedule{}, now) {
		t.Fatal("a schedule with no updates started one")
	}
	if read != 0 {
		t.Fatalf("the index was read %d times for servers that are not looked at", read)
	}
	if b.pgShapeEarly(context.Background(), console.ServerEntry{ID: "p", Flavor: console.FlavorPostgres}, console.ParsedBackupSchedule{Every: time.Hour}, now) || read != 1 {
		t.Fatalf("a PostgreSQL server was not looked at (reads %d)", read)
	}
}
