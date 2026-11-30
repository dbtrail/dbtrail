package cliapp

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// ─── cobra command wiring ─────────────────────────────────────────────────────

func TestSnapshotCmd_registered(t *testing.T) {
	found := false
	for _, cmd := range rootCmd.Commands() {
		if cmd.Use == "snapshot" {
			found = true
			break
		}
	}
	if !found {
		t.Error("expected 'snapshot' command to be registered under rootCmd")
	}
}

func TestSnapshotCmd_requiredFlags(t *testing.T) {
	for _, name := range []string{"source-dsn", "index-dsn"} {
		flag := snapshotCmd.Flag(name)
		if flag == nil {
			t.Fatalf("flag --%s not registered", name)
		}
		if flag.Annotations["cobra_annotation_bash_completion_one_required_flag"] == nil {
			t.Errorf("flag --%s is not marked required", name)
		}
	}
}

func TestSnapshotCmd_allFlagsRegistered(t *testing.T) {
	for _, name := range []string{"source-dsn", "index-dsn", "schemas"} {
		if snapshotCmd.Flag(name) == nil {
			t.Errorf("flag --%s not registered on snapshotCmd", name)
		}
	}
}

func TestSnapshotCmd_emptyStringDefault(t *testing.T) {
	f := snapshotCmd.Flag("schemas")
	if f == nil {
		t.Fatal("flag --schemas not registered")
	}
	if f.DefValue != "" {
		t.Errorf("flag --schemas: expected empty default, got %q", f.DefValue)
	}
}

// #3369: the report names every table the snapshot left out, why, and the
// statement that fixes it, then how a fixed table gets in. Generated from a
// real SnapshotStats; the statements come from the same code as `status` and
// `doctor`.
func TestWriteSnapshotText_namesWhatWasLeftOut(t *testing.T) {
	stats := metadata.SnapshotStats{
		SnapshotID: 3, TableCount: 2, ColumnCount: 5, FKCount: 0,
		ExcludedTables: []string{"shop.audit_log", "shop.legacy"},
		Excluded: []metadata.ExcludedTable{
			{Schema: "shop", Table: "audit_log", Reason: metadata.ExclusionReasonNoPrimaryKey, PKColumn: "id"},
			{Schema: "shop", Table: "legacy", Reason: metadata.ExclusionReasonNotInnoDB},
		},
	}
	var b strings.Builder
	writeSnapshotText(&b, stats)
	out := b.String()
	t.Logf("\n%s", out)
	for _, want := range []string{
		"Left out: 2 table(s). Their changes are NOT captured; every other table is.",
		"  shop.audit_log: no primary key\n    fix: ALTER TABLE `shop`.`audit_log` ADD COLUMN `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY FIRST;",
		"  shop.legacy: not InnoDB\n    fix: ALTER TABLE `shop`.`legacy` ENGINE=InnoDB;",
		"run `bintrail snapshot` again",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report does not say %q", want)
		}
	}

	var clean strings.Builder
	writeSnapshotText(&clean, metadata.SnapshotStats{SnapshotID: 1, TableCount: 1})
	if strings.Contains(clean.String(), "Left out") {
		t.Errorf("a snapshot that left nothing out says it did:\n%s", clean.String())
	}
}

// --format json carries excluded_tables, always: [] when nothing was left out,
// so a script never reads a missing key as "none".
func TestSnapshotJSON_excludedTablesAlwaysPresent(t *testing.T) {
	raw, err := json.Marshal(snapshotJSON(metadata.SnapshotStats{SnapshotID: 1, TableCount: 1}))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"excluded_tables":[]`) {
		t.Errorf("clean snapshot JSON = %s, want excluded_tables: []", raw)
	}
	raw, err = json.Marshal(snapshotJSON(metadata.SnapshotStats{SnapshotID: 2, TableCount: 1,
		Excluded: []metadata.ExcludedTable{{Schema: "shop", Table: "audit_log", Reason: metadata.ExclusionReasonNoPrimaryKey, PKColumn: "id"}}}))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s", raw)
	want := `"excluded_tables":[{"schema":"shop","table":"audit_log","reason":"no primary key","fix":"ALTER TABLE ` +
		"`shop`.`audit_log`" + ` ADD COLUMN ` + "`id`" + ` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY FIRST;"}]`
	if !strings.Contains(string(raw), want) {
		t.Errorf("JSON = %s\nwant it to hold %s", raw, want)
	}
}
