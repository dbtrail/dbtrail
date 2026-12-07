package metadata

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// The edge cases of #3467, written before the code: the dot in DATA_TYPE is
// the signal, with and without surrounding space, in any case; MariaDB's own
// uuid/inet6 and every built-in type stay out of it.
func TestIsExtensionType_3467(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"vsql_uuid.uuid", true},
		{"vsql_complex.COMPLEX", true},
		{"vsql_network_address.INET", true},
		{"VSQL_UUID.UUID", true},
		{"  vsql_uuid.uuid \n", true},
		{"uuid", false},  // MariaDB 10.7+ UUID: no dot
		{"inet6", false}, // MariaDB INET6
		{"enum", false},  // DATA_TYPE of enum('a.b') is just "enum"
		{"varbinary", false},
		{"", false},
		{"   ", false},
		{".", false},
		{"a.", false},
		{".b", false},
	} {
		if got := IsExtensionType(tc.in); got != tc.want {
			t.Errorf("IsExtensionType(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestExtensionTypeReason_3467(t *testing.T) {
	u := ExtensionColumn{Name: "u", Type: "vsql_uuid.uuid"}
	c := ExtensionColumn{Name: "c", Type: "vsql_complex.COMPLEX"}
	ip := ExtensionColumn{Name: "ip", Type: "vsql_network_address.INET"}
	for _, tc := range []struct {
		cols []ExtensionColumn
		want string
	}{
		{nil, ""},
		{[]ExtensionColumn{u}, "extension type: column u is vsql_uuid.uuid"},
		{[]ExtensionColumn{u, c}, "extension type: column u is vsql_uuid.uuid, and 1 more column"},
		{[]ExtensionColumn{u, c, ip}, "extension type: column u is vsql_uuid.uuid, and 2 more columns"},
	} {
		if got := ExtensionTypeReason(tc.cols); got != tc.want {
			t.Errorf("ExtensionTypeReason(%v) = %q, want %q", tc.cols, got, tc.want)
		}
		if tc.want != "" && !IsExtensionTypeReason(tc.want) {
			t.Errorf("IsExtensionTypeReason(%q) = false for a reason ExtensionTypeReason wrote", tc.want)
		}
	}
}

func TestIsExtensionTypeReason_3467(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"extension type: column u is vsql_uuid.uuid", true},
		{"no primary key; extension type: column k is vsql_uuid.uuid", true},
		{"not InnoDB; no primary key; extension type: column k is a.b", true},
		{"no primary key", false},
		{"not InnoDB; no primary key", false},
		{"", false},
		{"extension typed", false},
	} {
		if got := IsExtensionTypeReason(tc.in); got != tc.want {
			t.Errorf("IsExtensionTypeReason(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

// A reason longer than snapshot_exclusions.reason holds would fail the
// snapshot's transaction under a strict sql_mode (ERROR 1406), and with it
// the DDL hook: capture would stop. Cut to fit, by characters not bytes, and
// still recognized as the extension-type reason.
func TestFitExclusionReason_3467(t *testing.T) {
	long := ExtensionTypeReason([]ExtensionColumn{{Name: strings.Repeat("é", 64), Type: strings.Repeat("x", 64) + "." + strings.Repeat("y", 64)}})
	combined := ExclusionReasonNotInnoDB + ExclusionReasonSeparator + ExclusionReasonNoPrimaryKey + ExclusionReasonSeparator + long
	for _, in := range []string{long, combined} {
		got := fitExclusionReason(in)
		if n := utf8.RuneCountInString(got); n > snapshotExclusionReasonMax {
			t.Errorf("fitExclusionReason gave %d characters, the column holds %d: %q", n, snapshotExclusionReasonMax, got)
		}
		if !utf8.ValidString(got) {
			t.Errorf("fitExclusionReason cut inside a character: %q", got)
		}
		if !IsExtensionTypeReason(got) {
			t.Errorf("the cut reason is no longer recognized: %q", got)
		}
	}
	short := ExtensionTypeReason([]ExtensionColumn{{Name: "u", Type: "vsql_uuid.uuid"}})
	if got := fitExclusionReason(short); got != short {
		t.Errorf("a reason that fits was changed: %q", got)
	}
}

// The extension reason joins the others last, with the same separator, so
// the status report still reads the parts a statement can fix.
func TestRefusalReasonsWithExtensionTypes_3467(t *testing.T) {
	ext := map[string][]ExtensionColumn{
		"shop.ukeys": {{Name: "k", Type: "vsql_uuid.uuid"}},
		"shop.both":  {{Name: "c", Type: "vsql_complex.COMPLEX"}},
	}
	got := refusalReasons([]string{"shop.myisam"}, []string{"shop.both"}, ext)
	want := map[string]string{
		"shop.myisam": ExclusionReasonNotInnoDB,
		"shop.both":   "no primary key; extension type: column c is vsql_complex.COMPLEX",
		"shop.ukeys":  "extension type: column k is vsql_uuid.uuid",
	}
	if len(got) != len(want) {
		t.Fatalf("refusalReasons = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("reason for %s = %q, want %q", k, got[k], v)
		}
	}
}

func TestExtensionColumnsByTable_3467(t *testing.T) {
	cols := []columnRow{
		{schemaName: "shop", tableName: "items", columnName: "id", dataType: "int"},
		{schemaName: "shop", tableName: "items", columnName: "u", dataType: "vsql_uuid.uuid"},
		{schemaName: "shop", tableName: "items", columnName: "c", dataType: "vsql_complex.COMPLEX"},
		{schemaName: "shop", tableName: "plain", columnName: "e", dataType: "enum", columnType: "enum('a.b','c')"},
		{schemaName: "maria", tableName: "m", columnName: "u", dataType: "uuid"},
	}
	got := extensionColumnsByTable(cols)
	if len(got) != 1 {
		t.Fatalf("tables with extension columns = %v, want only shop.items", got)
	}
	items := got["shop.items"]
	if len(items) != 2 || items[0] != (ExtensionColumn{"u", "vsql_uuid.uuid"}) || items[1] != (ExtensionColumn{"c", "vsql_complex.COMPLEX"}) {
		t.Errorf("shop.items = %v, want u then c in column order", items)
	}
}

// A snapshot written before #3467 holds such a table; the resolver leaves it
// out the way a new snapshot does, says why without the primary-key advice,
// and leaves every other table, and a MariaDB uuid column, alone.
func TestResolverLeavesOutExtensionTypedTables_3467(t *testing.T) {
	tables := map[string]*TableMeta{
		"shop.items": {Schema: "shop", Table: "items", Columns: []ColumnMeta{
			{Name: "id", DataType: "int", IsPK: true}, {Name: "u", DataType: "vsql_uuid.uuid"}}},
		"shop.ukeys": {Schema: "shop", Table: "ukeys", Columns: []ColumnMeta{
			{Name: "k", DataType: "vsql_uuid.uuid", IsPK: true}, {Name: "v", DataType: "int"}}},
		"shop.orders": {Schema: "shop", Table: "orders", Columns: []ColumnMeta{
			{Name: "id", DataType: "int", IsPK: true}}},
		"maria.m": {Schema: "maria", Table: "m", Columns: []ColumnMeta{
			{Name: "u", DataType: "uuid", IsPK: true}}},
	}
	r := NewResolverFromTablesAtExcluding(7, time.Time{}, tables, map[string]string{"shop.nokey": ExclusionReasonNoPrimaryKey})
	r.excludeExtensionTypedTables()

	for _, key := range []string{"shop.orders", "maria.m"} {
		s, tb, _ := strings.Cut(key, ".")
		if _, err := r.Resolve(s, tb); err != nil {
			t.Errorf("%s should still resolve: %v", key, err)
		}
	}
	for key, col := range map[string]string{"shop.items": "column u is vsql_uuid.uuid", "shop.ukeys": "column k is vsql_uuid.uuid"} {
		s, tb, _ := strings.Cut(key, ".")
		reason, ok := r.ExclusionReason(s, tb)
		if !ok || !strings.Contains(reason, col) {
			t.Errorf("ExclusionReason(%s) = %q, %v; want it to name %q", key, reason, ok, col)
		}
		_, err := r.Resolve(s, tb)
		if err == nil {
			t.Fatalf("%s resolved; it has a column of an extension type", key)
		}
		if msg := err.Error(); !strings.Contains(msg, col) || strings.Contains(msg, "primary key") {
			t.Errorf("Resolve(%s) error = %q; want it to name %q and give no primary-key advice", key, msg, col)
		}
	}
	// An exclusion the snapshot recorded for another reason is kept as it was.
	if reason, ok := r.ExclusionReason("shop", "nokey"); !ok || reason != ExclusionReasonNoPrimaryKey {
		t.Errorf("the recorded no-primary-key exclusion changed: %q, %v", reason, ok)
	}
	if _, err := r.Resolve("shop", "nokey"); err == nil || !strings.Contains(err.Error(), "add an explicit primary key") {
		t.Errorf("the no-primary-key advice must stay for that reason: %v", err)
	}
}

func TestExtensionTypeRefusalErrorMatchesSentinel_3467(t *testing.T) {
	err := ExtensionTypeRefusalError("shop", "items", "extension type: column u is vsql_uuid.uuid", "no reversal SQL is generated")
	if !errors.Is(err, ErrExtensionType) {
		t.Fatal("the refusal does not match ErrExtensionType")
	}
	for _, want := range []string{"shop.items", "column u is vsql_uuid.uuid", "no reversal SQL is generated"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not say %q", err, want)
		}
	}
}

func TestExtensionTablesLineNamesEveryColumn_3467(t *testing.T) {
	got := extensionTablesLine(map[string][]ExtensionColumn{
		"shop.ukeys": {{Name: "k", Type: "vsql_uuid.uuid"}},
		"shop.items": {{Name: "u", Type: "vsql_uuid.uuid"}, {Name: "ip", Type: "vsql_network_address.INET"}},
	})
	want := "tables with a column of a type a server extension defines, which DBTrail does not capture: " +
		"shop.items (u vsql_uuid.uuid, ip vsql_network_address.INET), shop.ukeys (k vsql_uuid.uuid)"
	if got != want {
		t.Errorf("extensionTablesLine = %q\nwant %q", got, want)
	}
	if extensionTablesLine(nil) != "" {
		t.Error("no tables must give no line")
	}
}

// The one warning the DDL hook and `bintrail index` log: each table with its
// reason, so the column and type of an extension-typed table are in the log.
func TestWarnDDLExclusions_3467(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	WarnDDLExclusions(SnapshotStats{SnapshotID: 4})
	if buf.Len() != 0 {
		t.Fatalf("no table left out must log nothing, got %q", buf.String())
	}
	WarnDDLExclusions(SnapshotStats{SnapshotID: 4, Excluded: []ExcludedTable{
		{Schema: "shop", Table: "ukeys", Reason: "extension type: column k is vsql_uuid.uuid"},
		{Schema: "shop", Table: "logs", Reason: ExclusionReasonNoPrimaryKey},
	}})
	out := buf.String()
	for _, want := range []string{"level=WARN", "server extension defines", "shop.ukeys (extension type: column k is vsql_uuid.uuid)", "shop.logs (no primary key)", "snapshot_id=4"} {
		if !strings.Contains(out, want) {
			t.Errorf("warning %q does not say %q", out, want)
		}
	}
	if strings.Contains(out, "—") {
		t.Errorf("the warning holds a long dash: %q", out)
	}
}
