package status

import (
	"strings"
	"testing"
)

// A table left out for a column of an extension type (#3467) gets its own
// kind, a sentence that names the column and its type, and no statement:
// nothing makes such a column capturable. Combined with a missing key the
// extension wins, since a key alone would not make the table captured.
func TestUncapturedExtensionType_3467(t *testing.T) {
	for _, reason := range []string{
		"extension type: column u is vsql_uuid.uuid, and 2 more columns",
		"no primary key; extension type: column k is vsql_uuid.uuid",
	} {
		u := UncapturedTable{Schema: "shop", Table: "items", Reason: reason, PKColumn: "id"}
		if k := u.Kind(); k != UncapturedExtensionType {
			t.Errorf("Kind(%q) = %q, want %q", reason, k, UncapturedExtensionType)
		}
		if s := u.Summary(); !strings.HasPrefix(s, "shop.items is not captured: it has a column of a type a server extension defines (") ||
			!strings.Contains(s, "vsql_uuid.uuid") {
			t.Errorf("Summary = %q", s)
		}
		if u.FixSQL() != "" {
			t.Errorf("FixSQL = %q, want none", u.FixSQL())
		}
		if intro := u.FixIntro(); !strings.Contains(intro, "no statement to run") {
			t.Errorf("FixIntro = %q", intro)
		}
		t.Logf("%s\n  %s", u.Summary(), u.FixIntro())
	}
	if s := (UncapturedTable{Schema: "shop", Table: "ukeys", Reason: "extension type: column k is vsql_uuid.uuid"}).Summary(); s != "shop.ukeys is not captured: it has a column of a type a server extension defines (column k is vsql_uuid.uuid)." {
		t.Errorf("Summary = %q", s)
	}
	// The kinds before it are unchanged.
	if k := (UncapturedTable{Reason: "no primary key"}).Kind(); k != UncapturedNoPrimaryKey {
		t.Errorf("no primary key now reads as %q", k)
	}
}
