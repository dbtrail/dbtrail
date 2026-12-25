package shim

import "testing"

// #3778: a session whose collation the copy does not reproduce no longer
// keeps a spatial statement on MySQL, since nothing in it is compared as
// text; one that sorts or compares the text of ST_AsText still stays there.
func TestCollationBlocksSpatial_3778(t *testing.T) {
	const join = "SELECT z.id, COUNT(*) FROM zones z JOIN points p ON ST_Contains(z.g, p.g) GROUP BY z.id"
	const filter = "SELECT id FROM points WHERE ST_Contains(ST_GeomFromText('POLYGON((0 0,8 0,8 8,0 0))'), g)"
	const printed = "SELECT id, ST_AsText(g) FROM shapes"
	const sorted = "SELECT id, ST_AsText(g) AS t FROM shapes ORDER BY t"
	const compared = "SELECT id FROM shapes WHERE ST_AsText(g) = name"
	for _, tc := range []struct {
		name    string
		rs      routeSession
		stmt    string
		blocked bool
	}{
		{"reproduced", routeSession{}, sorted, false},
		// utf8mb4_general_ci: literals that are ASCII pass too.
		{"general_ci join", routeSession{collationDiffers: "x", collationGeneralCI: true}, join, false},
		{"general_ci filter", routeSession{collationDiffers: "x", collationGeneralCI: true}, filter, false},
		{"general_ci printed", routeSession{collationDiffers: "x", collationGeneralCI: true}, printed, false},
		{"general_ci sorted", routeSession{collationDiffers: "x", collationGeneralCI: true}, sorted, true},
		{"general_ci compared", routeSession{collationDiffers: "x", collationGeneralCI: true}, compared, true},
		// Any other collation: no literal at all.
		{"other join", routeSession{collationDiffers: "x"}, join, false},
		{"other printed", routeSession{collationDiffers: "x"}, printed, false},
		{"other filter", routeSession{collationDiffers: "x"}, filter, true},
		{"other sorted", routeSession{collationDiffers: "x"}, sorted, true},
		{"other compared", routeSession{collationDiffers: "x"}, compared, true},
	} {
		if got := tc.rs.collationBlocks(tc.stmt); got != tc.blocked {
			t.Errorf("%s: collationBlocks(%q) = %v, want %v", tc.name, tc.stmt, got, tc.blocked)
		}
	}
}
