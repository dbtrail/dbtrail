package pgshim

import (
	"regexp"
	"strings"
	"testing"
)

// #3566: psql printed "server 14.0 (bintrail time-travel)", an old product
// name. The number stays the one this port answers as (the catalog
// statements are psql's for a server that says 14); the name is DBTrail.
func TestServerVersionNamesDBTrail_3566(t *testing.T) {
	if !regexp.MustCompile(`^14\.0 \(DBTrail\)$`).MatchString(serverVersion) {
		t.Errorf("server_version %q, want 14.0 (DBTrail)", serverVersion)
	}
	if strings.Contains(strings.ToLower(serverVersion), "bintrail") {
		t.Errorf("server_version %q names the old product", serverVersion)
	}
	num, perr := lookupGUC("server_version_num")
	if perr != nil {
		t.Fatal(perr)
	}
	if got := num.show(nil, nil); got != "140000" {
		t.Errorf("server_version_num %q, want 140000, the same major as server_version", got)
	}
}
