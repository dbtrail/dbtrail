package doctor

import (
	"context"
	"database/sql"
	"strings"
)

// VillageSQL (https://villagesql.com) is a fork of MySQL with an extension
// framework, built on three code bases: MySQL 8.4, Percona Server 8.4 and
// MySQL 9.7. Its binary log, GTIDs and replication protocol are MySQL's, so
// DBTrail captures it as a MySQL source (FlavorMySQL): nothing below changes
// how it is read, only what a person is told it is (#3466).
//
// Measured on the published images of VillageSQL 0.0.8: VERSION() returns
// 8.4.11-villagesql-0.0.8 on both 8.4 bases and 9.7.2-villagesql-0.0.8 on the
// 9.7 one, and @@version_comment says "Source distribution" on all three, so
// only @@villagesql_server_version (mysql-8.4_0.0.8, percona-8.4_0.0.8,
// mysql-9.7_0.0.8) tells the two 8.4 bases apart.

// IsVillageSQL reports whether a VERSION() string (or a greeting's version,
// Identification.Version) is VillageSQL's, in any case. The greeting carries
// the same string as VERSION(), so step 1 can say VillageSQL before any
// login; only the code base needs the login.
func IsVillageSQL(version string) bool {
	return strings.Contains(strings.ToLower(version), "villagesql")
}

// villageSQLBases names the code bases @@villagesql_server_version spells.
var villageSQLBases = map[string]string{
	"mysql":   "MySQL",
	"percona": "Percona Server",
}

// DescribeVillageSQL says what a VillageSQL server is, from its VERSION() and
// its @@villagesql_server_version: "VillageSQL 0.0.8 on Percona Server
// 8.4.11". It returns "" when version is not VillageSQL's or serverVersion
// does not name a code base, so the caller keeps what it said before.
func DescribeVillageSQL(version, serverVersion string) string {
	version, serverVersion = strings.TrimSpace(version), strings.TrimSpace(serverVersion)
	if !IsVillageSQL(version) || serverVersion == "" {
		return ""
	}
	// "percona-8.4_0.0.8": the base and its line, then VillageSQL's release.
	base, release, _ := strings.Cut(serverVersion, "_")
	family, line, _ := strings.Cut(base, "-")
	label, ok := villageSQLBases[strings.ToLower(family)]
	if !ok {
		return ""
	}
	// VERSION() carries the base's full number before "-villagesql".
	baseVersion := line
	if i := strings.Index(strings.ToLower(version), "-villagesql"); i > 0 {
		baseVersion = version[:i]
	}
	if release == "" {
		if _, after, ok := strings.Cut(strings.ToLower(version), "villagesql-"); ok {
			release = after
		}
	}
	out := "VillageSQL"
	if release != "" {
		out += " " + release
	}
	out += " on " + label
	if baseVersion != "" {
		out += " " + baseVersion
	}
	return out
}

// sourceDescription is what the source connection check says the server is:
// "MySQL <VERSION()>" as always, or for VillageSQL what DescribeVillageSQL
// says. @@villagesql_server_version is asked only of a server whose VERSION()
// is VillageSQL's, so no other server gets one more query; a failure to read
// it keeps the plain line, since the check is about the connection.
func sourceDescription(ctx context.Context, db *sql.DB, version string) string {
	if IsVillageSQL(version) {
		var sv sql.NullString
		if err := db.QueryRowContext(ctx, "SELECT @@villagesql_server_version").Scan(&sv); err == nil {
			if d := DescribeVillageSQL(version, sv.String); d != "" {
				return d
			}
		}
	}
	return "MySQL " + version
}
