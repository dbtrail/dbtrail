//go:build integration

package shim

import (
	"database/sql"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// Every keyword of the linked DuckDB that a real MySQL, and a real MariaDB,
// takes as an alias without AS is one the port gets the copy to read (#3973).
func TestKeywordAliases_realServers_3973(t *testing.T) {
	check := func(t *testing.T, server *sql.DB) {
		db, words := duckKeywords(t)
		taken, refused := 0, 0
		for _, w := range words {
			var n int
			if server.QueryRow("SELECT 1 "+w).Scan(&n) != nil {
				continue
			}
			taken++
			if checkAliasOnDuckDB(t, db, w) {
				refused++
			}
		}
		if taken < 200 || refused < 200 {
			t.Errorf("the server took %d keywords as an alias and DuckDB refused %d of them: too few to check anything", taken, refused)
		}
	}
	t.Run("mysql", func(t *testing.T) {
		testutil.SkipIfNoMySQL(t)
		server, _ := testutil.CreateTestDB(t)
		check(t, server)
	})
	t.Run("mariadb", func(t *testing.T) {
		testutil.SkipIfNoMariaDB(t)
		server, _ := testutil.CreateTestMariaDB(t)
		check(t, server)
	})
}
