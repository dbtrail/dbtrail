package shim

import (
	"regexp"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
)

// Three SELECTs clients send on their own: SELECT DATABASE() (the mysql
// client sends it before every USE, to learn which database it is on),
// SELECT VERSION(), and SELECT 1 (a pool checking that a connection is
// alive). They used to be on the handshake noise list, which answers with an
// empty OK. A SELECT answered with no result set is not an answer a client
// can read: the mysql client takes a SELECT DATABASE() without a row as a
// lost connection, so every USE on a connection the copy answers made it
// open a new connection and leave the old one open behind it (#3437).
//
// connInfoSelect answers each with the one row MySQL gives. Only the bare
// statement is answered here; anything more (an alias, a second column)
// takes the path it took before.
var connInfoSelectRE = regexp.MustCompile(`(?is)^select\s+(database\(\)|version\(\)|1)\s*;?\s*$`)

// connInfoSelect answers stmt when it is one of those SELECTs. db is the
// database the connection is on, "" for none: DATABASE() is then NULL, as
// on MySQL.
func connInfoSelect(stmt, db string) (*mysql.Result, bool) {
	stmt = strings.TrimSpace(leadingComment.ReplaceAllString(stmt, ""))
	m := connInfoSelectRE.FindStringSubmatch(stmt)
	if m == nil {
		return nil, false
	}
	var v any
	switch strings.ToLower(m[1]) {
	case "database()":
		if db != "" {
			v = []byte(db)
		}
	case "version()":
		v = []byte(portServerVersion)
	default:
		v = int64(1)
	}
	// MySQL names the column by the expression as the client wrote it.
	rs, err := mysql.BuildSimpleTextResultset([]string{m[1]}, [][]any{{v}})
	if err != nil {
		return nil, false
	}
	if v == nil {
		// No database: a NULL in a string column, which is how MySQL types
		// DATABASE(), not a column of type NULL.
		rs.Fields[0].Type = mysql.MYSQL_TYPE_VAR_STRING
	}
	return &mysql.Result{Status: mysql.SERVER_STATUS_AUTOCOMMIT, Resultset: rs}, true
}

// ConnInfoAnswer is connInfoSelect for a connection bound to no server (the
// web console's login on the port), which tracks its own database.
func ConnInfoAnswer(query, db string) (*mysql.Result, bool) { return connInfoSelect(query, db) }
