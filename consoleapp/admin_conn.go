package consoleapp

import (
	"errors"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/replicastmt"
	"github.com/dbtrail/dbtrail/internal/shim"
)

// A connection opened with the web console's login (#3257). It is bound to
// no server and answers the replication statements, the questions clients
// ask on their own as they connect, SHOW WARNINGS and PING; everything else
// is refused, as on the monitor login's connection. It answers the same
// whether the MySQL port is turned on or off: with the port off it is the
// only login the port takes.

// errAdminOnly answers anything that is not a replication statement.
var errAdminOnly = gomysql.NewError(gomysql.ER_SPECIFIC_ACCESS_DENIED_ERROR,
	"this connection logged in with the web console's login, which answers replication statements only "+
		"(CHANGE REPLICATION SOURCE TO, START REPLICA, STOP REPLICA, SHOW REPLICA STATUS); log in with a server's name to query it")

// errAdminNotYet answers a replication statement this version reads and
// does not run yet.
var errAdminNotYet = gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET,
	"this version of DBTrail reads this replication statement and does not run it yet: "+
		"add, start and stop the databases DBTrail records in the web interface, or with bintrail-console server add, server start and server stop")

// errAdminPrepared answers a replication statement sent as a prepared
// statement: MySQL takes some of them that way, this port does not.
var errAdminPrepared = gomysql.NewError(gomysql.ER_UNSUPPORTED_PS,
	"This command is not supported in the prepared statement protocol yet: send replication statements as text")

// adminAnswer is what the admin connection answers query with.
func (r *routingHandler) adminAnswer(query string) (*gomysql.Result, error) {
	if last := r.adminLast; last != nil && replicationShowWarningsRE.MatchString(query) {
		r.adminLast = nil
		rs, err := gomysql.BuildSimpleTextResultset([]string{"Level", "Code", "Message"},
			[][]any{{"Error", int64(last.Code), last.Message}})
		if err != nil {
			return nil, err
		}
		return &gomysql.Result{Status: gomysql.SERVER_STATUS_AUTOCOMMIT, Resultset: rs}, nil
	}
	r.adminLast = nil
	if replicationShowWarningsRE.MatchString(query) {
		rs, err := gomysql.BuildSimpleTextResultset([]string{"Level", "Code", "Message"}, nil)
		if err != nil {
			return nil, err
		}
		return &gomysql.Result{Status: gomysql.SERVER_STATUS_AUTOCOMMIT, Resultset: rs}, nil
	}
	if res, ok := shim.SysVarAnswer(query); ok {
		return res, nil
	}
	if shim.IsHandshakeNoise(query) {
		return &gomysql.Result{Status: gomysql.SERVER_STATUS_AUTOCOMMIT}, nil
	}
	err := adminStatementError(query)
	var me *gomysql.MyError
	if errors.As(err, &me) {
		r.adminLast = me
	}
	return nil, err
}

// adminStatementError is the answer to a statement that is not the client's
// own chatter: the reader's refusal for a replication statement it cannot
// read, errAdminNotYet for one it reads, errAdminOnly for anything else.
func adminStatementError(query string) error {
	_, err := replicastmt.Parse(query)
	var re *replicastmt.Error
	switch {
	case err == nil:
		return errAdminNotYet
	case errors.As(err, &re):
		return gomysql.NewError(re.Code, re.Message)
	}
	return errAdminOnly
}

// adminPrepare answers COM_STMT_PREPARE on the admin connection.
func adminPrepare(query string) error {
	if _, err := replicastmt.Parse(query); !errors.Is(err, replicastmt.ErrNotReplication) {
		return errAdminPrepared
	}
	return errAdminOnly
}
