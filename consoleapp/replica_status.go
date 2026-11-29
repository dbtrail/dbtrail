package consoleapp

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/streamrun"
)

// SHOW REPLICA STATUS on the admin connection (#3257): one row per MySQL or
// MariaDB source DBTrail records, under the columns MySQL answers with, so a
// tool reads it by name or by position as it reads a replica's.
//
// The columns, their order and their types are MySQL's and MariaDB's own,
// read from real servers (MySQL 8.0.46 and 8.4.13, MariaDB 10.11.20 and
// 11.4.14) and pinned by replica_status_3257_test.go:
//   - SHOW REPLICA STATUS: MySQL 8.0.22 and later's names, the same 60
//     columns in 8.0 and 8.4;
//   - SHOW SLAVE STATUS: the same 60 under the old names, as MySQL 8.0
//     answers it (8.4 no longer takes the statement);
//   - SHOW SLAVE 'x' STATUS or SHOW REPLICA 'x' STATUS, MariaDB's syntax:
//     MariaDB's 54 columns;
//   - SHOW ALL SLAVES STATUS: MariaDB's 62, the connection's name first.

// replicaKind is a column's type as MySQL sends it.
type replicaKind uint8

const (
	replicaText   replicaKind = iota // VARCHAR
	replicaUint32                    // UNSIGNED INT
	replicaUint64                    // UNSIGNED BIGINT
	replicaDouble                    // DOUBLE
)

// replicaColumn is one column of a shape: its name there, the value it
// shows (a key of replicaValues) and its type.
type replicaColumn struct {
	name, key string
	kind      replicaKind
}

// replicaShape is which of the four answers a statement gets.
type replicaShape int

const (
	shapeReplica    replicaShape = iota // SHOW REPLICA STATUS
	shapeSlave                          // SHOW SLAVE STATUS
	shapeMariaDB                        // SHOW SLAVE 'x' STATUS
	shapeMariaDBAll                     // SHOW ALL SLAVES STATUS
)

// mysqlReplicaColumns: MySQL's columns, each with its 8.0.22+ name, its old
// name, and its type. The 8.0.22+ name is the value's key.
var mysqlReplicaColumns = []struct {
	replica, slave string
	kind           replicaKind
}{
	{"Replica_IO_State", "Slave_IO_State", replicaText},
	{"Source_Host", "Master_Host", replicaText},
	{"Source_User", "Master_User", replicaText},
	{"Source_Port", "Master_Port", replicaUint32},
	{"Connect_Retry", "Connect_Retry", replicaUint32},
	{"Source_Log_File", "Master_Log_File", replicaText},
	{"Read_Source_Log_Pos", "Read_Master_Log_Pos", replicaUint64},
	{"Relay_Log_File", "Relay_Log_File", replicaText},
	{"Relay_Log_Pos", "Relay_Log_Pos", replicaUint64},
	{"Relay_Source_Log_File", "Relay_Master_Log_File", replicaText},
	{"Replica_IO_Running", "Slave_IO_Running", replicaText},
	{"Replica_SQL_Running", "Slave_SQL_Running", replicaText},
	{"Replicate_Do_DB", "Replicate_Do_DB", replicaText},
	{"Replicate_Ignore_DB", "Replicate_Ignore_DB", replicaText},
	{"Replicate_Do_Table", "Replicate_Do_Table", replicaText},
	{"Replicate_Ignore_Table", "Replicate_Ignore_Table", replicaText},
	{"Replicate_Wild_Do_Table", "Replicate_Wild_Do_Table", replicaText},
	{"Replicate_Wild_Ignore_Table", "Replicate_Wild_Ignore_Table", replicaText},
	{"Last_Errno", "Last_Errno", replicaUint32},
	{"Last_Error", "Last_Error", replicaText},
	{"Skip_Counter", "Skip_Counter", replicaUint32},
	{"Exec_Source_Log_Pos", "Exec_Master_Log_Pos", replicaUint64},
	{"Relay_Log_Space", "Relay_Log_Space", replicaUint64},
	{"Until_Condition", "Until_Condition", replicaText},
	{"Until_Log_File", "Until_Log_File", replicaText},
	{"Until_Log_Pos", "Until_Log_Pos", replicaUint64},
	{"Source_SSL_Allowed", "Master_SSL_Allowed", replicaText},
	{"Source_SSL_CA_File", "Master_SSL_CA_File", replicaText},
	{"Source_SSL_CA_Path", "Master_SSL_CA_Path", replicaText},
	{"Source_SSL_Cert", "Master_SSL_Cert", replicaText},
	{"Source_SSL_Cipher", "Master_SSL_Cipher", replicaText},
	{"Source_SSL_Key", "Master_SSL_Key", replicaText},
	{"Seconds_Behind_Source", "Seconds_Behind_Master", replicaUint64},
	{"Source_SSL_Verify_Server_Cert", "Master_SSL_Verify_Server_Cert", replicaText},
	{"Last_IO_Errno", "Last_IO_Errno", replicaUint32},
	{"Last_IO_Error", "Last_IO_Error", replicaText},
	{"Last_SQL_Errno", "Last_SQL_Errno", replicaUint32},
	{"Last_SQL_Error", "Last_SQL_Error", replicaText},
	{"Replicate_Ignore_Server_Ids", "Replicate_Ignore_Server_Ids", replicaText},
	{"Source_Server_Id", "Master_Server_Id", replicaUint32},
	{"Source_UUID", "Master_UUID", replicaText},
	{"Source_Info_File", "Master_Info_File", replicaText},
	{"SQL_Delay", "SQL_Delay", replicaUint32},
	{"SQL_Remaining_Delay", "SQL_Remaining_Delay", replicaUint32},
	{"Replica_SQL_Running_State", "Slave_SQL_Running_State", replicaText},
	{"Source_Retry_Count", "Master_Retry_Count", replicaUint64},
	{"Source_Bind", "Master_Bind", replicaText},
	{"Last_IO_Error_Timestamp", "Last_IO_Error_Timestamp", replicaText},
	{"Last_SQL_Error_Timestamp", "Last_SQL_Error_Timestamp", replicaText},
	{"Source_SSL_Crl", "Master_SSL_Crl", replicaText},
	{"Source_SSL_Crlpath", "Master_SSL_Crlpath", replicaText},
	{"Retrieved_Gtid_Set", "Retrieved_Gtid_Set", replicaText},
	{"Executed_Gtid_Set", "Executed_Gtid_Set", replicaText},
	{"Auto_Position", "Auto_Position", replicaUint32},
	{"Replicate_Rewrite_DB", "Replicate_Rewrite_DB", replicaText},
	{"Channel_Name", "Channel_Name", replicaText},
	{"Source_TLS_Version", "Master_TLS_Version", replicaText},
	{"Source_public_key_path", "Master_public_key_path", replicaText},
	{"Get_Source_public_key", "Get_master_public_key", replicaUint32},
	{"Network_Namespace", "Network_Namespace", replicaText},
}

// mariadbSlaveColumns: MariaDB's SHOW SLAVE 'x' STATUS. A key that is a
// MySQL 8.0.22+ name shows that column's value; the others are MariaDB's own.
var mariadbSlaveColumns = []replicaColumn{
	{"Slave_IO_State", "Replica_IO_State", replicaText},
	{"Master_Host", "Source_Host", replicaText},
	{"Master_User", "Source_User", replicaText},
	{"Master_Port", "Source_Port", replicaUint32},
	{"Connect_Retry", "Connect_Retry", replicaUint32},
	{"Master_Log_File", "Source_Log_File", replicaText},
	{"Read_Master_Log_Pos", "Read_Source_Log_Pos", replicaUint64},
	{"Relay_Log_File", "Relay_Log_File", replicaText},
	{"Relay_Log_Pos", "Relay_Log_Pos", replicaUint64},
	{"Relay_Master_Log_File", "Relay_Source_Log_File", replicaText},
	{"Slave_IO_Running", "Replica_IO_Running", replicaText},
	{"Slave_SQL_Running", "Replica_SQL_Running", replicaText},
	{"Replicate_Do_DB", "Replicate_Do_DB", replicaText},
	{"Replicate_Ignore_DB", "Replicate_Ignore_DB", replicaText},
	{"Replicate_Do_Table", "Replicate_Do_Table", replicaText},
	{"Replicate_Ignore_Table", "Replicate_Ignore_Table", replicaText},
	{"Replicate_Wild_Do_Table", "Replicate_Wild_Do_Table", replicaText},
	{"Replicate_Wild_Ignore_Table", "Replicate_Wild_Ignore_Table", replicaText},
	{"Last_Errno", "Last_Errno", replicaUint32},
	{"Last_Error", "Last_Error", replicaText},
	{"Skip_Counter", "Skip_Counter", replicaUint32},
	{"Exec_Master_Log_Pos", "Exec_Source_Log_Pos", replicaUint64},
	{"Relay_Log_Space", "Relay_Log_Space", replicaUint64},
	{"Until_Condition", "Until_Condition", replicaText},
	{"Until_Log_File", "Until_Log_File", replicaText},
	{"Until_Log_Pos", "Until_Log_Pos", replicaUint64},
	{"Master_SSL_Allowed", "Source_SSL_Allowed", replicaText},
	{"Master_SSL_CA_File", "Source_SSL_CA_File", replicaText},
	{"Master_SSL_CA_Path", "Source_SSL_CA_Path", replicaText},
	{"Master_SSL_Cert", "Source_SSL_Cert", replicaText},
	{"Master_SSL_Cipher", "Source_SSL_Cipher", replicaText},
	{"Master_SSL_Key", "Source_SSL_Key", replicaText},
	{"Seconds_Behind_Master", "Seconds_Behind_Source", replicaUint64},
	{"Master_SSL_Verify_Server_Cert", "Source_SSL_Verify_Server_Cert", replicaText},
	{"Last_IO_Errno", "Last_IO_Errno", replicaUint32},
	{"Last_IO_Error", "Last_IO_Error", replicaText},
	{"Last_SQL_Errno", "Last_SQL_Errno", replicaUint32},
	{"Last_SQL_Error", "Last_SQL_Error", replicaText},
	{"Replicate_Ignore_Server_Ids", "Replicate_Ignore_Server_Ids", replicaText},
	{"Master_Server_Id", "Source_Server_Id", replicaUint32},
	{"Master_SSL_Crl", "Source_SSL_Crl", replicaText},
	{"Master_SSL_Crlpath", "Source_SSL_Crlpath", replicaText},
	{"Using_Gtid", "Using_Gtid", replicaText},
	{"Gtid_IO_Pos", "Gtid_IO_Pos", replicaText},
	{"Replicate_Do_Domain_Ids", "Replicate_Do_Domain_Ids", replicaText},
	{"Replicate_Ignore_Domain_Ids", "Replicate_Ignore_Domain_Ids", replicaText},
	{"Parallel_Mode", "Parallel_Mode", replicaText},
	{"SQL_Delay", "SQL_Delay", replicaUint32},
	{"SQL_Remaining_Delay", "SQL_Remaining_Delay", replicaUint32},
	{"Slave_SQL_Running_State", "Replica_SQL_Running_State", replicaText},
	{"Slave_DDL_Groups", "Slave_DDL_Groups", replicaUint64},
	{"Slave_Non_Transactional_Groups", "Slave_Non_Transactional_Groups", replicaUint64},
	{"Slave_Transactional_Groups", "Slave_Transactional_Groups", replicaUint64},
	{"Replicate_Rewrite_DB", "Replicate_Rewrite_DB", replicaText},
}

// mariadbAllHead and mariadbAllTail are what SHOW ALL SLAVES STATUS has
// around mariadbSlaveColumns.
var (
	mariadbAllHead = []replicaColumn{
		{"Connection_name", "Channel_Name", replicaText},
		{"Slave_SQL_State", "Replica_SQL_Running_State", replicaText},
	}
	mariadbAllTail = []replicaColumn{
		{"Retried_transactions", "Retried_transactions", replicaUint32},
		{"Max_relay_log_size", "Max_relay_log_size", replicaUint64},
		{"Executed_log_entries", "Executed_log_entries", replicaUint32},
		{"Slave_received_heartbeats", "Slave_received_heartbeats", replicaUint32},
		{"Slave_heartbeat_period", "Slave_heartbeat_period", replicaDouble},
		{"Gtid_Slave_Pos", "Gtid_Slave_Pos", replicaText},
	}
)

// columns is the shape's columns, in order.
func (s replicaShape) columns() []replicaColumn {
	switch s {
	case shapeMariaDB:
		return mariadbSlaveColumns
	case shapeMariaDBAll:
		out := append([]replicaColumn{}, mariadbAllHead...)
		out = append(out, mariadbSlaveColumns...)
		return append(out, mariadbAllTail...)
	}
	out := make([]replicaColumn, len(mysqlReplicaColumns))
	for i, c := range mysqlReplicaColumns {
		name := c.replica
		if s == shapeSlave {
			name = c.slave
		}
		out[i] = replicaColumn{name: name, key: c.replica, kind: c.kind}
	}
	return out
}

func (s replicaShape) mariadb() bool { return s == shapeMariaDB || s == shapeMariaDBAll }

// replicaSource is what one row is made of: the server as the web interface
// lists it, its capture's state there, and its checkpoint in its index.
type replicaSource struct {
	name, host, user, schemas string
	port                      uint32
	ssl                       config.SSL
	monitor                   console.MonitorStatus
	// monitorErr: the capture's state could not be read; why.
	monitorErr string
	checkpoint console.ReplicaCheckpoint
	// checkpointErr: the index could not be read; why.
	checkpointErr string
}

// The texts MySQL 8.0.26+ and MariaDB show for these states.
const (
	ioWaitingMySQL      = "Waiting for source to send event"
	ioWaitingMariaDB    = "Waiting for master to send event"
	ioConnectingMySQL   = "Connecting to source"
	ioConnectingMariaDB = "Connecting to master"
	sqlWaitingMySQL     = "Replica has read all relay log; waiting for more updates"
	sqlWaitingMariaDB   = "Slave has read all relay log; waiting for more updates"
)

// replicaConnectRetry is Connect_Retry: the first wait before capture
// connects again after a failure (it doubles from there, up to
// monitorBackoffCap).
func replicaConnectRetry() uint64 { return uint64(monitorBackoffBase / time.Second) }

// ioRunning is Replica_IO_Running for a capture state: Yes while it reads
// the source, Connecting while it is starting or waiting to retry, No when
// it is stopped or has given up.
func ioRunning(m console.MonitorStatus) string {
	switch m.State {
	case "running", "stalled", "lost_position":
		return "Yes"
	case "pending":
		return "Connecting"
	case "failed":
		if m.Retrying {
			return "Connecting"
		}
	}
	return "No"
}

// phaseText says a long startup step a starting capture is inside.
func phaseText(m console.MonitorStatus) string {
	var s string
	switch m.Phase {
	case "":
		return ""
	case "resume_cleanup":
		s = "removing the events a resumed capture would index twice"
	case "resume_cleanup_waiting":
		s = "waiting for a cleanup an earlier capture left running on the index server"
	default:
		s = m.Phase
	}
	if m.PhaseDetail != "" {
		s += " (" + m.PhaseDetail + ")"
	}
	return s
}

// errorTimestamp is Last_IO_Error_Timestamp: MySQL's YYMMDD HH:MM:SS, in this
// process's time zone as MySQL writes its server's.
func errorTimestamp(since string) string {
	t, err := time.Parse(time.RFC3339, since)
	if err != nil {
		return ""
	}
	return t.Local().Format("060102 15:04:05")
}

// sslEncrypts: a TLS mode that refuses an unencrypted connection.
func sslEncrypts(mode string) bool {
	switch mode {
	case "required", "verify-ca", "verify-identity":
		return true
	}
	return false
}

func yesNo(b bool) string {
	if b {
		return "Yes"
	}
	return "No"
}

// replicaValues is the row's value for every column key of every shape:
// string, uint64, float64 or nil (NULL).
func replicaValues(src replicaSource, mariadb bool) map[string]any {
	m, cp := src.monitor, src.checkpoint
	io := ioRunning(m)
	if src.monitorErr != "" {
		io = "No"
	}
	sqlRunning := io != "No"

	ioState := ""
	switch io {
	case "Yes":
		ioState = ioWaitingMySQL
		if mariadb {
			ioState = ioWaitingMariaDB
		}
	case "Connecting":
		ioState = ioConnectingMySQL
		if mariadb {
			ioState = ioConnectingMariaDB
		}
	}
	sqlState := ""
	if sqlRunning {
		sqlState = sqlWaitingMySQL
		if mariadb {
			sqlState = sqlWaitingMariaDB
		}
		switch {
		case m.State == "stalled" && m.LastError != "":
			sqlState = m.LastError
		case m.State == "pending" && phaseText(m) != "":
			sqlState = phaseText(m)
		}
	}

	// The capture's error, then why a part of the row could not be read.
	var errs []string
	errTime := ""
	if m.State == "failed" || m.State == "lost_position" {
		if m.LastError != "" {
			errs = append(errs, m.LastError)
			errTime = errorTimestamp(m.Since)
		}
	}
	if src.monitorErr != "" {
		errs = append(errs, "DBTrail cannot read this source's capture state: "+src.monitorErr)
	}
	if src.checkpointErr != "" {
		errs = append(errs, "DBTrail cannot read this source's index: "+src.checkpointErr)
	}
	errno, errText := uint64(0), strings.Join(errs, "; ")
	if errText != "" {
		errno = gomysql.ER_SLAVE_FATAL_ERROR
	}

	var behind any // NULL unless capture reads the source and the distance is known
	if io == "Yes" && cp.BehindKnown {
		behind = uint64(cp.Behind / time.Second)
	}
	gtid := cp.Mode == "gtid"
	gtidSet := ""
	if gtid {
		gtidSet = cp.GTIDSet
	}
	autoPos := uint64(0)
	if gtid {
		autoPos = 1
	}
	usingGTID := "No"
	if gtid {
		usingGTID = "Current_Pos"
	}
	uuid := cp.SourceIdentity
	if strings.HasPrefix(uuid, "server_id:") {
		uuid = "" // MariaDB's identity: its server has no UUID
	}

	return map[string]any{
		"Replica_IO_State":              ioState,
		"Source_Host":                   src.host,
		"Source_User":                   src.user,
		"Source_Port":                   uint64(src.port),
		"Connect_Retry":                 replicaConnectRetry(),
		"Source_Log_File":               cp.BinlogFile,
		"Read_Source_Log_Pos":           cp.BinlogPos,
		"Relay_Log_File":                "",
		"Relay_Log_Pos":                 uint64(0),
		"Relay_Source_Log_File":         cp.BinlogFile,
		"Replica_IO_Running":            io,
		"Replica_SQL_Running":           yesNo(sqlRunning),
		"Replicate_Do_DB":               src.schemas,
		"Replicate_Ignore_DB":           "",
		"Replicate_Do_Table":            "",
		"Replicate_Ignore_Table":        "",
		"Replicate_Wild_Do_Table":       "",
		"Replicate_Wild_Ignore_Table":   "",
		"Last_Errno":                    errno,
		"Last_Error":                    errText,
		"Skip_Counter":                  uint64(0),
		"Exec_Source_Log_Pos":           cp.BinlogPos,
		"Relay_Log_Space":               uint64(0),
		"Until_Condition":               "None",
		"Until_Log_File":                "",
		"Until_Log_Pos":                 uint64(0),
		"Source_SSL_Allowed":            yesNo(sslEncrypts(src.ssl.Mode)),
		"Source_SSL_CA_File":            src.ssl.CA,
		"Source_SSL_CA_Path":            "",
		"Source_SSL_Cert":               src.ssl.Cert,
		"Source_SSL_Cipher":             "",
		"Source_SSL_Key":                src.ssl.Key,
		"Seconds_Behind_Source":         behind,
		"Source_SSL_Verify_Server_Cert": yesNo(src.ssl.Mode == "verify-identity"),
		"Last_IO_Errno":                 errno,
		"Last_IO_Error":                 errText,
		"Last_SQL_Errno":                uint64(0),
		"Last_SQL_Error":                "",
		"Replicate_Ignore_Server_Ids":   "",
		"Source_Server_Id":              uint64(cp.SourceServerID),
		"Source_UUID":                   uuid,
		"Source_Info_File":              "",
		"SQL_Delay":                     uint64(0),
		"SQL_Remaining_Delay":           nil,
		"Replica_SQL_Running_State":     sqlState,
		"Source_Retry_Count":            uint64(0),
		"Source_Bind":                   "",
		"Last_IO_Error_Timestamp":       errTime,
		"Last_SQL_Error_Timestamp":      "",
		"Source_SSL_Crl":                "",
		"Source_SSL_Crlpath":            "",
		"Retrieved_Gtid_Set":            gtidSet,
		"Executed_Gtid_Set":             gtidSet,
		"Auto_Position":                 autoPos,
		"Replicate_Rewrite_DB":          "",
		"Channel_Name":                  src.name,
		"Source_TLS_Version":            "",
		"Source_public_key_path":        "",
		"Get_Source_public_key":         uint64(0),
		"Network_Namespace":             "",
		// MariaDB's own.
		"Using_Gtid":                     usingGTID,
		"Gtid_IO_Pos":                    gtidSet,
		"Replicate_Do_Domain_Ids":        "",
		"Replicate_Ignore_Domain_Ids":    "",
		"Parallel_Mode":                  "none",
		"Slave_DDL_Groups":               uint64(0),
		"Slave_Non_Transactional_Groups": uint64(0),
		"Slave_Transactional_Groups":     uint64(0),
		"Retried_transactions":           uint64(0),
		"Max_relay_log_size":             uint64(0),
		"Executed_log_entries":           uint64(0),
		"Slave_received_heartbeats":      uint64(0),
		"Slave_heartbeat_period":         streamrun.SourceHeartbeatPeriod.Seconds(),
		"Gtid_Slave_Pos":                 gtidSet,
	}
}

// replicaField is a column's definition as MySQL sends it: text as utf8mb4,
// numbers unsigned and binary; NOT NULL on every column, as MySQL marks them
// (Seconds_Behind_Source included, although it can be NULL).
func replicaField(c replicaColumn) *gomysql.Field {
	f := &gomysql.Field{Name: []byte(c.name), OrgName: []byte(c.name), Flag: gomysql.NOT_NULL_FLAG}
	switch c.kind {
	case replicaText:
		f.Type, f.Charset, f.ColumnLength = gomysql.MYSQL_TYPE_VAR_STRING, 255, 1024
	case replicaUint32:
		f.Type, f.Charset, f.ColumnLength = gomysql.MYSQL_TYPE_LONG, 63, 10
		f.Flag |= gomysql.UNSIGNED_FLAG | gomysql.BINARY_FLAG
	case replicaUint64:
		f.Type, f.Charset, f.ColumnLength = gomysql.MYSQL_TYPE_LONGLONG, 63, 20
		f.Flag |= gomysql.UNSIGNED_FLAG | gomysql.BINARY_FLAG
	case replicaDouble:
		f.Type, f.Charset, f.ColumnLength, f.Decimal = gomysql.MYSQL_TYPE_DOUBLE, 63, 22, 3
		f.Flag |= gomysql.BINARY_FLAG
	}
	return f
}

// replicaResultset is the answer for srcs, sorted by name, in shape.
func replicaResultset(shape replicaShape, srcs []replicaSource) (*gomysql.Resultset, error) {
	cols := shape.columns()
	rs := gomysql.NewResultset(len(cols))
	for i, c := range cols {
		rs.Fields[i] = replicaField(c)
	}
	sorted := append([]replicaSource{}, srcs...)
	sort.SliceStable(sorted, func(i, j int) bool {
		a, b := strings.ToLower(sorted[i].name), strings.ToLower(sorted[j].name)
		if a != b {
			return a < b
		}
		return sorted[i].name < sorted[j].name
	})
	for _, src := range sorted {
		vals := replicaValues(src, shape.mariadb())
		var row []byte
		for _, c := range cols {
			v, ok := vals[c.key]
			if !ok {
				// A column with no value would show an invented one: refused.
				return nil, fmt.Errorf("SHOW REPLICA STATUS: no value for column %s", c.name)
			}
			if v == nil {
				row = append(row, 0xfb)
				continue
			}
			b, err := gomysql.FormatTextValue(v)
			if err != nil {
				return nil, fmt.Errorf("SHOW REPLICA STATUS: column %s: %w", c.name, err)
			}
			row = append(row, gomysql.PutLengthEncodedString(b)...)
		}
		rs.RowDatas = append(rs.RowDatas, row)
	}
	return rs, nil
}

// parsePort reads a source port as the web interface lists it, 3306 when
// none is saved (the source DSN's default).
func parsePort(s string) uint32 {
	if s == "" {
		return 3306
	}
	n, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return 0
	}
	return uint32(n)
}
