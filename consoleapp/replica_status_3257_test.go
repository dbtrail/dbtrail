package consoleapp

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/replicastmt"
)

// The columns of each answer, name and type, as real servers sent them
// (#3257; go-sql-driver's DatabaseTypeName, read on the test box):
// SHOW REPLICA STATUS from MySQL 8.0.46 and 8.4.13 (the same 60), SHOW SLAVE
// STATUS from 8.0.46, SHOW SLAVE 'x' STATUS and SHOW ALL SLAVES STATUS from
// MariaDB 10.11.20 and 11.4.14 (the same in both).
const (
	realReplicaColumns = `Replica_IO_State VARCHAR
Source_Host VARCHAR
Source_User VARCHAR
Source_Port UNSIGNED INT
Connect_Retry UNSIGNED INT
Source_Log_File VARCHAR
Read_Source_Log_Pos UNSIGNED BIGINT
Relay_Log_File VARCHAR
Relay_Log_Pos UNSIGNED BIGINT
Relay_Source_Log_File VARCHAR
Replica_IO_Running VARCHAR
Replica_SQL_Running VARCHAR
Replicate_Do_DB VARCHAR
Replicate_Ignore_DB VARCHAR
Replicate_Do_Table VARCHAR
Replicate_Ignore_Table VARCHAR
Replicate_Wild_Do_Table VARCHAR
Replicate_Wild_Ignore_Table VARCHAR
Last_Errno UNSIGNED INT
Last_Error VARCHAR
Skip_Counter UNSIGNED INT
Exec_Source_Log_Pos UNSIGNED BIGINT
Relay_Log_Space UNSIGNED BIGINT
Until_Condition VARCHAR
Until_Log_File VARCHAR
Until_Log_Pos UNSIGNED BIGINT
Source_SSL_Allowed VARCHAR
Source_SSL_CA_File VARCHAR
Source_SSL_CA_Path VARCHAR
Source_SSL_Cert VARCHAR
Source_SSL_Cipher VARCHAR
Source_SSL_Key VARCHAR
Seconds_Behind_Source UNSIGNED BIGINT
Source_SSL_Verify_Server_Cert VARCHAR
Last_IO_Errno UNSIGNED INT
Last_IO_Error VARCHAR
Last_SQL_Errno UNSIGNED INT
Last_SQL_Error VARCHAR
Replicate_Ignore_Server_Ids VARCHAR
Source_Server_Id UNSIGNED INT
Source_UUID VARCHAR
Source_Info_File VARCHAR
SQL_Delay UNSIGNED INT
SQL_Remaining_Delay UNSIGNED INT
Replica_SQL_Running_State VARCHAR
Source_Retry_Count UNSIGNED BIGINT
Source_Bind VARCHAR
Last_IO_Error_Timestamp VARCHAR
Last_SQL_Error_Timestamp VARCHAR
Source_SSL_Crl VARCHAR
Source_SSL_Crlpath VARCHAR
Retrieved_Gtid_Set VARCHAR
Executed_Gtid_Set VARCHAR
Auto_Position UNSIGNED INT
Replicate_Rewrite_DB VARCHAR
Channel_Name VARCHAR
Source_TLS_Version VARCHAR
Source_public_key_path VARCHAR
Get_Source_public_key UNSIGNED INT
Network_Namespace VARCHAR`

	realSlaveColumns = `Slave_IO_State VARCHAR
Master_Host VARCHAR
Master_User VARCHAR
Master_Port UNSIGNED INT
Connect_Retry UNSIGNED INT
Master_Log_File VARCHAR
Read_Master_Log_Pos UNSIGNED BIGINT
Relay_Log_File VARCHAR
Relay_Log_Pos UNSIGNED BIGINT
Relay_Master_Log_File VARCHAR
Slave_IO_Running VARCHAR
Slave_SQL_Running VARCHAR
Replicate_Do_DB VARCHAR
Replicate_Ignore_DB VARCHAR
Replicate_Do_Table VARCHAR
Replicate_Ignore_Table VARCHAR
Replicate_Wild_Do_Table VARCHAR
Replicate_Wild_Ignore_Table VARCHAR
Last_Errno UNSIGNED INT
Last_Error VARCHAR
Skip_Counter UNSIGNED INT
Exec_Master_Log_Pos UNSIGNED BIGINT
Relay_Log_Space UNSIGNED BIGINT
Until_Condition VARCHAR
Until_Log_File VARCHAR
Until_Log_Pos UNSIGNED BIGINT
Master_SSL_Allowed VARCHAR
Master_SSL_CA_File VARCHAR
Master_SSL_CA_Path VARCHAR
Master_SSL_Cert VARCHAR
Master_SSL_Cipher VARCHAR
Master_SSL_Key VARCHAR
Seconds_Behind_Master UNSIGNED BIGINT
Master_SSL_Verify_Server_Cert VARCHAR
Last_IO_Errno UNSIGNED INT
Last_IO_Error VARCHAR
Last_SQL_Errno UNSIGNED INT
Last_SQL_Error VARCHAR
Replicate_Ignore_Server_Ids VARCHAR
Master_Server_Id UNSIGNED INT
Master_UUID VARCHAR
Master_Info_File VARCHAR
SQL_Delay UNSIGNED INT
SQL_Remaining_Delay UNSIGNED INT
Slave_SQL_Running_State VARCHAR
Master_Retry_Count UNSIGNED BIGINT
Master_Bind VARCHAR
Last_IO_Error_Timestamp VARCHAR
Last_SQL_Error_Timestamp VARCHAR
Master_SSL_Crl VARCHAR
Master_SSL_Crlpath VARCHAR
Retrieved_Gtid_Set VARCHAR
Executed_Gtid_Set VARCHAR
Auto_Position UNSIGNED INT
Replicate_Rewrite_DB VARCHAR
Channel_Name VARCHAR
Master_TLS_Version VARCHAR
Master_public_key_path VARCHAR
Get_master_public_key UNSIGNED INT
Network_Namespace VARCHAR`

	realMariaDBColumns = `Slave_IO_State VARCHAR
Master_Host VARCHAR
Master_User VARCHAR
Master_Port UNSIGNED INT
Connect_Retry UNSIGNED INT
Master_Log_File VARCHAR
Read_Master_Log_Pos UNSIGNED BIGINT
Relay_Log_File VARCHAR
Relay_Log_Pos UNSIGNED BIGINT
Relay_Master_Log_File VARCHAR
Slave_IO_Running VARCHAR
Slave_SQL_Running VARCHAR
Replicate_Do_DB VARCHAR
Replicate_Ignore_DB VARCHAR
Replicate_Do_Table VARCHAR
Replicate_Ignore_Table VARCHAR
Replicate_Wild_Do_Table VARCHAR
Replicate_Wild_Ignore_Table VARCHAR
Last_Errno UNSIGNED INT
Last_Error VARCHAR
Skip_Counter UNSIGNED INT
Exec_Master_Log_Pos UNSIGNED BIGINT
Relay_Log_Space UNSIGNED BIGINT
Until_Condition VARCHAR
Until_Log_File VARCHAR
Until_Log_Pos UNSIGNED BIGINT
Master_SSL_Allowed VARCHAR
Master_SSL_CA_File VARCHAR
Master_SSL_CA_Path VARCHAR
Master_SSL_Cert VARCHAR
Master_SSL_Cipher VARCHAR
Master_SSL_Key VARCHAR
Seconds_Behind_Master UNSIGNED BIGINT
Master_SSL_Verify_Server_Cert VARCHAR
Last_IO_Errno UNSIGNED INT
Last_IO_Error VARCHAR
Last_SQL_Errno UNSIGNED INT
Last_SQL_Error VARCHAR
Replicate_Ignore_Server_Ids VARCHAR
Master_Server_Id UNSIGNED INT
Master_SSL_Crl VARCHAR
Master_SSL_Crlpath VARCHAR
Using_Gtid VARCHAR
Gtid_IO_Pos VARCHAR
Replicate_Do_Domain_Ids VARCHAR
Replicate_Ignore_Domain_Ids VARCHAR
Parallel_Mode VARCHAR
SQL_Delay UNSIGNED INT
SQL_Remaining_Delay UNSIGNED INT
Slave_SQL_Running_State VARCHAR
Slave_DDL_Groups UNSIGNED BIGINT
Slave_Non_Transactional_Groups UNSIGNED BIGINT
Slave_Transactional_Groups UNSIGNED BIGINT
Replicate_Rewrite_DB VARCHAR`

	realMariaDBAllHead = `Connection_name VARCHAR
Slave_SQL_State VARCHAR`
	realMariaDBAllTail = `Retried_transactions UNSIGNED INT
Max_relay_log_size UNSIGNED BIGINT
Executed_log_entries UNSIGNED INT
Slave_received_heartbeats UNSIGNED INT
Slave_heartbeat_period DOUBLE
Gtid_Slave_Pos VARCHAR`
)

// realShapeColumns is a shape's columns as the real server sent them.
func realShapeColumns(s replicaShape) string {
	switch s {
	case shapeSlave:
		return realSlaveColumns
	case shapeMariaDB:
		return realMariaDBColumns
	case shapeMariaDBAll:
		return realMariaDBAllHead + "\n" + realMariaDBColumns + "\n" + realMariaDBAllTail
	}
	return realReplicaColumns
}

func kindTypeName(k replicaKind) string {
	switch k {
	case replicaUint32:
		return "UNSIGNED INT"
	case replicaUint64:
		return "UNSIGNED BIGINT"
	case replicaDouble:
		return "DOUBLE"
	}
	return "VARCHAR"
}

func shapeColumnsText(s replicaShape) string {
	var lines []string
	for _, c := range s.columns() {
		lines = append(lines, c.name+" "+kindTypeName(c.kind))
	}
	return strings.Join(lines, "\n")
}

// TestReplicaShapesAreTheRealServers: each answer has the real server's
// columns, in its order, with its types.
func TestReplicaShapesAreTheRealServers(t *testing.T) {
	for _, s := range []replicaShape{shapeReplica, shapeSlave, shapeMariaDB, shapeMariaDBAll} {
		got, want := strings.Split(shapeColumnsText(s), "\n"), strings.Split(realShapeColumns(s), "\n")
		if len(got) != len(want) {
			t.Errorf("shape %d: %d columns, the real server sends %d", s, len(got), len(want))
		}
		for i := range min(len(got), len(want)) {
			if got[i] != want[i] {
				t.Errorf("shape %d column %d: %q, the real server sends %q", s, i+1, got[i], want[i])
			}
		}
	}
}

func TestReplicaShapeOf(t *testing.T) {
	for text, want := range map[string]replicaShape{
		"SHOW REPLICA STATUS":                  shapeReplica,
		"show replica status for channel 'x'":  shapeReplica,
		"SHOW SLAVE STATUS":                    shapeSlave,
		"SHOW SLAVE STATUS FOR CHANNEL 'x'":    shapeSlave,
		"SHOW SLAVE 'x' STATUS":                shapeMariaDB,
		"SHOW REPLICA 'x' STATUS":              shapeMariaDB,
		"SHOW ALL SLAVES STATUS":               shapeMariaDBAll,
		"/* c */ show\n all  replicas status;": shapeMariaDBAll,
	} {
		st, err := replicastmt.Parse(text)
		if err != nil {
			t.Fatalf("Parse(%q): %v", text, err)
		}
		if got := replicaShapeOf(st); got != want {
			t.Errorf("%q: shape %d, want %d", text, got, want)
		}
	}
}

// cell reads column name of row i of rs as text ("NULL" for NULL).
func cell(t *testing.T, rs *gomysql.Resultset, i int, name string) string {
	t.Helper()
	for j, f := range rs.Fields {
		if string(f.Name) != name {
			continue
		}
		vals, err := rs.RowDatas[i].Parse(rs.Fields, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		v := vals[j]
		switch v.Type {
		case gomysql.FieldValueTypeNull:
			return "NULL"
		case gomysql.FieldValueTypeString:
			return string(v.AsString())
		}
		return v.String()
	}
	t.Fatalf("no column %s", name)
	return ""
}

func showRows(t *testing.T, shape replicaShape, srcs ...replicaSource) *gomysql.Resultset {
	t.Helper()
	rs, err := replicaResultset(shape, srcs)
	if err != nil {
		t.Fatal(err)
	}
	return rs
}

// TestReplicaValuesByState: each capture state as MySQL shows a replica in
// the same situation; Seconds_Behind_Source NULL unless capture reads the
// source and the distance is known.
func TestReplicaValuesByState(t *testing.T) {
	cp := console.ReplicaCheckpoint{Saved: true, Mode: "position", BinlogFile: "binlog.000042", BinlogPos: 1234, Behind: 3 * time.Second, BehindKnown: true}
	since := time.Date(2026, 11, 29, 18, 18, 33, 0, time.UTC)
	for _, c := range []struct {
		name                         string
		mon                          console.MonitorStatus
		io, sql, ioState, behind     string
		errno                        string
		errHas, sqlStateHas, errTime string
	}{
		{name: "running", mon: console.MonitorStatus{State: "running"}, io: "Yes", sql: "Yes", ioState: ioWaitingMySQL, behind: "3", errno: "0", sqlStateHas: sqlWaitingMySQL},
		{name: "stopped", mon: console.MonitorStatus{State: "stopped"}, io: "No", sql: "No", ioState: "", behind: "NULL", errno: "0"},
		{name: "unknown state", mon: console.MonitorStatus{State: "weird"}, io: "No", sql: "No", ioState: "", behind: "NULL", errno: "0"},
		{name: "pending", mon: console.MonitorStatus{State: "pending", Phase: "resume_cleanup"}, io: "Connecting", sql: "Yes", ioState: ioConnectingMySQL, behind: "NULL", errno: "0", sqlStateHas: "removing the events"},
		{name: "failed, retrying", mon: console.MonitorStatus{State: "failed", Retrying: true, LastError: "dial tcp: connection refused", Since: since.Format(time.RFC3339)},
			io: "Connecting", sql: "Yes", ioState: ioConnectingMySQL, behind: "NULL", errno: "1593", errHas: "connection refused", errTime: since.Local().Format("060102 15:04:05"), sqlStateHas: sqlWaitingMySQL},
		{name: "failed, given up", mon: console.MonitorStatus{State: "failed", LastError: "gave up after 6h"}, io: "No", sql: "No", ioState: "", behind: "NULL", errno: "1593", errHas: "gave up"},
		{name: "lost position", mon: console.MonitorStatus{State: "lost_position", LastError: "events lost between a and b"}, io: "Yes", sql: "Yes", ioState: ioWaitingMySQL, behind: "3", errno: "1593", errHas: "events lost", sqlStateHas: sqlWaitingMySQL},
		{name: "stalled", mon: console.MonitorStatus{State: "stalled", LastError: "no progress for 5m0s"}, io: "Yes", sql: "Yes", ioState: ioWaitingMySQL, behind: "3", errno: "0", sqlStateHas: "no progress for 5m0s"},
	} {
		rs := showRows(t, shapeReplica, replicaSource{name: "shop", host: "db1", user: "dbtrail", port: 3306, monitor: c.mon, checkpoint: cp})
		for col, want := range map[string]string{
			"Replica_IO_Running": c.io, "Replica_SQL_Running": c.sql, "Replica_IO_State": c.ioState,
			"Seconds_Behind_Source": c.behind, "Last_IO_Errno": c.errno, "Last_Errno": c.errno,
			"Last_SQL_Errno": "0", "Last_SQL_Error": "", "Last_IO_Error_Timestamp": c.errTime,
		} {
			if got := cell(t, rs, 0, col); got != want {
				t.Errorf("%s: %s = %q, want %q", c.name, col, got, want)
			}
		}
		if got := cell(t, rs, 0, "Last_IO_Error"); !strings.Contains(got, c.errHas) || (c.errHas == "") != (got == "") {
			t.Errorf("%s: Last_IO_Error = %q, want it to say %q", c.name, got, c.errHas)
		}
		if got := cell(t, rs, 0, "Replica_SQL_Running_State"); !strings.Contains(got, c.sqlStateHas) || (c.sqlStateHas == "") != (got == "") {
			t.Errorf("%s: Replica_SQL_Running_State = %q, want %q", c.name, got, c.sqlStateHas)
		}
	}
}

// TestReplicaValuesOneRow: every column of one row, a GTID capture over TLS.
func TestReplicaValuesOneRow(t *testing.T) {
	src := replicaSource{
		name: "Shop", host: "db1.internal", user: "dbtrail", schemas: "shop,billing", port: 3307,
		ssl:     config.SSL{Mode: "verify-identity", CA: "/etc/ca.pem", Cert: "/etc/c.pem", Key: "/etc/k.pem"},
		monitor: console.MonitorStatus{State: "running"},
		checkpoint: console.ReplicaCheckpoint{Saved: true, Mode: "gtid", BinlogFile: "binlog.000007", BinlogPos: 99,
			GTIDSet: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-77", SourceIdentity: "3e11fa47-71ca-11e1-9e33-c80aa9429562",
			SourceServerID: 12, BehindKnown: true},
	}
	rs := showRows(t, shapeReplica, src)
	for col, want := range map[string]string{
		"Source_Host": "db1.internal", "Source_User": "dbtrail", "Source_Port": "3307", "Connect_Retry": "15",
		"Source_Log_File": "binlog.000007", "Read_Source_Log_Pos": "99", "Relay_Source_Log_File": "binlog.000007", "Exec_Source_Log_Pos": "99",
		"Relay_Log_File": "", "Relay_Log_Pos": "0", "Relay_Log_Space": "0", "Replicate_Do_DB": "shop,billing",
		"Until_Condition": "None", "Source_SSL_Allowed": "Yes", "Source_SSL_CA_File": "/etc/ca.pem", "Source_SSL_Cert": "/etc/c.pem",
		"Source_SSL_Key": "/etc/k.pem", "Source_SSL_Verify_Server_Cert": "Yes", "Seconds_Behind_Source": "0",
		"Source_Server_Id": "12", "Source_UUID": "3e11fa47-71ca-11e1-9e33-c80aa9429562", "SQL_Remaining_Delay": "NULL",
		"Retrieved_Gtid_Set": "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-77", "Executed_Gtid_Set": "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-77",
		"Auto_Position": "1", "Channel_Name": "Shop", "Source_Retry_Count": "0", "Source_Info_File": "",
	} {
		if got := cell(t, rs, 0, col); got != want {
			t.Errorf("%s = %q, want %q", col, got, want)
		}
	}
	// No column holds a password, under any spelling.
	for _, s := range []replicaShape{shapeReplica, shapeSlave, shapeMariaDB, shapeMariaDBAll} {
		for _, c := range s.columns() {
			if strings.Contains(strings.ToLower(c.name), "password") {
				t.Errorf("shape %d has a column %s", s, c.name)
			}
		}
	}
}

// TestReplicaValuesPositionModeAndMariaDB: position mode shows no GTID set;
// MariaDB's answers use MariaDB's words.
func TestReplicaValuesPositionModeAndMariaDB(t *testing.T) {
	src := replicaSource{name: "m1", monitor: console.MonitorStatus{State: "pending"},
		checkpoint: console.ReplicaCheckpoint{Saved: true, Mode: "position", GTIDSet: "0-1-5", SourceIdentity: "server_id:5", SourceServerID: 5}}
	rs := showRows(t, shapeReplica, src)
	for col, want := range map[string]string{"Retrieved_Gtid_Set": "", "Executed_Gtid_Set": "", "Auto_Position": "0", "Source_UUID": "", "Source_Server_Id": "5"} {
		if got := cell(t, rs, 0, col); got != want {
			t.Errorf("position mode: %s = %q, want %q", col, got, want)
		}
	}
	all := showRows(t, shapeMariaDBAll, src)
	for col, want := range map[string]string{
		"Connection_name": "m1", "Slave_IO_State": ioConnectingMariaDB, "Slave_SQL_State": sqlWaitingMariaDB,
		"Slave_SQL_Running_State": sqlWaitingMariaDB, "Using_Gtid": "No", "Parallel_Mode": "none", "Slave_heartbeat_period": "30",
	} {
		if got := cell(t, all, 0, col); got != want {
			t.Errorf("SHOW ALL SLAVES STATUS: %s = %q, want %q", col, got, want)
		}
	}
	src.checkpoint.Mode = "gtid"
	src.monitor.State = "running"
	one := showRows(t, shapeMariaDB, src)
	for col, want := range map[string]string{"Using_Gtid": "Current_Pos", "Gtid_IO_Pos": "0-1-5", "Slave_IO_State": ioWaitingMariaDB} {
		if got := cell(t, one, 0, col); got != want {
			t.Errorf("SHOW SLAVE 'm1' STATUS: %s = %q, want %q", col, got, want)
		}
	}
	if d := all.Fields[60]; string(d.Name) != "Slave_heartbeat_period" || d.Decimal != 3 {
		t.Errorf("Slave_heartbeat_period field = %s decimals %d, want MariaDB's 3", d.Name, d.Decimal)
	}
}

// TestReplicaSSLColumns: which TLS modes MySQL would show as SSL allowed and
// a verified server certificate.
func TestReplicaSSLColumns(t *testing.T) {
	for mode, want := range map[string][2]string{
		"": {"No", "No"}, "disabled": {"No", "No"}, "preferred": {"No", "No"},
		"required": {"Yes", "No"}, "verify-ca": {"Yes", "No"}, "verify-identity": {"Yes", "Yes"},
	} {
		rs := showRows(t, shapeSlave, replicaSource{name: "s", ssl: config.SSL{Mode: mode}})
		if a, v := cell(t, rs, 0, "Master_SSL_Allowed"), cell(t, rs, 0, "Master_SSL_Verify_Server_Cert"); a != want[0] || v != want[1] {
			t.Errorf("ssl_mode %q: allowed %q, verify %q; want %v", mode, a, v, want)
		}
	}
}

// TestReplicaRowErrors: a part of a row that cannot be read says why in that
// row, and the rest of the row is still there.
func TestReplicaRowErrors(t *testing.T) {
	rs := showRows(t, shapeReplica,
		replicaSource{name: "b", monitor: console.MonitorStatus{State: "running"}, checkpointErr: "dial tcp 10.0.0.9:3306: i/o timeout"},
		replicaSource{name: "a", host: "h", monitorErr: "the web interface answered 500"},
	)
	if cell(t, rs, 0, "Channel_Name") != "a" || cell(t, rs, 1, "Channel_Name") != "b" {
		t.Fatal("rows are not in name order")
	}
	if got := cell(t, rs, 0, "Last_IO_Error"); !strings.Contains(got, "capture state: the web interface answered 500") || cell(t, rs, 0, "Replica_IO_Running") != "No" || cell(t, rs, 0, "Source_Host") != "h" {
		t.Errorf("unread capture state: %q", got)
	}
	if got := cell(t, rs, 1, "Last_IO_Error"); !strings.Contains(got, "index: dial tcp") || cell(t, rs, 1, "Replica_IO_Running") != "Yes" || cell(t, rs, 1, "Last_IO_Errno") != "1593" {
		t.Errorf("unread index: %q", got)
	}
}

// TestReplicaRowsOrder: by name ignoring case, as MySQL lists its channels.
func TestReplicaRowsOrder(t *testing.T) {
	rs := showRows(t, shapeReplica, replicaSource{name: "beta"}, replicaSource{name: "Alpha"}, replicaSource{name: "alpha2"})
	var got []string
	for i := range rs.RowDatas {
		got = append(got, cell(t, rs, i, "Channel_Name"))
	}
	if strings.Join(got, ",") != "Alpha,alpha2,beta" {
		t.Errorf("order %v", got)
	}
	if rs := showRows(t, shapeReplica); len(rs.RowDatas) != 0 || len(rs.Fields) != 60 || rs.Fields[3].Type != gomysql.MYSQL_TYPE_LONG {
		t.Errorf("no source: %d rows, %d columns; want MySQL's empty set with its 60 typed columns", len(rs.RowDatas), len(rs.Fields))
	}
}

func parseShow(t *testing.T, text string) *replicastmt.Statement {
	t.Helper()
	st, err := replicastmt.Parse(text)
	if err != nil {
		t.Fatalf("Parse(%q): %v", text, err)
	}
	return st
}

func myErr(err error) (uint16, string) {
	var me *gomysql.MyError
	if errors.As(err, &me) {
		return me.Code, me.Message
	}
	return 0, fmt.Sprint(err)
}

// TestReplicaChannels: which sources a statement names (design 2.3).
func TestReplicaChannels(t *testing.T) {
	src := func(id, name, flavor string) apiServer {
		return apiServer{ID: id, Name: name, Kind: "registry", Flavor: flavor, HasSource: true}
	}
	servers := []apiServer{
		src("1", "shop", "mysql"), src("2", "Billing", "mariadb"), src("3", "pg1", "postgres"),
		{ID: "default", Name: "default", Kind: "ephemeral", HasSource: true, Flavor: "mysql"},
		{ID: "4", Name: "viewonly", Kind: "registry", Flavor: "mysql"},
	}
	names := func(ss []apiServer) string {
		var out []string
		for _, s := range ss {
			out = append(out, s.Name)
		}
		return strings.Join(out, ",")
	}
	for _, c := range []struct {
		text, want string
		code       uint16
		msgHas     string
	}{
		{text: "SHOW REPLICA STATUS", want: "shop,Billing"},
		{text: "SHOW REPLICA STATUS FOR CHANNEL ''", want: "shop,Billing"},
		{text: "SHOW ALL SLAVES STATUS", want: "shop,Billing"},
		{text: "SHOW REPLICA STATUS FOR CHANNEL 'SHOP'", want: "shop"},
		{text: "SHOW REPLICA STATUS FOR CHANNEL 'billing'", want: "Billing"},
		{text: "SHOW SLAVE 'Billing' STATUS", want: "Billing"},
		{text: "SHOW REPLICA STATUS FOR CHANNEL 'nope'", code: 3074, msgHas: "Replica channel 'nope' does not exist."},
		{text: "SHOW SLAVE 'nope' STATUS", code: 1617, msgHas: "There is no master connection 'nope'"},
		{text: "SHOW REPLICA STATUS FOR CHANNEL 'pg1'", code: 1235, msgHas: "PostgreSQL"},
		{text: "SHOW REPLICA STATUS FOR CHANNEL 'default'", code: 3074},
		{text: "SHOW REPLICA STATUS FOR CHANNEL 'viewonly'", code: 3074},
	} {
		got, err := replicaChannels(parseShow(t, c.text), servers)
		code, msg := myErr(err)
		if err != nil {
			t.Logf("%s -> ERROR %d: %s", c.text, code, msg)
		}
		if c.code != 0 {
			if code != c.code || !strings.Contains(msg, c.msgHas) {
				t.Errorf("%q: %d %q, want %d %q", c.text, code, msg, c.code, c.msgHas)
			}
			continue
		}
		if err != nil || names(got) != c.want {
			t.Errorf("%q: %s, %v; want %s", c.text, names(got), err, c.want)
		}
	}
	// Two names a channel cannot tell apart.
	_, err := replicaChannels(parseShow(t, "SHOW REPLICA STATUS FOR CHANNEL 'shop'"), append(servers, src("5", "Shop", "mysql")))
	code, msg := myErr(err)
	t.Logf("two sources shop and Shop -> ERROR %d: %s", code, msg)
	if code != 1235 || !strings.Contains(msg, "'shop' and 'Shop'") {
		t.Errorf("two sources named shop and Shop: %d %q", code, msg)
	}
	if got, err := replicaChannels(parseShow(t, "SHOW REPLICA STATUS"), nil); err != nil || len(got) != 0 {
		t.Errorf("no server: %v, %v; want none and no error", got, err)
	}
}

// stubMonitor is a console.MonitorController that reports states, and whose
// Start and Stop set them (counted), with the checks report given.
type stubMonitor struct {
	mu      sync.Mutex
	states  map[string]console.MonitorStatus
	report  *console.DoctorReport // nil: every check passes
	starts  map[string]int
	stops   map[string]int
	startIn time.Duration // how long Start takes
	// losses is each source's unacknowledged loss of events, as its index
	// would say it; lossErr, when set, is every such read's error.
	losses  map[string]console.ReplicaLoss
	lossErr error
	stopErr error         // what Stop answers, after it stopped
	stopIn  time.Duration // how long Stop takes
}

// loss stands in for the read of a source's index STOP makes first.
func (m *stubMonitor) loss(_ context.Context, id string) (console.ReplicaLoss, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lossErr != nil {
		return console.ReplicaLoss{}, m.lossErr
	}
	return m.losses[id], nil
}

func (m *stubMonitor) DeriveIndexDSN(string) (string, error) { return "", errors.New("stub") }
func (m *stubMonitor) Doctor(context.Context, console.ServerEntry) (*console.DoctorReport, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.report != nil {
		return m.report, nil
	}
	return &console.DoctorReport{Passed: 1, Checks: []console.DoctorCheck{{Name: "ok", Status: "pass"}}}, nil
}
func (m *stubMonitor) DoctorUnsaved(ctx context.Context, e console.ServerEntry) (*console.DoctorReport, error) {
	return m.Doctor(ctx, e)
}
func (m *stubMonitor) Start(_ context.Context, e console.ServerEntry) error {
	time.Sleep(m.startIn)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.starts == nil {
		m.starts = map[string]int{}
	}
	if m.states == nil {
		m.states = map[string]console.MonitorStatus{}
	}
	m.starts[e.ID]++
	m.states[e.ID] = console.MonitorStatus{State: "running"}
	return nil
}
func (m *stubMonitor) Stop(_ context.Context, id string) error {
	time.Sleep(m.stopIn)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stops == nil {
		m.stops = map[string]int{}
	}
	if m.states == nil {
		m.states = map[string]console.MonitorStatus{}
	}
	m.stops[id]++
	// As the supervisor: a job to stop is stopped and its loss of events
	// acknowledged; with none ("stopped") nothing is acknowledged.
	if st, ok := m.states[id]; ok && st.State != "stopped" {
		delete(m.losses, id)
	}
	m.states[id] = console.MonitorStatus{State: "stopped"}
	return m.stopErr
}
func (m *stubMonitor) RestartCapture(context.Context, string) error { return errors.New("stub") }
func (m *stubMonitor) DiscardNew(context.Context, console.ServerEntry) error {
	return errors.New("stub")
}
func (m *stubMonitor) Status(id string) console.MonitorStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	if st, ok := m.states[id]; ok {
		return st
	}
	return console.MonitorStatus{State: "stopped"}
}

func (m *stubMonitor) set(id string, st console.MonitorStatus) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.states == nil {
		m.states = map[string]console.MonitorStatus{}
	}
	m.states[id] = st
}

func (m *stubMonitor) counts(id string) (starts, stops int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.starts[id], m.stops[id]
}

// replicaConsole is a real web interface with a password login and the
// servers given, its capture states from mon; and the port, the router's
// way, with the console's login on it. It returns the port's address.
func replicaConsole(t *testing.T, password string, entries []console.ServerEntry, mon *stubMonitor, lazy bool) (string, *console.Registry, []console.ServerEntry) {
	t.Helper()
	return replicaConsoleCtrl(t, password, entries, mon, lazy, func(a *adminLogin) { a.readLoss = mon.loss })
}

// replicaConsoleCtrl is replicaConsole with any capture control, and a hook
// to change the port's console login before it serves.
func replicaConsoleCtrl(t *testing.T, password string, entries []console.ServerEntry, ctrl console.MonitorController, lazy bool, hook func(*adminLogin)) (string, *console.Registry, []console.ServerEntry) {
	t.Helper()
	dir := t.TempDir()
	authPath := dir + "/console-auth.yaml"
	if err := console.SetAuthPassword(authPath, "admin", password); err != nil {
		t.Fatal(err)
	}
	reg, err := console.LoadRegistry(dir + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var added []console.ServerEntry
	for _, e := range entries {
		a, err := reg.Add(e)
		if err != nil {
			t.Fatal(err)
		}
		added = append(added, a)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Registry: reg, AuthPath: authPath, MonitorCtrl: ctrl, LazyIndex: lazy})
	if err != nil {
		t.Fatal(err)
	}
	hl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = srv.Serve(ctx, hl) }()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	admin := newAdminLogin(srv, "http://"+hl.Addr().String())
	if hook != nil {
		hook(admin)
	}
	cfg := flashbackConfig{Admin: admin}
	done := make(chan error, 1)
	go func() { done <- serveFlashback(ctx, srv, ln, cfg) }()
	t.Cleanup(func() { cancel(); <-done })
	return ln.Addr().String(), reg, added
}

func openAdmin(t *testing.T, addr, password string) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", fmt.Sprintf("admin:%s@tcp(%s)/?tls=skip-verify&timeout=5s", password, addr))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	return db
}

// TestReplicaStatusEndToEnd (#3257): the console's real API, the real port
// and go-sql-driver (the driver orchestrator uses): the admin reads the
// sources by name, with MySQL's columns and types and a real NULL; a source
// whose index cannot be read keeps its row, with the reason.
func TestReplicaStatusEndToEnd(t *testing.T) {
	const pw = "Adm1n-pass;'x"
	mon := &stubMonitor{states: map[string]console.MonitorStatus{}}
	addr, _, added := replicaConsole(t, pw, []console.ServerEntry{
		{Name: "shop", DSN: "root:secret-idx@tcp(127.0.0.1:1)/idx_shop", SourceDSN: "dbtrail:Src-pass@tcp(db1:3307)/", Schemas: "shop", SSLMode: "required"},
		{Name: "Billing", DSN: "root:secret-idx@tcp(127.0.0.1:1)/idx_billing", SourceDSN: "dbtrail:Src-pass@tcp(db2:3306)/", Flavor: console.FlavorMariaDB},
		{Name: "viewonly", DSN: "root:secret-idx@tcp(127.0.0.1:1)/idx_view"},
	}, mon, true)
	mon.set(added[0].ID, console.MonitorStatus{State: "failed", Retrying: true, LastError: "the source refused the connection"})
	db := openAdmin(t, addr, pw)

	rows, err := db.Query("SHOW REPLICA STATUS")
	if err != nil {
		t.Fatal(err)
	}
	cts, _ := rows.ColumnTypes()
	var got []string
	for _, c := range cts {
		got = append(got, c.Name()+" "+c.DatabaseTypeName())
	}
	if strings.Join(got, "\n") != realReplicaColumns {
		t.Errorf("columns over the wire differ from MySQL's:\n%s", strings.Join(got, "\n"))
	}
	type row struct {
		channel, host, io, sqlRun, lastIOError, doDB, sslAllowed string
		port                                                     uint32
		behind                                                   sql.NullInt64
	}
	var out []row
	for rows.Next() {
		vals := make([]any, len(cts))
		var r row
		for i := range vals {
			vals[i] = new(sql.RawBytes)
		}
		named := map[string]any{"Channel_Name": &r.channel, "Source_Host": &r.host, "Replica_IO_Running": &r.io, "Replica_SQL_Running": &r.sqlRun,
			"Last_IO_Error": &r.lastIOError, "Replicate_Do_DB": &r.doDB, "Source_SSL_Allowed": &r.sslAllowed, "Source_Port": &r.port, "Seconds_Behind_Source": &r.behind}
		for i, c := range cts {
			if p, ok := named[c.Name()]; ok {
				vals[i] = p
			}
		}
		if err := rows.Scan(vals...); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	rows.Close()
	if len(out) != 2 || out[0].channel != "Billing" || out[1].channel != "shop" {
		t.Fatalf("rows %+v; want Billing and shop, and not the server with no source", out)
	}
	shop := out[1]
	if shop.host != "db1" || shop.port != 3307 || shop.io != "Connecting" || shop.sqlRun != "Yes" || shop.behind.Valid || shop.doDB != "shop" || shop.sslAllowed != "Yes" {
		t.Errorf("shop's row: %+v", shop)
	}
	t.Logf("shop's Last_IO_Error over the wire: %s", shop.lastIOError)
	if !strings.Contains(shop.lastIOError, "the source refused the connection") || !strings.Contains(shop.lastIOError, "cannot read this source's index") {
		t.Errorf("shop's Last_IO_Error = %q; want the capture's error and why the index was not read", shop.lastIOError)
	}
	for _, r := range out {
		if strings.Contains(r.lastIOError, "secret-idx") || strings.Contains(r.lastIOError, "Src-pass") {
			t.Errorf("a row repeats a password: %q", r.lastIOError)
		}
	}
	if out[0].io != "No" || out[0].port != 3306 {
		t.Errorf("Billing's row: %+v", out[0])
	}

	var me *drivermysql.MySQLError
	if _, err := db.Exec("SHOW REPLICA STATUS FOR CHANNEL 'nope'"); !errors.As(err, &me) || me.Number != 3074 {
		t.Errorf("an unknown channel: %v, want 3074", err)
	}
	var level, msg string
	var code int
	if err := db.QueryRow("SHOW WARNINGS").Scan(&level, &code, &msg); err != nil || code != 3074 {
		t.Errorf("SHOW WARNINGS after it: %v %d %q", err, code, msg)
	}
	if _, err := db.Exec("RESET REPLICA"); !errors.As(err, &me) || me.Number != 1235 {
		t.Errorf("RESET REPLICA: %v, want 1235 (not yet)", err)
	}
	for q, n := range map[string]int{"SHOW SLAVE STATUS FOR CHANNEL 'SHOP'": 60, "SHOW SLAVE 'billing' STATUS": 54, "SHOW ALL SLAVES STATUS": 62} {
		rows, err := db.Query(q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		cols, _ := rows.Columns()
		k := 0
		for rows.Next() {
			k++
		}
		rows.Close()
		if len(cols) != n || k == 0 {
			t.Errorf("%s: %d columns, %d rows; want %d columns", q, len(cols), k, n)
		}
	}
}

// TestReplicaStatusPostgreSQL: an installation of PostgreSQL sources lists
// none, and names its sources as channels only to say what they are.
func TestReplicaStatusPostgreSQL(t *testing.T) {
	const pw = "Adm1n-pass"
	addr, _, _ := replicaConsole(t, pw, []console.ServerEntry{
		{Name: "pg1", DSN: "root:secret-idx@tcp(127.0.0.1:1)/idx_pg", SourceDSN: "postgres://u:p@pg:5432/app", Flavor: console.FlavorPostgres},
	}, &stubMonitor{}, true)
	db := openAdmin(t, addr, pw)
	rows, err := db.Query("SHOW REPLICA STATUS")
	if err != nil {
		t.Fatal(err)
	}
	cols, _ := rows.Columns()
	n := 0
	for rows.Next() {
		n++
	}
	rows.Close()
	if n != 0 || len(cols) != 60 {
		t.Errorf("PostgreSQL sources only: %d rows, %d columns; want MySQL's empty set", n, len(cols))
	}
	var me *drivermysql.MySQLError
	if _, err := db.Exec("SHOW REPLICA STATUS FOR CHANNEL 'PG1'"); !errors.As(err, &me) || me.Number != 1235 || !strings.Contains(me.Message, "PostgreSQL") {
		t.Errorf("a PostgreSQL channel: %v, want 1235", err)
	}
}

// TestReplicaStatusAPIErrors: what the web interface answers, as the client
// reads it.
func TestReplicaStatusAPIErrors(t *testing.T) {
	var status int
	var mu sync.Mutex
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		st := status
		mu.Unlock()
		if c, _ := r.Cookie(consoleSessionCookie); c == nil || c.Value != "sess-1" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/servers":
			if st != 0 {
				w.WriteHeader(st)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "the index server is gone"})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"servers": []map[string]any{{"id": "a1", "name": "shop", "kind": "registry", "flavor": "mysql", "has_source": true}}})
		default:
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "this web interface is read-only"})
		}
	}))
	defer ts.Close()
	srv, _ := adminConsole(t, "admin", "Adm1n-pass", "")
	a := newAdminLogin(srv, ts.URL)
	sess := &adminSession{user: "admin", cookie: &http.Cookie{Name: consoleSessionCookie, Value: "sess-1"}}
	st := parseShow(t, "SHOW REPLICA STATUS")

	set := func(s int) { mu.Lock(); status = s; mu.Unlock() }
	for _, c := range []struct {
		status int
		code   uint16
		has    string
		sess   *adminSession
	}{
		{status: http.StatusInternalServerError, code: 1593, has: "answered 500: the index server is gone", sess: sess},
		{status: http.StatusForbidden, code: 1227, has: "the index server is gone", sess: sess},
		{status: 0, code: 1593, has: "session has ended", sess: &adminSession{cookie: &http.Cookie{Name: consoleSessionCookie, Value: "old"}}},
	} {
		set(c.status)
		_, err := a.showReplicaStatus(c.sess, st)
		code, msg := myErr(err)
		t.Logf("web interface status %d -> ERROR %d: %s", c.status, code, msg)
		if code != c.code || !strings.Contains(msg, c.has) {
			t.Errorf("status %d: %d %q, want %d %q", c.status, code, msg, c.code, c.has)
		}
	}
	// The capture's state refused for one server: its row says so.
	set(0)
	replicaFollowWait = 0
	defer func() { replicaFollowWait = console.DefaultFollowInterval + time.Second }()
	res, err := a.showReplicaStatus(sess, st)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("a refused capture state -> Last_IO_Error: %s", cell(t, res.Resultset, 0, "Last_IO_Error"))
	if got := cell(t, res.Resultset, 0, "Last_IO_Error"); !strings.Contains(got, "capture state") || !strings.Contains(got, "read-only") {
		t.Errorf("a refused capture state: Last_IO_Error = %q", got)
	}
	// Nobody answers.
	dead := newAdminLogin(srv, "http://127.0.0.1:1")
	code, msg := myErr(func() error { _, err := dead.showReplicaStatus(sess, st); return err }())
	t.Logf("no web interface -> ERROR %d: %s", code, msg)
	if code != 1593 || !strings.Contains(msg, "does not answer at http://127.0.0.1:1") {
		t.Errorf("no web interface: %d %q", code, msg)
	}
}
