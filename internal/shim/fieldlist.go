package shim

import (
	"fmt"

	"github.com/go-mysql-org/go-mysql/mysql"
)

// The two commands the port leaves to the client library's EmptyHandler,
// answered the same way it answers them, without its log line. The library
// writes one line at INFO through the standard log package for every one it
// receives, and the mysql client sends a COM_FIELD_LIST for every table of
// the schema each time it builds its name completion (on login and after
// each USE): with 167 tables that was 167 lines per USE, which buried the
// rest of the log (#3437). Here they are a Debug line.

// FieldListRefusal is the answer to COM_FIELD_LIST: the port does not list
// columns this way. The mysql client ignores the refusal (it only loses the
// column names from its completion).
func FieldListRefusal() error {
	return mysql.NewError(mysql.ER_UNKNOWN_ERROR, "COM_FIELD_LIST is not supported on this port")
}

// OtherCommandRefusal is the answer to a command the port does not serve
// (COM_STATISTICS, say), in the library's own words.
func OtherCommandRefusal(cmd byte) error {
	return mysql.NewError(mysql.ER_UNKNOWN_ERROR, fmt.Sprintf("command %d is not supported now", cmd))
}

// HandleFieldList answers COM_FIELD_LIST with FieldListRefusal.
func (h *Handler) HandleFieldList(table, _ string) ([]*mysql.Field, error) {
	h.logger.Debug("mysql port: COM_FIELD_LIST refused, the port does not list columns this way", "table", table)
	return nil, FieldListRefusal()
}

// HandleOtherCommand answers a command the port does not serve with
// OtherCommandRefusal.
func (h *Handler) HandleOtherCommand(cmd byte, _ []byte) error {
	h.logger.Debug("mysql port: command not supported", "command", cmd)
	return OtherCommandRefusal(cmd)
}
