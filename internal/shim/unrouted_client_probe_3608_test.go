package shim

import (
	"errors"
	"testing"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/go-mysql-org/go-mysql/mysql"
)

// countingNotingFreeSQL counts each statement as the status log does and
// keeps what the port says answered it.
type countingNotingFreeSQL struct {
	*countingFreeSQL
	noted []string
}

func (n *countingNotingFreeSQL) NoteRoute(side string) { n.noted = append(n.noted, side) }

// #3608: where the copy answers alone, the mysql client's own "select $$"
// probe (#2565) is counted as answered, not as an error, as it already was
// on the branch that forwards to MySQL. The client still gets the error and
// the statement is still noted as refused: only the error count changes. The
// match is clientProbe's, byte for byte and by error code, so anything else
// that fails is still an error.
func TestFreeSQL_unroutedClientProbeIsNotAnError(t *testing.T) {
	parse := &sqlsandbox.RefusedError{Reason: `syntax error: unterminated dollar-quoted string at or near "$$"`}
	engine := &sqlsandbox.QueryError{Message: "Binder Error: something else"}
	for _, tc := range []struct {
		name, stmt string
		err        error
		wantCode   uint16
		wantFailed bool
	}{
		{"the probe", "select $$", parse, mysql.ER_PARSE_ERROR, false},
		{"upper case: typed by a person", "SELECT $$", parse, mysql.ER_PARSE_ERROR, true},
		{"a trailing blank", "select $$ ", parse, mysql.ER_PARSE_ERROR, true},
		{"a leading blank", " select $$", parse, mysql.ER_PARSE_ERROR, true},
		{"a semicolon", "select $$;", parse, mysql.ER_PARSE_ERROR, true},
		{"a newline", "select $$\n", parse, mysql.ER_PARSE_ERROR, true},
		{"another statement with a parse error", "select $", parse, mysql.ER_PARSE_ERROR, true},
		{"a person's typo", "selec 1", parse, mysql.ER_PARSE_ERROR, true},
		{"the probe's text, another error", "select $$", engine, mysql.ER_UNKNOWN_ERROR, true},
		// The copy hint is taken out before the copy runs the statement, so
		// this reaches it as the probe's exact text and is counted as one.
		// Kept on purpose: the client still gets its error.
		{"the probe's text behind the copy hint", "select /*+ DBTRAIL_COPY */ $$", parse, mysql.ER_PARSE_ERROR, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &countingNotingFreeSQL{countingFreeSQL: &countingFreeSQL{fakeFreeSQL: &fakeFreeSQL{err: tc.err}}}
			h := NewHandler(nil, nil)
			h.BindFreeSQL(f)
			h.BindConn(&warningsConn{})
			_, err := h.HandleQuery(tc.stmt)
			var me *mysql.MyError
			if !errors.As(err, &me) || me.Code != tc.wantCode {
				t.Fatalf("the client got %v, want error %d", err, tc.wantCode)
			}
			if f.calls != 1 {
				t.Fatalf("the copy ran %d statements, want 1", f.calls)
			}
			if len(f.refused) != 1 || f.refused[0] != tc.wantFailed {
				t.Errorf("counted %v, want one statement with failed=%v", f.refused, tc.wantFailed)
			}
			if len(f.noted) != 1 || f.noted[0] != string(RouteRefused) {
				t.Errorf("noted %v, want [%s]", f.noted, RouteRefused)
			}
		})
	}
}
