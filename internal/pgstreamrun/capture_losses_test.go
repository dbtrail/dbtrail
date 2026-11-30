package pgstreamrun

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
)

// extendResetLoss on a capture_losses this account may not write: the
// stretch is marked in stream_state instead, and when that fails too the run
// fails.
func TestExtendResetLoss_unwritableTableMarksOrFails(t *testing.T) {
	denied := &mysql.MySQLError{Number: 1142, Message: "UPDATE command denied to user 'cap'@'%' for table 'capture_losses'"}
	for _, c := range []struct {
		name    string
		markErr error
	}{{"marked", nil}, {"the mark fails too", &mysql.MySQLError{Number: 1142, Message: "UPDATE command denied to user 'cap'@'%' for table 'stream_state'"}}} {
		t.Run(c.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.ExpectExec(`UPDATE capture_losses cl`).WillReturnError(denied)
			mock.ExpectQuery(`SELECT LEAST\(COALESCE\(last_event_time`).WillReturnRows(sqlmock.NewRows([]string{"f"}).AddRow(nil))
			m := mock.ExpectExec(`UPDATE stream_state SET\s+loss_record_incomplete_from`)
			if c.markErr != nil {
				m.WillReturnError(c.markErr)
			} else {
				m.WillReturnResult(sqlmock.NewResult(0, 1))
			}
			err = extendResetLoss(context.Background(), db, true)
			if c.markErr == nil && err != nil {
				t.Fatalf("extendResetLoss = %v, want the stretch marked and the run going on", err)
			}
			if c.markErr != nil && !errors.Is(err, c.markErr) {
				t.Fatalf("extendResetLoss = %v, want the mark's failure", err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Errorf("expectations: %v", err)
			}
		})
	}
}

// A lost slot on a capture_losses this account may not write: the register
// is stamped and stream_state is marked, so readers refuse its window.
func TestPersistSlotLostPG_unwritableTableMarks(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectQuery(`SELECT LEAST\(COALESCE\(last_event_time`).WillReturnRows(sqlmock.NewRows([]string{"f"}).AddRow(nil))
	mock.ExpectExec(`INSERT INTO capture_losses`).WillReturnError(&mysql.MySQLError{Number: 1142, Message: "INSERT command denied to user 'cap'@'%' for table 'capture_losses'"})
	mock.ExpectExec(`INSERT INTO stream_state`).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE stream_state SET\s+loss_record_incomplete_from`).WillReturnResult(sqlmock.NewResult(0, 1))
	persistSlotLostPG(db, 7, "slot lost", slog.New(slog.DiscardHandler))
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("the lost slot must be stamped and marked: %v", err)
	}
}
