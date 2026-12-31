package query

import (
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

// SourceFlavor is best-effort: a nil handle must map to "" (MySQL-family
// default at every caller) rather than panic — mirrors the nil guard contract
// of recovery.DialectForIndex, which now delegates here.
// OldestIndexedEvent shares the best-effort contract: a nil handle must map
// to (zero, false) — which degrades the baseline↔first-event gap check to its
// hedged unproven verdict — rather than panic.
func TestOldestIndexedEventNilDB(t *testing.T) {
	if s, ok := OldestIndexedEvent(nil); ok || s.BinlogFile != "" || s.StartPos != 0 {
		t.Errorf("OldestIndexedEvent(nil) = (%+v, %v), want (zero, false)", s, ok)
	}
}

func TestSourceFlavorNilDB(t *testing.T) {
	if got := SourceFlavor(nil); got != "" {
		t.Errorf("SourceFlavor(nil) = %q, want empty", got)
	}
}

func TestRefuseMongoDB(t *testing.T) {
	for flavor, refused := range map[string]bool{"mongodb": true, "mysql": false, "postgres": false} {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		mock.ExpectQuery("SELECT flavor FROM stream_state").WillReturnRows(sqlmock.NewRows([]string{"flavor"}).AddRow(flavor))
		if err := RefuseMongoDB(db, "verify"); (err != nil) != refused {
			t.Errorf("%s: %v", flavor, err)
		} else if refused && !strings.Contains(err.Error(), "verify does not support MongoDB yet") {
			t.Errorf("message: %v", err)
		}
		db.Close()
	}
	if err := RefuseMongoDB(nil, "verify"); err != nil {
		t.Errorf("no database: %v", err)
	}
}
