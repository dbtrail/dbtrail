package shim

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

type deletedRowsFreeSQL struct{ *fakeFreeSQL }

func (deletedRowsFreeSQL) NamesDeletedRows(statement string) bool {
	return strings.Contains(statement, "_since(")
}

// On a routed connection a statement that reads deleted rows is the copy's
// alone: answered by it or refused with its reason, never sent to MySQL,
// which would answer with a syntax error (#3935).
func TestDeletedRows_routedConnection_3935(t *testing.T) {
	const stmt = "SELECT count(*) FROM shop.orders_since('2026-01-01')"
	r := &fakeRouter{toCopy: false, reason: "cheap"}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
	rig.h.BindFreeSQL(deletedRowsFreeSQL{f})
	res, err := rig.h.HandleQuery(stmt)
	if err != nil || firstCell(t, res) != "copy" {
		t.Fatalf("%v, %v", res, err)
	}
	if want := []string{"answered:copy/deleted_rows", "observe:copy/deleted_rows"}; !reflect.DeepEqual(rig.told, want) {
		t.Errorf("told %q, want %q", rig.told, want)
	}
	rig.told, f.err = nil, errors.New("there are none saved here")
	if _, err := rig.h.HandleQuery(stmt); err == nil || !strings.Contains(err.Error(), "none saved here") {
		t.Fatalf("error %v, want the copy's reason", err)
	}
	if want := []string{"observe:refused/deleted_rows"}; !reflect.DeepEqual(rig.told, want) {
		t.Errorf("told %q, want %q", rig.told, want)
	}
	if len(r.explained) != 0 || len(r.forwarded) != 0 {
		t.Errorf("MySQL was asked: EXPLAIN %q, forwarded %q", r.explained, r.forwarded)
	}

	// A connection that sends nothing to the copy says which rows.
	rig = newHintRig(t, &fakeRouter{}, f, RouterConfig{})
	rig.h.BindFreeSQL(deletedRowsFreeSQL{f})
	if _, err := rig.h.HandleQuery(stmt); err == nil || !strings.Contains(err.Error(), "reads the rows deleted since a moment") || strings.Contains(err.Error(), "DBTRAIL_COPY") {
		t.Fatalf("error %v", err)
	}
}
