package mongocapture

import (
	"bytes"
	"encoding/json"
	"maps"
	"reflect"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/fieldorder"
)

// Parts are the documents of one change of a transaction, in a collection sharded
// by more than its _id. An update that changes the shard key can move the document
// to another shard, and MongoDB does that as a delete in one shard and an insert in
// the other. It orders the changes of the two shards by how many the transaction
// made before in each, so they can come mixed: the insert first, or the delete
// after a later update.
type Parts struct{ Before, After Doc }

// Doc is a document as the index stores it and as MongoDB sent it. BSON is nil for
// one read back from the index, which does not keep the order of the fields.
type Doc struct {
	Row  map[string]any
	BSON bson.Raw
}

func parts(raw bson.Raw, ev *event.Event) *Parts {
	key, _ := raw.Lookup("documentKey").DocumentOK()
	// The key holds the shard key too, and the _id cannot change.
	if elems, _ := key.Elements(); ev.GTID == "" || len(elems) < 2 {
		return nil
	}
	p := &Parts{Before: Doc{Row: maps.Clone(ev.RowBefore)}, After: Doc{Row: ev.RowAfter}}
	delete(p.Before.Row, fieldorder.Key)
	p.Before.BSON, _ = raw.Lookup("fullDocumentBeforeChange").DocumentOK()
	p.After.BSON, _ = raw.Lookup("fullDocument").DocumentOK()
	return p
}

// Same tells whether two documents have the same fields and values.
func (d Doc) Same(e Doc) bool { return len(d.changed(e)) == 0 }

func (d Doc) changed(e Doc) []string {
	if d.BSON == nil || e.BSON == nil {
		return changedFields(d.Row, e.Row, sameStored)
	}
	return changedFields(d.Row, e.Row, reflect.DeepEqual)
}

// UpdateOf makes ev the update that goes from one document to another.
func UpdateOf(ev *event.Event, before, after Doc) {
	ev.EventType = event.EventUpdate
	ev.Changed = before.changed(after)
	ev.RowBefore, ev.RowAfter = onlyFields(before.Row, ev.Changed), after.Row
	keepOrder(before.BSON, ev.RowBefore)
}

// sameStored compares two values of a document when MySQL wrote one of them its
// own way: other spaces and order of fields, and 1000.0 for 1e3.
func sameStored(a, b any) bool {
	if reflect.DeepEqual(a, b) {
		return true
	}
	x, ok := a.(json.RawMessage)
	y, ok2 := b.(json.RawMessage)
	return ok && ok2 && sameJSON(decodeJSON(x), decodeJSON(y))
}

func decodeJSON(b json.RawMessage) (v any) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	if d.Decode(&v) != nil {
		return b
	}
	return v
}

func sameJSON(a, b any) bool {
	switch x := a.(type) {
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, v := range x {
			if w, ok := y[k]; !ok || !sameJSON(v, w) {
				return false
			}
		}
		return true
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !sameJSON(x[i], y[i]) {
				return false
			}
		}
		return true
	case json.Number:
		y, ok := b.(json.Number)
		if !ok || x == y {
			return ok
		}
		// A whole number is compared as written: a float would round it, and 3 is
		// not 3.0, which has another type.
		if !strings.ContainsAny(x.String(), ".eE") || !strings.ContainsAny(y.String(), ".eE") {
			return false
		}
		f, err := strconv.ParseFloat(x.String(), 64)
		g, err2 := strconv.ParseFloat(y.String(), 64)
		return err == nil && err2 == nil && f == g
	}
	return reflect.DeepEqual(a, b)
}
