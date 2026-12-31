package mongocapture

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/fieldorder"
)

// Why a change was read and not indexed. Stored in stream_state.capture_skips
// and shown by status, so renaming one splits its history.
const (
	// SkipNoImages: an update, a replace or a delete came without the document
	// before or after it. The collection does not have
	// changeStreamPreAndPostImages on, or MongoDB already removed the images.
	SkipNoImages = "document_images_unavailable"
	// SkipNotStorable: MySQL's JSON type refuses the document. It nests more
	// than 100 levels, has a field name over 65,535 bytes, or is larger than
	// the index's max_allowed_packet.
	SkipNotStorable = "document_not_storable"
	// SkipLongName: the collection's name is longer than the index's column.
	SkipLongName = "collection_name_too_long"
)

// maxNameLen is what binlog_events.schema_name and table_name hold. MongoDB
// allows a namespace of 255 bytes.
const maxNameLen = 64

// Skip is one change that was read and left out.
type Skip struct {
	Reason, Schema, Table string
	Position              uint64
}

// Change is what one change-stream event becomes. At most one field is set;
// none is for an event that says nothing the index records.
type Change struct {
	Event      *event.Event
	Skip       *Skip
	Invalidate bool // the stream ended here and has to be opened again
	// Txn names the multi-document transaction of the change, "" outside one.
	Txn  string
	Pos  uint64
	Size int // bytes of JSON the event's documents take

	// Parts holds the documents of a change that can be part of a move between
	// shards, nil for any other.
	Parts *Parts
}

// clusterPosition is a cluster time as one number that orders as it does.
func clusterPosition(t, i uint32) uint64 { return uint64(t)<<32 | uint64(i) }

// PositionText is a position as mongosh writes it.
func PositionText(pos uint64) string {
	return fmt.Sprintf("Timestamp(%d, %d)", uint32(pos>>32), uint32(pos))
}

// Decode turns one whole change event (its fragments already joined) into a
// Change. filters decides which collections are in scope.
func Decode(raw bson.Raw, filters *event.Filters) (Change, error) {
	op, ok := raw.Lookup("operationType").StringValueOK()
	if !ok {
		return Change{}, errors.New("a change event without operationType")
	}
	if op == "invalidate" {
		return Change{Invalidate: true}, nil
	}
	db, _ := raw.Lookup("ns", "db").StringValueOK()
	coll, _ := raw.Lookup("ns", "coll").StringValueOK()
	t, i, ok := raw.Lookup("clusterTime").TimestampOK()
	if !ok {
		return Change{}, fmt.Errorf("a %s event without clusterTime", op)
	}
	pos := clusterPosition(t, i)
	ev := &event.Event{
		BinlogFile: PositionText(pos),
		StartPos:   pos,
		EndPos:     pos,
		// The cluster time and not wallTime: it never goes back from one
		// change to the next, which reading a moment in time relies on.
		Timestamp: time.Unix(int64(t), 0).UTC(),
		Schema:    db,
		Table:     coll,
		GTID:      txnName(raw),
	}
	if ms, ok := raw.Lookup("wallTime").DateTimeOK(); ok && ms > 0 {
		ev.CommitTsUS = uint64(ms) * 1000
	}
	out := Change{Txn: ev.GTID, Pos: pos}

	switch op {
	case "drop", "rename":
		return decodeDDL(raw, op, ev, filters)
	case "insert":
		ev.EventType = event.EventInsert
	case "update", "replace":
		ev.EventType = event.EventUpdate
	case "delete":
		ev.EventType = event.EventDelete
	default:
		// create, createIndexes, modify, dropDatabase (each collection's drop
		// came before it) and the sharding events carry no document.
		return Change{}, nil
	}
	if !inScope(filters, db, coll) {
		return Change{}, nil
	}
	skip := func(reason string) (Change, error) {
		out.Skip = &Skip{Reason: reason, Schema: db, Table: coll, Position: pos}
		return out, nil
	}
	if utf8.RuneCountInString(coll) > maxNameLen {
		return skip(SkipLongName)
	}

	var err error
	if ev.PKValues, err = PKValue(raw.Lookup("documentKey", "_id")); err != nil {
		return Change{}, fmt.Errorf("the _id of a change in %s.%s: %w", db, coll, err)
	}
	image := func(field string) (map[string]any, bool, error) {
		doc, ok := raw.Lookup(field).DocumentOK()
		if !ok {
			return nil, false, nil // null: MongoDB does not have it
		}
		row, size, err := Row(doc)
		out.Size += size
		return row, true, err
	}
	docBefore, _ := raw.Lookup("fullDocumentBeforeChange").DocumentOK()
	hasBefore, hasAfter := true, true
	if ev.EventType != event.EventInsert {
		ev.RowBefore, hasBefore, err = image("fullDocumentBeforeChange")
	}
	if err == nil && ev.EventType == event.EventDelete && hasBefore {
		out.Size += keepOrder(docBefore, ev.RowBefore)
	}
	if err == nil && ev.EventType != event.EventDelete {
		ev.RowAfter, hasAfter, err = image("fullDocument")
	}
	switch {
	case errors.Is(err, errNotStorable):
		return skip(SkipNotStorable)
	case err != nil:
		return Change{}, fmt.Errorf("a document of %s.%s at %s: %w", db, coll, PositionText(pos), err)
	case !hasBefore || !hasAfter:
		return skip(SkipNoImages)
	}
	out.Parts = parts(raw, ev)
	if ev.EventType == event.EventUpdate {
		ev.Changed = changedFields(ev.RowBefore, ev.RowAfter, reflect.DeepEqual)
		ev.RowBefore = onlyFields(ev.RowBefore, ev.Changed)
		out.Size += keepOrder(docBefore, ev.RowBefore)
	}
	out.Event = ev
	return out, nil
}

// changedFields names the top-level fields an update added, removed or changed.
// event.ChangedColumns looks only at the fields of the document before, as a
// table's rows have the same columns, and would miss an added one; and it gives
// none for a value that reads as PostgreSQL's mark of a column not captured, which
// a document can hold.
func changedFields(before, after map[string]any, same func(a, b any) bool) []string {
	changed := []string{}
	for k, v := range before {
		if w, ok := after[k]; !ok || !same(v, w) {
			changed = append(changed, k)
		}
	}
	for k := range after {
		if _, ok := before[k]; !ok {
			changed = append(changed, k)
		}
	}
	sort.Strings(changed)
	return changed
}

// onlyFields is what the index keeps of the document before an update: the fields
// it changed. The others are in the document after, and query.CompleteBefore puts
// them back. The _id, which no update changes, is never kept, and that it is
// missing says that the rest is.
func onlyFields(before map[string]any, changed []string) map[string]any {
	out := make(map[string]any, len(changed))
	for _, k := range changed {
		if v, ok := before[k]; ok {
			out[k] = v
		}
	}
	return out
}

// keepOrder adds to row, the document before a change or some fields of it, the
// order of its fields, which MySQL's JSON does not keep (#3945). It returns the
// bytes added.
func keepOrder(doc bson.Raw, row map[string]any) int {
	elems, _ := doc.Elements()
	fields, values := make([]string, 0, len(row)), make(map[string]json.RawMessage, len(row))
	for _, e := range elems {
		if v, ok := row[e.Key()].(json.RawMessage); ok {
			fields = append(fields, e.Key())
			values[e.Key()] = v
		}
	}
	order := fieldorder.Of(fields, values)
	if order == "" {
		return 0
	}
	row[fieldorder.Key] = order
	return len(fieldorder.Key) + len(order) + 6
}

func decodeDDL(raw bson.Raw, op string, ev *event.Event, filters *event.Filters) (Change, error) {
	ev.EventType = event.EventDDL
	from := event.DDLTable{Schema: ev.Schema, Table: ev.Table}
	if op == "drop" {
		if !inScope(filters, from.Schema, from.Table) || utf8.RuneCountInString(from.Table) > maxNameLen {
			return Change{}, nil
		}
		ev.DDLType = event.DDLDropTable
		ev.DDLQuery = "db.getSiblingDB(" + quote(from.Schema) + ").getCollection(" + quote(from.Table) + ").drop()"
		return Change{Event: ev}, nil
	}
	to := event.DDLTable{}
	to.Schema, _ = raw.Lookup("to", "db").StringValueOK()
	to.Table, _ = raw.Lookup("to", "coll").StringValueOK()
	for _, n := range []event.DDLTable{from, to} {
		if inScope(filters, n.Schema, n.Table) && utf8.RuneCountInString(n.Table) <= maxNameLen {
			ev.DDLTables = append(ev.DDLTables, n)
		}
	}
	if len(ev.DDLTables) == 0 {
		return Change{}, nil
	}
	ev.Schema, ev.Table = ev.DDLTables[0].Schema, ev.DDLTables[0].Table
	ev.DDLType = event.DDLRenameTable
	ev.DDLQuery = "db.adminCommand({renameCollection: " + quote(from.Schema+"."+from.Table) + ", to: " + quote(to.Schema+"."+to.Table) + "})"
	return Change{Event: ev}, nil
}

func quote(s string) string { return strconv.Quote(s) }

// inScope reports whether a collection is captured: MongoDB's own are not.
func inScope(f *event.Filters, db, coll string) bool {
	switch db {
	case "", "admin", "config", "local":
		return false
	}
	if coll == "" || strings.HasPrefix(coll, "system.") {
		return false
	}
	return f == nil || f.Matches(db, coll)
}

// txnName is a multi-document transaction's session and number, so its changes
// can be asked for together (query --gtid).
func txnName(raw bson.Raw) string {
	n, ok := raw.Lookup("txnNumber").AsInt64OK()
	if !ok {
		return ""
	}
	_, id, ok := raw.Lookup("lsid", "id").BinaryOK()
	if !ok {
		return ""
	}
	return hex.EncodeToString(id) + ":" + strconv.FormatInt(n, 10)
}
