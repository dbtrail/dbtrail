package mongostreamrun

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/mongocapture"
)

// moves puts together the changes of documents that move between shards
// (mongocapture.Parts). The index gets, for each document, changes that follow
// one from the other: a move that comes mixed is written as an update.
type moves struct {
	docs map[docKey]*docState
	old  []docKey // in the order they came, to forget the oldest
	size int
	// Until then a document that is not in docs may have been forgotten, or been
	// read by an earlier run, and the index is asked.
	ask   time.Time
	fixes []fix
}

const (
	// maxMoves is about how many bytes of documents are remembered.
	maxMoves = 64 << 20
	// moveWait is how far apart the changes of one transaction can come: a shard
	// can take its time to commit its part, as when it changes primary.
	moveWait = 10 * time.Minute
)

type docKey struct{ txn, schema, table, pk string }

// docState is what a transaction did so far to one document.
type docState struct {
	// inserted is the document of the first change, when that one was written as
	// an insert. If the document had already existed, its change is still to come.
	inserted *mongocapture.Doc
	// live are the versions that exist, in one shard or another. The last one
	// written is what the index has.
	live []version
	last int // in live, -1 for none
	size int
}

type version struct {
	mongocapture.Doc
	// before: it follows from the document as it was before the transaction, and
	// the index already has what came after it.
	before bool
}

// join decides what the index gets for a change, and may rewrite it. false is
// nothing: the change is part of one the index already has.
func (r *run) join(ctx context.Context, c *mongocapture.Change) (bool, error) {
	key := keyOf(c.Event)
	s := r.moves.docs[key]
	if s == nil {
		if time.Now().Before(r.moves.ask) {
			var err error
			if s, err = r.readState(ctx, key); err != nil {
				return false, err
			}
		}
		isFirst := s == nil
		if isFirst {
			s = firstChange(c)
		}
		r.moves.remember(key, s, c.Size)
		if isFirst {
			return true, nil
		}
	}
	keep, existed := s.next(c)
	if existed != nil {
		if err := r.fixInsert(ctx, key, *existed, *s.inserted); err != nil {
			return false, err
		}
		s.inserted = nil
	}
	return keep, nil
}

func firstChange(c *mongocapture.Change) *docState {
	s := &docState{last: -1}
	if c.Event.EventType != event.EventDelete {
		s.live, s.last = []version{{Doc: c.Parts.After}}, 0
	}
	if c.Event.EventType == event.EventInsert {
		s.inserted = &c.Parts.After
	}
	return s
}

// next adds a change to the ones before it. existed, when it is not nil, is the
// document that was there before the first one, an insert, which was an update.
func (s *docState) next(c *mongocapture.Change) (keep bool, existed *mongocapture.Doc) {
	before, after := c.Parts.Before, c.Parts.After
	at := -1
	if c.Event.EventType != event.EventInsert {
		at = slices.IndexFunc(s.live, func(v version) bool { return v.Same(before) })
		if at < 0 && s.inserted != nil {
			existed = &before
		}
	}
	switch c.Event.EventType {
	case event.EventInsert:
		s.live = append(s.live, version{Doc: after})
		s.write(c, len(s.live)-1)
		return true, nil

	case event.EventUpdate:
		if at < 0 {
			s.live = append(s.live, version{Doc: after, before: existed != nil})
			at = len(s.live) - 1
		} else {
			s.live[at].Doc = after
		}
		if !s.live[at].before && at != s.last {
			s.write(c, at)
		}
		return !s.live[at].before, existed

	default:
		if at < 0 {
			// With nothing alive it is a delete as any other.
			return existed == nil && s.last < 0, existed
		}
		gone := s.live[at]
		wasLast := at == s.last
		s.live = slices.Delete(s.live, at, at+1)
		if s.last > at {
			s.last--
		}
		if gone.before || !wasLast {
			return false, nil
		}
		s.last = -1
		for i, v := range s.live {
			if !v.before {
				s.last = i
			}
		}
		if s.last >= 0 { // still alive in another shard
			mongocapture.UpdateOf(c.Event, gone.Doc, s.live[s.last].Doc)
		}
		return true, nil
	}
}

// write makes c go from what the index has to the version at.
func (s *docState) write(c *mongocapture.Change, at int) {
	if s.last >= 0 {
		mongocapture.UpdateOf(c.Event, s.live[s.last].Doc, s.live[at].Doc)
	}
	s.last = at
}

func (m *moves) remember(key docKey, s *docState, size int) {
	if m.docs == nil {
		m.docs = map[docKey]*docState{}
	}
	s.size = 2*size + 500
	for len(m.old) > 0 && m.size+s.size > maxMoves {
		m.size -= m.docs[m.old[0]].size
		delete(m.docs, m.old[0])
		m.old = m.old[1:]
		m.ask = time.Now().Add(moveWait)
	}
	m.docs[key], m.old = s, append(m.old, key)
	m.size += s.size
}

func keyOf(ev *event.Event) docKey { return docKey{ev.GTID, ev.Schema, ev.Table, ev.PKValues} }

const ofDocument = ` FROM binlog_events WHERE schema_name = ? AND table_name = ?
	AND pk_hash = SHA2(?, 256) AND pk_values = ? AND gtid = ? ORDER BY event_id`

func (k docKey) args() []any { return []any{k.schema, k.table, k.pk, k.pk, k.txn} }

// readState makes the state again from what the index has. It is short of the
// versions that were left out, which only matters for a document moved twice in
// one transaction.
func (r *run) readState(ctx context.Context, key docKey) (*docState, error) {
	ctx, cancel := context.WithTimeout(ctx, indexer.WriteTimeout)
	defer cancel()
	rows, err := r.db.QueryContext(ctx, "SELECT event_type, row_after"+ofDocument, key.args()...)
	if err != nil {
		return nil, fmt.Errorf("read the earlier changes of a transaction: %w", err)
	}
	defer rows.Close()
	var s *docState
	for rows.Next() {
		var (
			typ  event.EventType
			text []byte
			row  map[string]json.RawMessage
		)
		if err := rows.Scan(&typ, &text); err != nil {
			return nil, fmt.Errorf("read the earlier changes of a transaction: %w", err)
		}
		doc := mongocapture.Doc{Row: map[string]any{}}
		if text != nil {
			if err := json.Unmarshal(text, &row); err != nil {
				return nil, fmt.Errorf("read the earlier changes of a transaction: %w", err)
			}
		}
		for k, v := range row {
			doc.Row[k] = v
		}
		if s == nil {
			s = &docState{}
			if typ == event.EventInsert {
				s.inserted = &doc
			}
		}
		s.live, s.last = nil, -1
		if typ != event.EventDelete {
			s.live, s.last = []version{{Doc: doc}}, 0
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the earlier changes of a transaction: %w", err)
	}
	return s, nil
}

// fix is an insert already in the index that was an update.
type fix struct {
	id uint64
	at time.Time
	ev event.Event
}

// fixInsert writes the first change of a transaction to a document again, now
// that the document as it was before is known.
func (r *run) fixInsert(ctx context.Context, key docKey, before, after mongocapture.Doc) error {
	ctx, cancel := context.WithTimeout(ctx, indexer.WriteTimeout)
	defer cancel()
	var f fix
	err := r.db.QueryRowContext(ctx, "SELECT event_id, event_timestamp"+ofDocument+" LIMIT 1", key.args()...).Scan(&f.id, &f.at)
	if errors.Is(err, sql.ErrNoRows) {
		if i := slices.IndexFunc(r.pending, func(ev event.Event) bool { return keyOf(&ev) == key }); i >= 0 {
			mongocapture.UpdateOf(&r.pending[i], before, after)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("find the first change of a transaction: %w", err)
	}
	mongocapture.UpdateOf(&f.ev, before, after)
	r.moves.fixes = append(r.moves.fixes, f)
	return nil
}

func (f fix) write(txn *indexer.Txn) error {
	before, err := json.Marshal(f.ev.RowBefore)
	if err != nil {
		return fmt.Errorf("write a document that moved to another shard: %w", err)
	}
	changed, err := json.Marshal(f.ev.Changed)
	if err != nil {
		return fmt.Errorf("write a document that moved to another shard: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	if _, err := txn.ExecContext(ctx, `UPDATE binlog_events SET event_type = ?, row_before = ?, changed_columns = ?
		WHERE event_id = ? AND event_timestamp = ?`, f.ev.EventType, before, changed, f.id, f.at); err != nil {
		return fmt.Errorf("write a document that moved to another shard: %w", err)
	}
	return nil
}
