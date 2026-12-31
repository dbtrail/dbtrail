package mongostreamrun

import (
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"testing"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/mongocapture"
)

// TestMovesInAnyOrder makes a random transaction over one document that moves
// between two shards, mixes the changes of the two shards in any order that keeps
// each shard's own, and checks that what is written goes from the document before
// the transaction to the one after it, each change from where the last one ended.
func TestMovesInAnyOrder(t *testing.T) {
	type change struct {
		typ           event.EventType
		before, after map[string]any
	}
	str := func(d map[string]any) string { return fmt.Sprintf("%s", d) }
	raw := func(s string) json.RawMessage { return json.RawMessage(s) }
	moved := 0
	for seed := range uint64(20000) {
		rnd := rand.New(rand.NewPCG(seed, 1))
		n := 0
		doc := func(shard int) map[string]any {
			n++
			return map[string]any{"_id": raw("1"), "s": raw(fmt.Sprint(shard)), "v": raw(fmt.Sprint(n))}
		}
		var now map[string]any
		at := rnd.IntN(2)
		if rnd.IntN(4) > 0 {
			now = doc(at)
		}
		start := now
		var shards [2][]change
		for range 1 + rnd.IntN(5) {
			switch x := rnd.IntN(10); {
			case now == nil:
				at = rnd.IntN(2)
				now = doc(at)
				shards[at] = append(shards[at], change{typ: event.EventInsert, after: now})
			case x < 4:
				next := doc(at)
				shards[at] = append(shards[at], change{event.EventUpdate, now, next})
				now = next
			case x < 5:
				shards[at] = append(shards[at], change{typ: event.EventDelete, before: now})
				now = nil
			default:
				moved++
				shards[at] = append(shards[at], change{typ: event.EventDelete, before: now})
				at = 1 - at
				now = doc(at)
				shards[at] = append(shards[at], change{typ: event.EventInsert, after: now})
			}
		}

		var written []event.Event
		var s *docState
		var order []string
		for len(shards[0])+len(shards[1]) > 0 {
			i := rnd.IntN(2)
			if len(shards[i]) == 0 {
				i = 1 - i
			}
			c := shards[i][0]
			shards[i] = shards[i][1:]
			order = append(order, fmt.Sprint(c.typ, " ", str(c.before), " ", str(c.after)))
			ch := &mongocapture.Change{
				Event: &event.Event{EventType: c.typ, RowBefore: maps.Clone(c.before), RowAfter: c.after},
				Parts: &mongocapture.Parts{Before: mongocapture.Doc{Row: c.before}, After: mongocapture.Doc{Row: c.after}},
			}
			if c.typ == event.EventUpdate {
				mongocapture.UpdateOf(ch.Event, ch.Parts.Before, ch.Parts.After)
			}
			if s == nil {
				s = firstChange(ch)
				written = append(written, *ch.Event)
				continue
			}
			keep, existed := s.next(ch)
			if existed != nil {
				mongocapture.UpdateOf(&written[0], *existed, *s.inserted)
				s.inserted = nil
			}
			if keep {
				written = append(written, *ch.Event)
			}
		}

		got := start
		for i, ev := range written {
			from := ev.RowBefore
			if ev.EventType == event.EventUpdate {
				from = maps.Clone(ev.RowAfter)
				for _, k := range ev.Changed {
					delete(from, k)
				}
				maps.Copy(from, ev.RowBefore)
			}
			if fmt.Sprintf("%s", from) != fmt.Sprintf("%s", got) {
				t.Fatalf("seed %d: written change %d goes from %s and the document was %s\nread: %v\nwritten: %d", seed, i, from, got, order, len(written))
			}
			got = ev.RowAfter
		}
		if fmt.Sprintf("%s", got) != fmt.Sprintf("%s", now) {
			t.Fatalf("seed %d: ends with %s, want %s\nread: %v", seed, got, now, order)
		}
	}
	if moved < 1000 {
		t.Errorf("only %d moves", moved)
	}
}
