package reconstruct

import "slices"

// pgTxnRecords is a PostgreSQL fold's record of each key's last transaction
// (pgKeyTxn), by key.
//
// A fold holds one per changed key for as long as it holds the change, and a
// fresh-mode tail holds its keys until a snapshot takes them: millions, on a
// busy source. Nearly all of them are of a transaction that changed the key
// once, and such a record says nothing pgKeyTxn's fields do not repeat: one
// LSN, one event id, what the change started from and what it left. Those
// are kept in short form (pgKeyTxnOne), whole in their map slot; a pgKeyTxn
// is past the size a Go map keeps in its slot, and takes an allocation of
// its own besides.
//
// The two forms hold the same record: set keeps the short form only of a
// record that full gives back exactly, every field compared, and any other
// in its long form. get is therefore always the pgKeyTxn set was given.
//
// A nil *pgTxnRecords reads as holding no record.
type pgTxnRecords struct {
	one  map[string]pgKeyTxnOne
	more map[string]pgKeyTxn
	// onePeak and morePeak are the most records each map has held since it
	// was made: what it keeps memory for (shrink).
	onePeak, morePeak int
	// onOpenCheck, when set by a test, is told each key whose record is
	// looked at for an open repeat.
	onOpenCheck func(key string)
}

// pgKeyTxnOne is the pgKeyTxn of a transaction that changed the key once, by
// a change that is no half of a key change.
type pgKeyTxnOne struct {
	LSN, ID    uint64
	Needs      [2]uint64
	Leaves     [2]uint64
	NeedsKind  uint8
	LeavesKind uint8
	IsArrival  bool
}

// pgKeyTxnOneOf is t's short form. It is t only when its full is t.
func pgKeyTxnOneOf(t *pgKeyTxn) pgKeyTxnOne {
	return pgKeyTxnOne{
		LSN: t.LSN, ID: t.MaxID,
		Needs: [2]uint64{t.FirstNeeds.Hi, t.FirstNeeds.Lo}, NeedsKind: t.FirstNeeds.Kind,
		Leaves: [2]uint64{t.Leaves.Hi, t.Leaves.Lo}, LeavesKind: t.Leaves.Kind,
		IsArrival: t.MinArrival != 0,
	}
}

// full is the record o is the short form of.
func (o pgKeyTxnOne) full() pgKeyTxn {
	needs := pgRowState{Kind: o.NeedsKind, Hi: o.Needs[0], Lo: o.Needs[1]}
	leaves := pgRowState{Kind: o.LeavesKind, Hi: o.Leaves[0], Lo: o.Leaves[1]}
	t := pgKeyTxn{
		LSN: o.LSN, MaxID: o.ID, FirstID: o.ID,
		FirstNeeds: needs, FirstLeaves: leaves, Leaves: leaves,
		RunLen: 1, Run: pgRunDigest{}.then(needs, leaves),
	}
	if o.IsArrival {
		t.MinArrival = o.ID
	}
	return t
}

// get is key's record, the zero pgKeyTxn when there is none.
func (r *pgTxnRecords) get(key string) pgKeyTxn {
	if r == nil {
		return pgKeyTxn{}
	}
	if o, ok := r.one[key]; ok {
		return o.full()
	}
	return r.more[key]
}

// set makes t key's record. The key is in one of the two maps, never both.
func (r *pgTxnRecords) set(key string, t pgKeyTxn) {
	// RunLen first: it alone turns away nearly every record that has no
	// short form, without the digest full takes.
	if t.RunLen == 1 {
		if o := pgKeyTxnOneOf(&t); o.full() == t {
			delete(r.more, key)
			if r.one == nil {
				r.one = map[string]pgKeyTxnOne{}
			}
			r.one[key] = o
			r.onePeak = max(r.onePeak, len(r.one))
			return
		}
	}
	delete(r.one, key)
	if r.more == nil {
		r.more = map[string]pgKeyTxn{}
	}
	r.more[key] = t
	r.morePeak = max(r.morePeak, len(r.more))
}

func (r *pgTxnRecords) delete(key string) {
	if r == nil {
		return
	}
	delete(r.one, key)
	delete(r.more, key)
}

// len is how many keys have a record.
func (r *pgTxnRecords) len() int {
	if r == nil {
		return 0
	}
	return len(r.one) + len(r.more)
}

// openRepeats is the keys whose record has a repeat open (pgKeyTxn), in
// order. None is in short form: full has none open.
func (r *pgTxnRecords) openRepeats() []string {
	if r == nil {
		return nil
	}
	var keys []string
	for k, t := range r.more {
		if r.onOpenCheck != nil {
			r.onOpenCheck(k)
		}
		if t.RefLen > 0 {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys
}

// anyOpenRepeat reports whether one of keys has a repeat open. It looks at
// those keys' records and no other: a tail asks it at every write, for the
// few keys it writes of the many it holds.
func (r *pgTxnRecords) anyOpenRepeat(keys []string) bool {
	if r == nil || len(r.more) == 0 {
		return false
	}
	for _, k := range keys {
		if r.onOpenCheck != nil {
			r.onOpenCheck(k)
		}
		if r.more[k].RefLen > 0 {
			return true
		}
	}
	return false
}

// shrink gives back the memory of records that are gone, for a caller that
// deleted many. A Go map keeps the slots it grew to, and a slot of one holds
// the record itself: after a prune they are most of what the map takes, and
// nothing counts them. A map that holds under half of the most it has held
// is copied to one of its size; that copies fewer records than have gone
// since it was made. No other copy of a map is kept: get hands out records,
// never a map.
func (r *pgTxnRecords) shrink() {
	if r == nil {
		return
	}
	r.one, r.onePeak = shrunkMap(r.one, r.onePeak)
	r.more, r.morePeak = shrunkMap(r.more, r.morePeak)
}

// shrunkMap is m, or a copy made to its size when it holds under half of
// peak, and the peak to go on from. Not maps.Clone, which copies the slots.
func shrunkMap[V any](m map[string]V, peak int) (map[string]V, int) {
	if len(m) >= peak-len(m) {
		return m, peak
	}
	if len(m) == 0 {
		return nil, 0
	}
	small := make(map[string]V, len(m))
	for k, v := range m {
		small[k] = v
	}
	return small, len(small)
}
