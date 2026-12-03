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
			return
		}
	}
	delete(r.one, key)
	if r.more == nil {
		r.more = map[string]pgKeyTxn{}
	}
	r.more[key] = t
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
		if t.RefLen > 0 {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys
}
