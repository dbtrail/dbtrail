package views

import "strings"

// TailParts is the state view of t under in as two reads whose rows together
// hold every row the view returns (#3856): state, the table as its snapshot
// published it, with no tail; and tail, the rows the tail gives the view, each
// key's newest row and no deleted one. Both come with the view's own columns,
// casts and hidden columns, so a condition written for the view reads either.
//
// The view returns the rows of state whose key the tail does not carry, and
// every row of tail. So a value in no row of state and in no row of tail is in
// no row of the view; a value in a row of tail is in the view; a value in a
// row of state may be in a row the tail replaced or deleted, which the view
// does not return.
//
// For a reader that remembers what a read of the view found: the snapshot's
// files stay as they are while the tail gets a new file about every second,
// so what state holds is read once per snapshot, and tail is a few small
// files.
//
// tail is the view's own body with the published rows left out (a filter
// that is never true over them), not a read of the tail's files alone: its
// columns and their types are then the view's whatever the tail's files
// hold.
//
// ok is false when t has no tail, when the view is not the pinned one over a
// tail (tailStateBody), or when it reads a file it does not name
// (StateFiles): the reader then reads the view.
func (in Input) TailParts(t BaselineTable) (state, tail string, ok bool) {
	if t.Tail == nil || len(t.Tail.Paths) == 0 || in.Follow.follows() {
		return "", "", false
	}
	if _, pg := pgPairStateBody(in, t); pg {
		return "", "", false
	}
	if _, local := in.StateFiles(t); !local {
		return "", "", false
	}
	published := t
	published.Tail = nil
	if _, local := in.StateFiles(published); !local {
		return "", "", false
	}
	state, tail = in.tailParts(t)
	return state, tail, true
}

// tailParts is TailParts for a table the caller knows has a pinned view over
// a tail, whatever files it reads.
func (in Input) tailParts(t BaselineTable) (state, tail string) {
	published := t
	published.Tail = nil
	var b strings.Builder
	writeStateBody(&b, in, published)
	state = bodyAsQuery(hideColumns(b.String(), t.HiddenColumns))
	t.tailOnly = true
	b.Reset()
	writeStateBody(&b, in, t)
	return state, bodyAsQuery(hideColumns(b.String(), t.HiddenColumns))
}

// publishedPart is the published rows as a body over a tail reads them: all
// of them, or, for the tail's rows alone, none.
func (t BaselineTable) publishedPart(published string) string {
	if t.tailOnly {
		return "SELECT * FROM (" + published + ") WHERE false"
	}
	return published
}

// bodyAsQuery is a state view's body, as writeStateBody ends it, without the
// semicolon: a query that can stand in a FROM.
func bodyAsQuery(body string) string {
	return strings.TrimSuffix(strings.TrimSpace(body), ";")
}
