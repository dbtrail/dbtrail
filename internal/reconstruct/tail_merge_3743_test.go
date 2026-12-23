package reconstruct

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

// #3743: a chain's newest files are replaced by one file holding the keys
// changed after the file before them (Tail.WriteSince), and the chain still
// reads as the whole tail written as one file.

// mergeChain is a tailChain that also remembers the tail's last event id at
// each file, as the keeper does.
type mergeChain struct {
	*tailChain
	lastIDs []uint64
}

func newMergeChain(t *testing.T, base string) *mergeChain {
	t.Helper()
	c := &mergeChain{tailChain: newTailChain(t, base)}
	c.tail.OrderByID()
	return c
}

func (c *mergeChain) full(t *testing.T) int64 {
	t.Helper()
	n := c.tailChain.full(t)
	c.lastIDs = []uint64{c.tail.LastEventID()}
	return n
}

func (c *mergeChain) delta(t *testing.T) int64 {
	t.Helper()
	n := c.tailChain.delta(t)
	c.lastIDs = append(c.lastIDs, c.tail.LastEventID())
	return n
}

// merge replaces the files from the from'th on with one.
func (c *mergeChain) merge(t *testing.T, from int) int64 {
	t.Helper()
	var after uint64
	if from > 0 {
		after = c.lastIDs[from-1]
	}
	p := c.next()
	n, err := c.tail.WriteSince(p, after)
	if err != nil {
		t.Fatal(err)
	}
	c.segs = append(c.segs[:from:from], p)
	c.lastIDs = append(c.lastIDs[:from:from], c.tail.LastEventID())
	return n
}

func TestTailWriteSince_3743(t *testing.T) {
	dir := t.TempDir()
	base := writeTailBase(t, dir, "orders.parquet", tailOrdersDDL,
		map[string]string{"id": "1", "status": "one"},
		map[string]string{"id": "2", "status": "two"},
		map[string]string{"id": "3", "status": "three"},
		map[string]string{"id": "4", "status": "four"},
	)
	published := "SELECT * FROM read_parquet(" + lit(base) + ")"
	same := func(t *testing.T, c *mergeChain, want ...string) {
		t.Helper()
		got := readState(t, c.sql(published))
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("chain of %d\ngot  %v\nwant %v", len(c.segs), got, want)
		}
		if ref := readState(t, c.single(t, published)); strings.Join(got, ",") != strings.Join(ref, ",") {
			t.Errorf("the chain reads %v, the same tail as one file %v", got, ref)
		}
	}

	t.Run("the keys changed after the id, and no other", func(t *testing.T) {
		c := newMergeChain(t, base)
		c.apply(t, []query.ResultRow{
			tailEvent(10, event.EventUpdate, "1", "a", 100),
			tailEvent(11, event.EventUpdate, "2", "b", 110),
			tailEvent(12, event.EventUpdate, "3", "c", 120),
		})
		c.full(t)
		c.apply(t, []query.ResultRow{tailEvent(13, event.EventUpdate, "2", "b2", 130)})
		c.delta(t)
		c.apply(t, []query.ResultRow{tailEvent(14, event.EventInsert, "9", "nine", 140)})
		c.delta(t)
		c.apply(t, []query.ResultRow{tailEvent(15, event.EventDelete, "1", "", 150)})
		// Keys 2 and 9 from the two files it replaces, and key 1, changed
		// and in no file yet. Not key 3, which only the first file holds.
		if n := c.merge(t, 1); n != 3 {
			t.Fatalf("the merge wrote %d rows, want 3", n)
		}
		if len(c.segs) != 2 || c.tail.Dirty() != 0 {
			t.Fatalf("%d files, %d keys still counted as changed", len(c.segs), c.tail.Dirty())
		}
		same(t, c, "2=b2", "3=c", "4=four", "9=nine")
	})
	t.Run("after 0 it is every key", func(t *testing.T) {
		c := newMergeChain(t, base)
		c.apply(t, []query.ResultRow{tailEvent(10, event.EventUpdate, "1", "a", 100), tailEvent(11, event.EventDelete, "4", "", 110)})
		c.full(t)
		c.apply(t, []query.ResultRow{tailEvent(12, event.EventUpdate, "2", "b", 120)})
		c.delta(t)
		if n := c.merge(t, 0); n != 3 {
			t.Fatalf("the merge wrote %d rows, want the 3 keys of the tail", n)
		}
		same(t, c, "1=a", "2=b", "3=three")
	})
	t.Run("nothing changed after the id: an empty file", func(t *testing.T) {
		c := newMergeChain(t, base)
		c.apply(t, []query.ResultRow{tailEvent(10, event.EventUpdate, "1", "a", 100)})
		c.full(t)
		c.delta(t)
		c.delta(t)
		if n := c.merge(t, 1); n != 0 {
			t.Fatalf("the merge wrote %d rows, want none", n)
		}
		same(t, c, "1=a", "2=two", "3=three", "4=four")
	})
	t.Run("a key deleted in a merged file does not come back from the first", func(t *testing.T) {
		c := newMergeChain(t, base)
		c.apply(t, []query.ResultRow{tailEvent(10, event.EventInsert, "9", "nine", 100), tailEvent(11, event.EventUpdate, "3", "c", 110)})
		c.full(t)
		c.apply(t, []query.ResultRow{tailEvent(12, event.EventDelete, "9", "", 120)})
		c.delta(t)
		c.apply(t, []query.ResultRow{tailEvent(13, event.EventDelete, "3", "", 130)})
		c.delta(t)
		c.merge(t, 1)
		same(t, c, "1=one", "2=two", "4=four")
	})
	t.Run("a key whose older change stands is still written while it counts as changed", func(t *testing.T) {
		c := newMergeChain(t, base)
		c.apply(t, []query.ResultRow{tailEvent(20, event.EventUpdate, "2", "kept", 200)})
		c.full(t)
		// An event with a lower id than the one the tail keeps: the fold
		// keeps the older change, and the key counts as changed.
		c.apply(t, []query.ResultRow{tailEvent(15, event.EventUpdate, "2", "older", 150)})
		if n := c.merge(t, 1); n != 1 {
			t.Fatalf("the merge wrote %d rows, want the changed key", n)
		}
		same(t, c, "1=one", "2=kept", "3=three", "4=four")
	})

	t.Run("refused by a tail ordered by position", func(t *testing.T) {
		c := newTailChain(t, base)
		c.apply(t, []query.ResultRow{tailEvent(10, event.EventUpdate, "1", "a", 100)})
		c.full(t)
		if _, err := c.tail.WriteSince(c.next(), 0); err == nil || !strings.Contains(err.Error(), "binary log position") {
			t.Fatalf("WriteSince = %v, want a refusal naming the order", err)
		}
	})
	t.Run("refused after a prune, until a whole file", func(t *testing.T) {
		c := newMergeChain(t, base)
		c.apply(t, []query.ResultRow{tailEvent(10, event.EventUpdate, "1", "a", 100), tailEvent(11, event.EventUpdate, "2", "b", 110)})
		c.full(t)
		if _, err := c.tail.PruneThroughID(10); err != nil {
			t.Fatal(err)
		}
		if _, err := c.tail.WriteSince(c.next(), 0); err == nil || !strings.Contains(err.Error(), "pruned") {
			t.Fatalf("WriteSince = %v, want a refusal naming the prune", err)
		}
		c.full(t)
		if n := c.merge(t, 0); n != 1 {
			t.Fatalf("after the whole file the merge wrote %d rows, want 1", n)
		}
	})
	t.Run("refused over a name already used, and the keys stay changed", func(t *testing.T) {
		c := newMergeChain(t, base)
		c.apply(t, []query.ResultRow{tailEvent(10, event.EventUpdate, "1", "a", 100)})
		c.full(t)
		c.apply(t, []query.ResultRow{tailEvent(11, event.EventUpdate, "2", "b", 110)})
		if _, err := c.tail.WriteSince(c.segs[0], 0); err == nil {
			t.Fatal("WriteSince over an existing name succeeded")
		}
		if c.tail.Dirty() != 1 {
			t.Fatalf("%d keys counted as changed after a failed write, want 1", c.tail.Dirty())
		}
		c.delta(t)
		same(t, c, "1=a", "2=b", "3=three", "4=four")
	})
}

// A chain kept short the way the keeper keeps it (a delta per write, and at
// eight files a merge of some of the newest), under random changes, reads at
// every step as the whole tail written as one file.
func TestTailChain_mergedReadsAsTheWholeTail_3743(t *testing.T) {
	dir := t.TempDir()
	base := writeTailBase(t, dir, "orders.parquet", tailOrdersDDL,
		map[string]string{"id": "1", "status": "one"},
		map[string]string{"id": "2", "status": "two"},
		map[string]string{"id": "3", "status": "three"},
		map[string]string{"id": "4", "status": "four"},
	)
	published := "SELECT * FROM read_parquet(" + lit(base) + ")"
	for seed := range int64(4) {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			c := newMergeChain(t, base)
			id, merges := uint64(15), 0
			// A first file with keys in it, some of which nothing changes
			// again.
			c.apply(t, []query.ResultRow{
				tailEvent(11, event.EventUpdate, "1", "f1", 110), tailEvent(12, event.EventDelete, "2", "", 120),
				tailEvent(13, event.EventInsert, "11", "f11", 130), tailEvent(14, event.EventInsert, "12", "f12", 140),
				tailEvent(15, event.EventUpdate, "3", "f3", 150),
			})
			c.full(t)
			for step := range 45 {
				var page []query.ResultRow
				for range rng.Intn(4) {
					id++
					key := fmt.Sprint(1 + rng.Intn(9))
					typ := []event.EventType{event.EventInsert, event.EventUpdate, event.EventUpdate, event.EventDelete}[rng.Intn(4)]
					page = append(page, tailEvent(id, typ, key, fmt.Sprintf("s%d", id), id*10))
				}
				c.apply(t, page)
				if len(c.segs) >= 8 {
					c.merge(t, 1+rng.Intn(len(c.segs)-2))
					merges++
				} else {
					c.delta(t)
				}
				got := readState(t, c.sql(published))
				want := readState(t, c.single(t, published))
				if strings.Join(got, ",") != strings.Join(want, ",") {
					t.Fatalf("step %d, a chain of %d files\ngot  %v\nwant %v", step, len(c.segs), got, want)
				}
			}
			if merges == 0 {
				t.Fatal("no merge was made")
			}
		})
	}
}
