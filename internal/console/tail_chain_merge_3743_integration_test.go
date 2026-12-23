//go:build integration

package console

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3743 against a real index: the tail of a MySQL table, kept by the keeper
// over more than eight writes, has its newest files merged, its first file
// left alone, and reads at every write as the changes say.
func TestIntegrationTailChainMerges_3743(t *testing.T) {
	ctx := context.Background()
	r, k := newTailRig(t)
	at := time.Now().UTC().Add(-time.Hour)
	tbl := r.table(nil) // one row: 1=new
	key := tailKey("shop", tbl.Table)
	want := map[string]string{"1": "new"}
	pos := uint64(100)
	change := func(typ event.EventType, id, status string) {
		pos += 100
		r.change(tbl.Table, typ, id, status, "binlog.000008", pos, at)
		if typ == event.EventDelete {
			delete(want, id)
		} else {
			want[id] = status
		}
	}
	state := func() string {
		ids := make([]int, 0, len(want))
		for id := range want {
			n, _ := strconv.Atoi(id)
			ids = append(ids, n)
		}
		slices.Sort(ids)
		out := make([]string, len(ids))
		for i, n := range ids {
			out[i] = fmt.Sprintf("%d=%s", n, want[strconv.Itoa(n)])
		}
		return strings.Join(out, ",")
	}
	read := func(when string) tailView {
		t.Helper()
		got, err := settledRefresh(t, ctx, k, []views.BaselineTable{tbl})
		if err != nil {
			t.Fatal(err)
		}
		v, ok := got[key]
		if !ok {
			t.Fatalf("%s: no tail", when)
		}
		if s := strings.Join(merged(t, tbl, v), ","); s != state() {
			t.Fatalf("%s: a chain of %d files reads\n%s\nwant\n%s", when, len(v.Paths), s, state())
		}
		return v
	}

	for i := 2; i <= 41; i++ {
		change(event.EventInsert, strconv.Itoa(i), "first")
	}
	first := read("the first file")
	if len(first.Paths) != 1 {
		t.Fatalf("the first version has %d files", len(first.Paths))
	}
	longest := 0
	for round := range 30 {
		// Keys changed again and again, a new key, and now and then a key
		// only the first file holds deleted, then inserted again.
		change(event.EventUpdate, strconv.Itoa(2+round%5), fmt.Sprint("u", round))
		change(event.EventInsert, strconv.Itoa(100+round), fmt.Sprint("n", round))
		switch round % 6 {
		case 2:
			change(event.EventDelete, strconv.Itoa(20+round%20), "gone")
		case 4:
			change(event.EventInsert, strconv.Itoa(20+(round-2)%20), fmt.Sprint("back", round))
		}
		v := read(fmt.Sprint("write ", round))
		if len(v.Paths) > tailMaxSegments {
			t.Fatalf("write %d: a chain of %d files", round, len(v.Paths))
		}
		if v.Paths[0] != first.Paths[0] {
			t.Fatalf("write %d: the first file was written again", round)
		}
		longest = max(longest, len(v.Paths))
	}
	if longest < tailMaxSegments-1 {
		t.Fatalf("the chain never grew past %d files: no merge was needed", longest)
	}
}
