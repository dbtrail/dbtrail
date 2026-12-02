package pgshim

import (
	"context"
	"strings"
	"testing"
	"time"
)

// Tables with no primary key, as the host lists them (Binding.NotCaptured,
// NoKey): each update of the copy publishes them as their last full read
// left them (#3420).
var (
	noKeyBig = TableNotCaptured{Schema: "public", Name: "big", NoKey: true,
		Why:          "public.big has no primary key, so the changes captured since it was last read cannot be laid over its rows; a new full read of the source brings it up to date",
		SnapshotRead: time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)}
	noKeyWide = TableNotCaptured{Schema: "public", Name: "wide", NoKey: true,
		Why:          "public.wide has no primary key, so the changes captured since it was last read cannot be laid over its rows; a new full read of the source brings it up to date",
		SnapshotRead: time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)}
	noKeyMixed = TableNotCaptured{Schema: "Sales Data", Name: "My Events", NoKey: true,
		Why:          "Sales Data.My Events has no primary key, so the changes captured since it was last read cannot be laid over its rows; a new full read of the source brings it up to date",
		SnapshotRead: time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)}
)

// What a client is told of a table with no key: that the copy holds it as of
// its last full read, when that was, and why. Not that capture lost it: the
// changes were captured.
func TestNotCapturedNotice_noKey(t *testing.T) {
	because := "This connection sends nothing to your PostgreSQL (no forwarding user, or the server hides tables), so the copy's answer is the one given."
	got := notCapturedNotice(noKeyBig, true, because)
	want := "This statement reads public.big, which the copy holds as of its last full read (read from the source at 2026-12-02 10:00:00 UTC): " +
		"public.big has no primary key, so the changes captured since it was last read cannot be laid over its rows; a new full read of the source brings it up to date. " + because
	if got != want {
		t.Errorf("notice:\n got %q\nwant %q", got, want)
	}
	t.Logf("the notice: %s", got)
	if strings.Contains(got, "did not keep whole") {
		t.Errorf("a table with no key is not one capture lost: %q", got)
	}
	// No full read's time (the file is one an update wrote): said without
	// one, and without calling it a full read.
	noTime := noKeyMixed
	noTime.SnapshotRead = time.Time{}
	if got := notCapturedNotice(noTime, false, "b."); !strings.HasPrefix(got, "This statement may read Sales Data.My Events, which the copy holds as an earlier read or update of it left it: Sales Data.My Events has no primary key") {
		t.Errorf("no time known, a text not read whole: %q", got)
	}
}

// With a forwarding user, a statement that reads a table with no key goes to
// the source as one capture lost does (table_not_captured), and the copy
// runs nothing; one that does not read it stays on the copy.
func TestNotCaptured_noKeyGoesToTheSource(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	p, k := newLostPort(t)
	k.set(nil, noKeyBig)
	for _, tc := range []struct {
		name, stmt string
		want       costOutcome
		runs       int32
	}{
		{"the table with no key", "SELECT sum(n) FROM big", notCapturd, 0},
		{"written with its schema", "SELECT sum(n) FROM public.big", notCapturd, 0},
		{"joined with a table with a key", "SELECT sum(n) FROM wide JOIN big ON big.id = wide.id", notCapturd, 0},
		{"a statement that does not read it", "SELECT sum(n) FROM wide", tablesOnCopy, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := costPortConn(t, ctx, p.l)
			runs := p.l.runs.Load()
			if got := costSimple(ctx, c, p.l, tc.stmt); got != tc.want {
				t.Errorf("%+v, want %+v", got, tc.want)
			}
			if d := p.l.runs.Load() - runs; d != tc.runs {
				t.Errorf("the copy ran %d statements, want %d", d, tc.runs)
			}
		})
	}
}

// Where nothing goes to the source the copy answers, and the client is told
// once of each table it reads that is not current: two tables with no key,
// two notices; a statement that reads neither, none.
func TestNotCaptured_noKeyEveryTableTold(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	k := &lostKnob{}
	k.set(nil, noKeyBig, noKeyWide)
	l := &costLogin{notCaptured: k.notCaptured, catalog: func() []CatalogTable { return catalogOf("big", "wide", "t") }}
	c, noticesOf := noticeConn(t, ctx, l)
	for _, tc := range []struct {
		stmt string
		want []string
	}{
		{"SELECT sum(n) FROM big JOIN wide ON wide.id = big.id", []string{"reads public.big,", "reads public.wide,"}},
		{"SELECT sum(n) FROM big JOIN big b2 ON b2.id = big.id", []string{"reads public.big,"}},
		{"SELECT sum(n) FROM t", nil},
	} {
		*noticesOf = nil
		res, err := c.Exec(ctx, tc.stmt).ReadAll()
		if err != nil || len(res) != 1 || string(res[0].Rows[0][0]) != "7" {
			t.Fatalf("%s: %v %v, want the copy's 7", tc.stmt, err, res)
		}
		got := *noticesOf
		if len(got) != len(tc.want) {
			t.Fatalf("%s: notices %q, want %d", tc.stmt, got, len(tc.want))
		}
		for i, w := range tc.want {
			if !strings.Contains(got[i], w) || !strings.Contains(got[i], "no primary key") {
				t.Errorf("%s: notice %d %q, want it to say %q and why", tc.stmt, i, got[i], w)
			}
		}
	}
}

// One reason per table: when every table a statement reads was told of,
// the copy's own note that it read them without their newest changes
// (fresh mode, OlderTailsNotReady) is not sent too. A table it reads that
// was not told of keeps that note.
func TestNotCaptured_freshNoteNotSentTwice(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	const freshNote = "Answered from its snapshot of 2026-12-02 11:00:00 UTC without the newest captured changes: the newest captured changes of the tables it reads (public.big) cannot all be laid over the snapshot now."
	k := &lostKnob{}
	k.set(nil, noKeyBig)
	kind := func(note string) string {
		if note == freshNote {
			return OlderTailsNotReady
		}
		return ""
	}
	l := &costLogin{notCaptured: k.notCaptured, catalog: func() []CatalogTable { return catalogOf("big", "wide") }, copyNote: freshNote, olderKind: kind}
	c, noticesOf := noticeConn(t, ctx, l)
	if _, err := c.Exec(ctx, "SELECT sum(n) FROM big").ReadAll(); err != nil {
		t.Fatal(err)
	}
	if n := *noticesOf; len(n) != 1 || !strings.Contains(n[0], "no primary key") {
		t.Errorf("a statement that reads only the table told of: notices %q, want its one notice", n)
	}
	*noticesOf = nil
	if _, err := c.Exec(ctx, "SELECT sum(n) FROM big JOIN wide ON wide.id = big.id").ReadAll(); err != nil {
		t.Fatal(err)
	}
	if n := *noticesOf; len(n) != 2 || !strings.Contains(n[0], "no primary key") || n[1] != freshNote {
		t.Errorf("a statement that also reads a table not told of: notices %q, want the table's and the copy's note", n)
	}
	// Another kind of note is about something else: sent.
	other := "Answered from captured changes older than an earlier answer of the copy on this connection: the copy's newest version is behind it."
	l2 := &costLogin{notCaptured: k.notCaptured, catalog: func() []CatalogTable { return catalogOf("big", "wide") }, copyNote: other, olderKind: kind}
	c2, noticesOf2 := noticeConn(t, ctx, l2)
	if _, err := c2.Exec(ctx, "SELECT sum(n) FROM big").ReadAll(); err != nil {
		t.Fatal(err)
	}
	if n := *noticesOf2; len(n) != 2 || n[1] != other {
		t.Errorf("a note of another kind: notices %q, want it sent", n)
	}
}

// Which listed tables a statement reads, each once, and whether it reads
// nothing else.
func TestReadsNotCapturedTables(t *testing.T) {
	lost := []TableNotCaptured{noKeyBig, noKeyMixed}
	for _, tc := range []struct {
		stmt       string
		want       string
		exact, all bool
	}{
		{"SELECT 1", "", true, false},
		{"SELECT sum(n) FROM big", "public.big", true, true},
		{"SELECT sum(n) FROM big JOIN big b ON b.id = big.id", "public.big", true, true},
		{"SELECT sum(n) FROM big JOIN wide ON wide.id = big.id", "public.big", true, false},
		{`SELECT sum(n) FROM "Sales Data"."My Events" JOIN big ON true`, "Sales Data.My Events public.big", true, true},
		{`SELECT sum(n) FROM "my events"`, "Sales Data.My Events", true, true},
		{`SELECT sum(n) FROM other."My Events"`, "", true, false},
		{"SELECT sum(n) FROM db.public.wide", "public.big", false, false},
	} {
		got, exact, all := readsNotCapturedTables(tc.stmt, lost)
		var names []string
		for _, t := range got {
			names = append(names, t.Schema+"."+t.Name)
		}
		if strings.Join(names, " ") != tc.want || exact != tc.exact || all != tc.all {
			t.Errorf("%s: %q exact=%v all=%v, want %q exact=%v all=%v", tc.stmt, names, exact, all, tc.want, tc.exact, tc.all)
		}
	}
}
