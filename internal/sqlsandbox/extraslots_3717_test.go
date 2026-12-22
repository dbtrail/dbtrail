package sqlsandbox

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// extraRunner is a Runner of base slots and extra more while fits says so,
// looking again every so often.
func extraRunner(base, extra int, every time.Duration, fits func(int) bool) *Runner {
	r := New(Config{MaxInFlight: base, MaxWait: 10 * time.Second, MaxWaiters: 64, Extra: extra,
		ExtraFits: func(n int) (bool, error) { return fits(n), nil }})
	r.extra.every = every
	return r
}

func always(int) (bool, error) { return true, nil }

func reserveN(t *testing.T, r *Runner, n int) []*Slot {
	t.Helper()
	var out []*Slot
	for i := range n {
		s, err := r.Reserve(context.Background(), "")
		if err != nil {
			t.Fatalf("slot %d: %v", i+1, err)
		}
		out = append(out, s)
	}
	return out
}

func reserveLater(ctx context.Context, r *Runner, user string) chan *Slot {
	got := make(chan *Slot, 1)
	go func() {
		s, err := r.Reserve(ctx, user)
		if err != nil {
			s = nil
		}
		got <- s
	}()
	return got
}

func gotSlot(t *testing.T, got chan *Slot, what string) *Slot {
	t.Helper()
	select {
	case s := <-got:
		if s == nil {
			t.Fatalf("%s: refused", what)
		}
		return s
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: still waiting", what)
	}
	return nil
}

func watcherGone(t *testing.T, r *Runner) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		r.mu.Lock()
		on := r.extra.watching
		r.mu.Unlock()
		if !on {
			return
		}
	}
	t.Error("the room is still looked at with nobody waiting")
}

// The first slots never ask for room; those past them do, each told how many
// run, and never more than Extra are handed out.
func TestExtraSlots_upToTheMost_3717(t *testing.T) {
	var mu sync.Mutex
	var asked []int
	r := extraRunner(2, 2, time.Millisecond, func(n int) bool {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, n)
		return true
	})
	slots := reserveN(t, r, 2)
	mu.Lock()
	if len(asked) != 0 {
		t.Errorf("the first slots asked for room: %v", asked)
	}
	mu.Unlock()
	slots = append(slots, reserveN(t, r, 2)...)
	if r.Running() != 4 || r.MaxInFlight() != 2 {
		t.Fatalf("running %d with %d at once, want 4 with 2", r.Running(), r.MaxInFlight())
	}
	mu.Lock()
	if len(asked) != 2 || asked[0] != 2 || asked[1] != 3 {
		t.Errorf("asked with %v running, want [2 3]", asked)
	}
	mu.Unlock()
	fifth := reserveLater(context.Background(), r, "")
	waitUntilWaiting(t, r, 1)
	time.Sleep(30 * time.Millisecond)
	if r.Running() != 4 {
		t.Fatalf("%d run, past the most", r.Running())
	}
	slots[0].Release()
	slots = append(slots[1:], gotSlot(t, fifth, "the fifth, once one ended"))
	for _, s := range slots {
		s.Release()
	}
	if most, n := r.ExtraState(); most != 2 || n.Started != 3 {
		t.Errorf("most %d started %d, want 2 and 3", most, n.Started)
	}
	if r.Running() != 0 {
		t.Errorf("%d run at the end", r.Running())
	}
	watcherGone(t, r)
}

// Without room the Runner serves its first slots as if there were no more,
// and one that waits gets in when room appears, with no slot given back.
func TestExtraSlots_waitForRoom_3717(t *testing.T) {
	var room atomic.Bool
	r := extraRunner(2, 2, time.Millisecond, func(int) bool { return room.Load() })
	slots := reserveN(t, r, 2)
	third := reserveLater(context.Background(), r, "")
	waitUntilWaiting(t, r, 1)
	time.Sleep(20 * time.Millisecond)
	if r.Running() != 2 {
		t.Fatalf("%d run without room", r.Running())
	}
	if _, n := r.ExtraState(); n.NoRoom == 0 || n.Unreadable != 0 {
		t.Error("no look without room was counted")
	}
	slots[0].Release()
	slots[0] = gotSlot(t, third, "the third, in a freed first slot")
	if _, n := r.ExtraState(); n.Started != 0 {
		t.Errorf("a freed first slot was counted as an extra one: %d", n.Started)
	}
	fourth := reserveLater(context.Background(), r, "")
	waitUntilWaiting(t, r, 1)
	room.Store(true)
	gotSlot(t, fourth, "the fourth, once there was room").Release()
	for _, s := range slots {
		s.Release()
	}
}

// A slot given back is looked at then, not at the next tick.
func TestExtraSlots_aReleaseIsSeenAtOnce_3717(t *testing.T) {
	r := extraRunner(1, 1, time.Hour, func(int) bool { return true })
	slots := reserveN(t, r, 2)
	third := reserveLater(context.Background(), r, "")
	waitUntilWaiting(t, r, 1)
	time.Sleep(20 * time.Millisecond) // the watcher is asleep until its tick
	slots[1].Release()
	gotSlot(t, third, "the third").Release()
	slots[0].Release()
}

// The longest waiting first, passing over one whose own slot is busy.
func TestExtraSlots_inOrder_3717(t *testing.T) {
	var room atomic.Bool
	r := extraRunner(1, 1, time.Millisecond, func(int) bool { return room.Load() })
	held, err := r.Reserve(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	sameUser := reserveLater(context.Background(), r, "a")
	waitUntilWaiting(t, r, 1)
	b := reserveLater(context.Background(), r, "b")
	waitUntilWaiting(t, r, 2)
	c := reserveLater(context.Background(), r, "c")
	waitUntilWaiting(t, r, 3)
	room.Store(true)
	sb := gotSlot(t, b, "b")
	select {
	case <-c:
		t.Fatal("c got in beside a and b")
	case <-sameUser:
		t.Fatal("a got two slots")
	case <-time.After(20 * time.Millisecond):
	}
	held.Release()
	gotSlot(t, sameUser, "a's second").Release()
	gotSlot(t, c, "c").Release()
	sb.Release()
}

// One that leaves the line takes nothing with it, and nobody waiting ends the
// looks.
func TestExtraSlots_cancelled_3717(t *testing.T) {
	r := extraRunner(1, 1, time.Millisecond, func(int) bool { return false })
	slots := reserveN(t, r, 1)
	ctx, cancel := context.WithCancel(context.Background())
	left := reserveLater(ctx, r, "")
	waitUntilWaiting(t, r, 1)
	cancel()
	if s := <-left; s != nil {
		t.Fatal("a statement that left got a slot")
	}
	watcherGone(t, r)
	slots[0].Release()
	if r.Running() != 0 {
		t.Errorf("%d run at the end", r.Running())
	}
}

// Room found for n is not used when more than n run by then.
func TestExtraSlots_countedAgain_3717(t *testing.T) {
	r := extraRunner(1, 2, time.Hour, func(int) bool { return false })
	slots := reserveN(t, r, 1)
	next := reserveLater(context.Background(), r, "")
	waitUntilWaiting(t, r, 1)
	r.grantExtra(0)
	if r.Running() != 1 {
		t.Fatal("a slot was handed out on a count that was too low")
	}
	r.grantExtra(1)
	gotSlot(t, next, "with the right count").Release()
	slots[0].Release()
}

// None without an answer to ask, and none for a Runner that has no line.
func TestExtraSlots_off_3717(t *testing.T) {
	for name, cfg := range map[string]Config{
		"no ExtraFits": {MaxInFlight: 1, MaxWait: 20 * time.Millisecond, Extra: 3},
		"no Extra":     {MaxInFlight: 1, MaxWait: 20 * time.Millisecond, ExtraFits: always},
		"negative":     {MaxInFlight: 1, MaxWait: 20 * time.Millisecond, Extra: -1, ExtraFits: always},
	} {
		r := New(cfg)
		s := reserveN(t, r, 1)
		if _, err := r.Reserve(context.Background(), ""); !errors.Is(err, ErrBusy) || r.MaxInFlight() != 1 {
			t.Errorf("%s: %v with a most of %d, want busy with 1", name, err, r.MaxInFlight())
		}
		s[0].Release()
	}
	r := New(Config{MaxInFlight: 1, MaxWait: -1, Extra: 1, ExtraFits: always})
	s := reserveN(t, r, 1)
	if _, err := r.Reserve(context.Background(), ""); !errors.Is(err, ErrBusy) {
		t.Errorf("a Runner with no line: %v, want busy", err)
	}
	s[0].Release()
}

// Many at once, room coming and going and the first slots resized: never
// past the most, and every one is served.
func TestExtraSlots_neverPastTheMost_3717(t *testing.T) {
	var turn, now, high atomic.Int64
	r := extraRunner(2, 2, time.Millisecond, func(int) bool { return turn.Add(1)%3 != 0 })
	var wg sync.WaitGroup
	for range 60 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := r.Reserve(context.Background(), "")
			if err != nil {
				t.Error(err)
				return
			}
			n := now.Add(1)
			for h := high.Load(); n > h && !high.CompareAndSwap(h, n); h = high.Load() {
			}
			time.Sleep(time.Millisecond)
			now.Add(-1)
			s.Release()
		}()
	}
	for i := range 20 {
		if err := r.SetMaxInFlight(1 + i%2); err != nil {
			t.Error(err)
		}
		time.Sleep(time.Millisecond)
	}
	wg.Wait()
	if _, n := r.ExtraState(); n.Started == 0 {
		t.Error("no statement ran in an extra slot: the test proves nothing")
	}
	if high.Load() > 4 || r.Running() != 0 || r.Waiting() != 0 {
		t.Errorf("at most %d at once (want 4 or fewer), %d run and %d wait at the end", high.Load(), r.Running(), r.Waiting())
	}
	watcherGone(t, r)
}

// A room that cannot be told is none, and is counted as that.
func TestExtraSlots_unreadable_3717(t *testing.T) {
	r := New(Config{MaxInFlight: 1, MaxWait: 50 * time.Millisecond, Extra: 1,
		ExtraFits: func(int) (bool, error) { return true, errors.New("not readable") }})
	s := reserveN(t, r, 1)
	var busy *BusyError
	if _, err := r.Reserve(context.Background(), ""); !errors.As(err, &busy) || busy.MaxInFlight != 1 {
		t.Errorf("%v, want busy with 1 at once", err)
	}
	if _, n := r.ExtraState(); n.Unreadable == 0 || n.NoRoom != 0 || n.Started != 0 {
		t.Errorf("counts %+v, want only unreadable ones", n)
	}
	s[0].Release()
}

// The first statements' share of the spill disk is what it is with no extra
// slots; one that runs in an extra slot gets a smaller one.
func TestExtraSlots_spillShare_3717(t *testing.T) {
	old := spillFSFor
	t.Cleanup(func() { spillFSFor = old })
	spillFSFor = func(string) (int64, bool, error) { return 24 << 30, false, nil }
	r := extraRunner(2, 2, time.Millisecond, func(int) bool { return true })
	for i, want := range []int64{6 << 30, 6 << 30, 4 << 30, 3 << 30} {
		s := reserveN(t, r, 1)[0]
		defer s.Release()
		if got, err := r.SpillState("2048MiB"); err != nil || got != want {
			t.Errorf("with %d running: %d bytes, %v; want %d", i+1, got, err, want)
		}
	}
}

// Past the first slots the statements share the threads the first ones have,
// down to two each; without extra slots, and alone, one keeps its own.
func TestExtraSlots_threads_3717(t *testing.T) {
	for _, tc := range []struct {
		base, extra, given int
		want               []int
	}{
		{2, 2, 4, []int{4, 4, 2, 2}},
		{2, 2, 8, []int{8, 8, 5, 4}},
		{1, 1, 8, []int{8, 4}},
		{1, 1, 3, []int{3, 2}},
		{2, 2, 2, []int{2, 2, 2, 2}},
		{2, 2, 1, []int{1, 1, 1, 1}},
		{3, 0, 4, []int{4, 4, 4}},
	} {
		r := extraRunner(tc.base, tc.extra, time.Millisecond, func(int) bool { return true })
		for i, want := range tc.want {
			s := reserveN(t, r, 1)[0]
			defer s.Release()
			if got := r.threadsNow(tc.given); got != want {
				t.Errorf("%d and %d more, %d threads, %d running: %d, want %d", tc.base, tc.extra, tc.given, i+1, got, want)
			}
		}
	}
	// Lowered under what runs (SetMaxInFlight), with no extra slots: as before.
	r := New(Config{MaxInFlight: 3})
	for _, s := range reserveN(t, r, 3) {
		defer s.Release()
	}
	if err := r.SetMaxInFlight(1); err != nil || r.threadsNow(4) != 4 {
		t.Errorf("no extra slots: %d threads, %v, want 4", r.threadsNow(4), err)
	}
}

// A statement that starts in an extra slot runs with fewer threads in its
// worker, and one alone again with its own.
func TestExtraSlots_threadsReachTheWorker_3717(t *testing.T) {
	f := newCopyFixture(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	limits := testLimits()
	limits.Threads = 4
	r := New(Config{Exe: exe, Args: []string{}, Limits: limits, MaxInFlight: 1, MaxWait: 10 * time.Second, Extra: 1, ExtraFits: always})
	t.Cleanup(r.Close)
	threads := func(s *Slot) string {
		t.Helper()
		res, err := s.Run(context.Background(), f.job("SELECT current_setting('threads')"))
		if err != nil {
			t.Fatal(err)
		}
		got, _ := json.Marshal(res.Rows)
		return string(got)
	}
	first := reserveN(t, r, 1)[0]
	extra := reserveN(t, r, 1)[0]
	if got := threads(extra); got != "[[2]]" {
		t.Errorf("in the extra slot: %s threads, want 2", got)
	}
	extra.Release()
	first.Release()
	alone := reserveN(t, r, 1)[0]
	defer alone.Release()
	if got := threads(alone); got != "[[4]]" {
		t.Errorf("alone: %s threads, want 4", got)
	}
}

// The standbys kept are as many as may run, the extra ones included.
func TestExtraSlots_standbys_3717(t *testing.T) {
	f := newCopyFixture(t)
	r := newStandbyRunner(t, Config{MaxInFlight: 1, Extra: 1, ExtraFits: always})
	mustRun(t, r, f.job("SELECT 1"))
	waitStandbys(t, r, 2)
}
