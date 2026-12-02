package readrouter

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"

	"github.com/dbtrail/dbtrail/internal/config"
)

const (
	heavyPlan = `{"query_block": {"cost_info": {"query_cost": "758990.00"}, "table": {"table_name": "t", "access_type": "ALL", "rows_examined_per_scan": 30000000}}}`
	cheapPlan = `{"query_block": {"cost_info": {"query_cost": "5.00"}, "table": {"table_name": "t", "access_type": "ref", "rows_examined_per_scan": 4}}}`
)

// planSource answers every EXPLAIN with plan (or with fail), and counts them.
type planSource struct {
	server.EmptyHandler
	mu       sync.Mutex
	plan     string
	fail     bool
	explains []string
}

func (h *planSource) HandleQuery(q string) (*mysql.Result, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	stmt, ok := strings.CutPrefix(q, "EXPLAIN FORMAT=JSON ")
	if !ok {
		return mysql.NewResultReserveResultset(0), nil
	}
	h.explains = append(h.explains, stmt)
	if h.fail {
		return nil, mysql.NewError(mysql.ER_NO_SUCH_TABLE, "Table 'db.t' doesn't exist")
	}
	rs, err := mysql.BuildSimpleTextResultset([]string{"EXPLAIN"}, [][]any{{h.plan}})
	if err != nil {
		return nil, err
	}
	return &mysql.Result{Resultset: rs}, nil
}

func (h *planSource) HandleOtherCommand(cmd byte, data []byte) error { return nil }

func (h *planSource) explained() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.explains...)
}

func (h *planSource) set(plan string, fail bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.plan, h.fail = plan, fail
}

// startPlanSource is a MySQL 8.4 source answering EXPLAIN with plan; each
// forwarder made by the returned func is one client connection of the port.
func startPlanSource(t *testing.T, plan string) (*planSource, func(pol Policy, mem *HeavyMemory) *Forwarder) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	h := &planSource{plan: plan}
	conf := server.NewServer("8.4.9", mysql.DEFAULT_COLLATION_ID, mysql.AUTH_NATIVE_PASSWORD, nil, nil)
	auth := server.NewInMemoryAuthenticationHandler(mysql.AUTH_NATIVE_PASSWORD)
	if err := auth.AddUser("u", "p"); err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(30 * time.Second))
				mc, err := server.NewCustomizedConn(c, conf, auth, h)
				if err != nil {
					return
				}
				for mc.HandleCommand() == nil {
				}
			}()
		}
	}()
	return h, func(pol Policy, mem *HeavyMemory) *Forwarder {
		f, err := NewForwarder("u:p@tcp("+ln.Addr().String()+")/db?tls=false", config.SSL{Mode: "disabled"}, pol, 10*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		f.Heavy = mem
		t.Cleanup(f.Close)
		return f
	}
}

// q11 is a report whose parameters change from run to run.
func q11(from, to, last int) string {
	return fmt.Sprintf("SELECT COUNT(*) FROM (SELECT DISTINCT o_id FROM orders o JOIN district d ON d.d_w_id = o.o_w_id WHERE d.d_w_id BETWEEN %d AND %d AND o.o_id > d.d_next_o_id - %d) x", from, to, last)
}

func mustDecide(t *testing.T, f *Forwarder, stmt string) Decision {
	t.Helper()
	d, err := f.Decide(context.Background(), stmt)
	if err != nil {
		t.Fatalf("Decide(%q): %v", stmt, err)
	}
	return d
}

// The second statement of a shape the plan sent to the copy, with other
// values and on another connection, is not explained on the source again.
func TestHeavyMemory_shapeNotExplainedAgain(t *testing.T) {
	src, newFw := startPlanSource(t, heavyPlan)
	mem := NewHeavyMemory()
	first := mustDecide(t, newFw(DefaultPolicy(), mem), q11(31, 45, 2000))
	if !first.ToCopy || first.Rule != RuleCost {
		t.Fatalf("first decision = %+v, want the copy by cost", first)
	}
	if strings.Contains(first.Reason, "remembered") {
		t.Errorf("the explained statement's reason says remembered: %q", first.Reason)
	}
	again := mustDecide(t, newFw(DefaultPolicy(), mem), q11(10, 20, 500))
	if n := len(src.explained()); n != 1 {
		t.Fatalf("the source was sent %d EXPLAINs for two statements of one shape, want 1: %q", n, src.explained())
	}
	if !again.ToCopy || again.Rule != RuleCost {
		t.Errorf("remembered decision = %+v, want the copy by cost", again)
	}
	if !strings.HasPrefix(again.Reason, first.Reason) || !strings.HasSuffix(again.Reason, heavyRemembered) {
		t.Errorf("remembered reason = %q, want %q followed by that it was remembered", again.Reason, first.Reason)
	}
	if again.ResultRows != 0 {
		t.Errorf("remembered ResultRows = %d, want 0: the estimate was another statement's", again.ResultRows)
	}
	// What the operator reads in the statement table and the log.
	t.Logf("first:      %s", first.Reason)
	t.Logf("remembered: %s", again.Reason)
}

// Without a memory every statement is explained, as before.
func TestHeavyMemory_nilExplainsEveryStatement(t *testing.T) {
	src, newFw := startPlanSource(t, heavyPlan)
	f := newFw(DefaultPolicy(), nil)
	mustDecide(t, f, q11(31, 45, 2000))
	mustDecide(t, f, q11(31, 45, 2000))
	if n := len(src.explained()); n != 2 {
		t.Errorf("%d EXPLAINs without a memory, want 2", n)
	}
}

// Only a verdict that sent the statement to the copy is remembered: a
// cheap plan and an EXPLAIN that failed are asked again.
func TestHeavyMemory_onlyCopyVerdictsRemembered(t *testing.T) {
	t.Run("cheap plan", func(t *testing.T) {
		src, newFw := startPlanSource(t, cheapPlan)
		mem := NewHeavyMemory()
		for _, from := range []int{1, 2} {
			if d := mustDecide(t, newFw(DefaultPolicy(), mem), q11(from, from, 10)); d.ToCopy {
				t.Fatalf("cheap plan decided %+v", d)
			}
		}
		if n := len(src.explained()); n != 2 {
			t.Errorf("%d EXPLAINs for two cheap statements of one shape, want 2: a cheap verdict is not remembered", n)
		}
	})
	t.Run("explain failed", func(t *testing.T) {
		src, newFw := startPlanSource(t, heavyPlan)
		src.set(heavyPlan, true)
		mem := NewHeavyMemory()
		if _, err := newFw(DefaultPolicy(), mem).Decide(context.Background(), q11(1, 2, 3)); err == nil {
			t.Fatal("a failed EXPLAIN decided")
		}
		src.set(heavyPlan, false)
		mustDecide(t, newFw(DefaultPolicy(), mem), q11(1, 2, 3))
		if n := len(src.explained()); n != 2 {
			t.Errorf("%d EXPLAINs, want 2: a failed EXPLAIN is not remembered", n)
		}
	})
	t.Run("a cheap plan later does not undo a heavy one", func(t *testing.T) {
		// A cheap verdict is not written over a remembered heavy one: the
		// shape is not explained while it is remembered.
		src, newFw := startPlanSource(t, heavyPlan)
		mem := NewHeavyMemory()
		mustDecide(t, newFw(DefaultPolicy(), mem), q11(31, 45, 2000))
		src.set(cheapPlan, false)
		if d := mustDecide(t, newFw(DefaultPolicy(), mem), q11(10, 11, 1)); !d.ToCopy {
			t.Errorf("decision = %+v, want the remembered copy verdict", d)
		}
		if n := len(src.explained()); n != 1 {
			t.Errorf("%d EXPLAINs, want 1", n)
		}
	})
}

// A remembered verdict lasts heavyMemoryTTL; after it the shape is
// explained again.
func TestHeavyMemory_expires(t *testing.T) {
	src, newFw := startPlanSource(t, heavyPlan)
	mem := NewHeavyMemory()
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	mem.now = func() time.Time { return now }
	mustDecide(t, newFw(DefaultPolicy(), mem), q11(31, 45, 2000))
	now = now.Add(heavyMemoryTTL - time.Second)
	mustDecide(t, newFw(DefaultPolicy(), mem), q11(31, 45, 2000))
	if n := len(src.explained()); n != 1 {
		t.Fatalf("%d EXPLAINs within the TTL, want 1", n)
	}
	now = now.Add(time.Second)
	mustDecide(t, newFw(DefaultPolicy(), mem), q11(31, 45, 2000))
	if n := len(src.explained()); n != 2 {
		t.Errorf("%d EXPLAINs once the TTL passed, want 2", n)
	}
}

// What the shape blanks and routing reads is kept apart: a LIMIT of a few
// rows is always explained, and so is another database or another policy.
func TestHeavyMemory_whatIsNotShared(t *testing.T) {
	t.Run("a LIMIT of a few rows", func(t *testing.T) {
		// A plan that reads only its result: the copy's verdict carries an
		// estimate of the rows.
		src, newFw := startPlanSource(t, `{"query_block": {"cost_info": {"query_cost": "758990.00"}, "table": {"table_name": "t", "access_type": "ALL", "rows_examined_per_scan": 30000000, "filtered": 100}}}`)
		mem := NewHeavyMemory()
		// LIMIT 5000 is not a few rows: explained and remembered.
		first := mustDecide(t, newFw(DefaultPolicy(), mem), "SELECT a FROM t WHERE b > 5 LIMIT 5000")
		if !first.ToCopy || first.ResultRows != 5000 {
			t.Fatalf("first decision = %+v, want the copy with 5000 rows estimated", first)
		}
		// The same shape with LIMIT 10: its plan decides on the 10.
		mustDecide(t, newFw(DefaultPolicy(), mem), "SELECT a FROM t WHERE b > 7 LIMIT 10")
		if n := len(src.explained()); n != 2 {
			t.Errorf("%d EXPLAINs, want 2: a LIMIT of a few rows is explained whatever its shape's memory", n)
		}
		// LIMIT 9000000 is remembered, with no estimate of its own: the
		// 5000 was another statement's, and the copy's row cap must not
		// be held against it.
		again := mustDecide(t, newFw(DefaultPolicy(), mem), "SELECT a FROM t WHERE b > 7 LIMIT 9000000")
		if n := len(src.explained()); n != 2 {
			t.Errorf("%d EXPLAINs, want 2: LIMIT 9000000 is not a few rows, its shape is remembered", n)
		}
		if again.ResultRows != 0 {
			t.Errorf("remembered ResultRows = %d, want 0", again.ResultRows)
		}
	})
	t.Run("another database", func(t *testing.T) {
		src, newFw := startPlanSource(t, heavyPlan)
		mem := NewHeavyMemory()
		mustDecide(t, newFw(DefaultPolicy(), mem), q11(31, 45, 2000))
		f := newFw(DefaultPolicy(), mem)
		if err := f.UseDB(context.Background(), "other"); err != nil {
			t.Fatal(err)
		}
		mustDecide(t, f, q11(31, 45, 2000))
		if n := len(src.explained()); n != 2 {
			t.Errorf("%d EXPLAINs, want 2: the same text in another database names other tables", n)
		}
	})
	t.Run("another policy", func(t *testing.T) {
		src, newFw := startPlanSource(t, heavyPlan)
		mem := NewHeavyMemory()
		mustDecide(t, newFw(DefaultPolicy(), mem), q11(31, 45, 2000))
		mustDecide(t, newFw(Policy{CostThreshold: 1e9, ScanRows: 1e12}, mem), q11(31, 45, 2000))
		if n := len(src.explained()); n != 2 {
			t.Errorf("%d EXPLAINs, want 2: another threshold is another verdict", n)
		}
	})
	t.Run("names that differ only in case share a shape", func(t *testing.T) {
		// Routing only: the copy still answers or refuses the statement.
		src, newFw := startPlanSource(t, heavyPlan)
		mem := NewHeavyMemory()
		mustDecide(t, newFw(DefaultPolicy(), mem), q11(31, 45, 2000))
		mustDecide(t, newFw(DefaultPolicy(), mem), strings.ReplaceAll(q11(31, 45, 2000), "orders", "ORDERS"))
		if n := len(src.explained()); n != 1 {
			t.Errorf("%d EXPLAINs, want 1", n)
		}
	})
}

// The memory never holds more than heavyMemoryMax shapes.
func TestHeavyMemory_bounded(t *testing.T) {
	mem := NewHeavyMemory()
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	mem.now = func() time.Time { return now }
	d := Decision{ToCopy: true, Rule: RuleCost, Reason: "plan cost 758990 >= 10000"}
	for i := range heavyMemoryMax {
		mem.remember("db", fmt.Sprintf("select %d", i), DefaultPolicy(), d)
	}
	if n := len(mem.entries); n != heavyMemoryMax {
		t.Fatalf("%d shapes held, want %d", n, heavyMemoryMax)
	}
	// Writing a shape it holds again, when full, keeps the others.
	mem.remember("db", "select 0", DefaultPolicy(), d)
	if n := len(mem.entries); n != heavyMemoryMax {
		t.Errorf("rewriting a held shape when full left %d entries, want %d", n, heavyMemoryMax)
	}
	// Half of them expire: a new shape makes room by dropping those.
	now = now.Add(time.Minute)
	for i := range heavyMemoryMax / 2 {
		mem.remember("db", fmt.Sprintf("select %d", i), DefaultPolicy(), d)
	}
	now = now.Add(heavyMemoryTTL - time.Second)
	mem.remember("db", "select new", DefaultPolicy(), d)
	if n := len(mem.entries); n != heavyMemoryMax/2+1 {
		t.Errorf("after the expired went, %d entries, want %d", n, heavyMemoryMax/2+1)
	}
	// Full with nothing expired: it starts over, never past the bound.
	for i := range heavyMemoryMax + 10 {
		mem.remember("db", fmt.Sprintf("other %d", i), DefaultPolicy(), d)
		if n := len(mem.entries); n > heavyMemoryMax {
			t.Fatalf("after %d more shapes the memory holds %d, want at most %d", i+1, n, heavyMemoryMax)
		}
	}
}
