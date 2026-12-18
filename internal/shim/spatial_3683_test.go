package shim

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// A statement that calls a MySQL spatial function is MySQL's under the
// spatial veto (#3683), sent as text or prepared, however expensive its
// plan: the copy is never asked, the plan is not asked for, and the reason
// the port logs for the forward names the veto.
func TestRouter_spatialCallStaysOnMySQL(t *testing.T) {
	for _, c := range []struct {
		stmt     string
		prepared bool
	}{
		{"SELECT ST_AsText(g) FROM t", false},
		{"SELECT id, ST_SRID(g) FROM t WHERE k LIKE 'x%'", false},
		{"WITH c AS (SELECT ST_AsWKB(g) AS w FROM t) SELECT w FROM c", false},
		{"SELECT id FROM t WHERE MBRContains(g, Point(1, 2))", false},
		{"SELECT ST_AsText(g) FROM t WHERE id > ?", true},
		{"SELECT id FROM (SELECT id, ST_SRID(g) AS s FROM t WHERE k = ?) d", true},
		{"SELECT CAST(g AS POINT) FROM t", false},
		{"SELECT CONVERT(g, POLYGON) FROM t WHERE k = ?", true},
		{"SELECT AsText(g), GLength(g) FROM t", false},
	} {
		var logs bytes.Buffer
		h := NewHandler(nil, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		f := copyAnswer()
		h.BindFreeSQL(f)
		r := heavyPlan()
		var observed []string
		h.BindRouter(r, RouterConfig{MaxCopyAge: time.Minute,
			Observe: func(side RouteSide, reason RouteReason) {
				observed = append(observed, string(side)+"/"+string(reason))
			}})
		var err error
		if c.prepared {
			var ctx any
			if _, _, ctx, err = h.HandleStmtPrepare(c.stmt); err == nil {
				_, err = h.HandleStmtExecute(ctx, "", []any{int64(1)})
			}
		} else {
			_, err = h.HandleQuery(c.stmt)
		}
		plans := len(r.explained)
		for _, s := range r.prepared {
			plans += len(s.decided)
		}
		if err != nil || f.calls != 0 || len(r.forwarded)+executions(r) != 1 || plans != 0 {
			t.Errorf("%s: err %v, copy %d, mysql %d, plans %d; want MySQL's answer, no plan", c.stmt, err, f.calls, len(r.forwarded)+executions(r), plans)
		}
		if len(observed) != 1 || observed[0] != "mysql/veto" {
			t.Errorf("%s: observed %v, want mysql/veto", c.stmt, observed)
		}
		if want := `reason="veto: spatial function or cast to a spatial type (ST_*, Point, MBR*, CAST AS POINT, ...): answered by the source`; !strings.Contains(logs.String(), want) {
			t.Errorf("%s: the forward's reason is not the spatial veto; log:\n%s", c.stmt, logs.String())
		}
	}
}
