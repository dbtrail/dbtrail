package console

import (
	"context"
	"strconv"
	"testing"
	"time"
)

// The note a terminal client gets with each answer (#3435) says what SHOW
// ROUTER STATUS says of the same answer: the same instant, the same age in
// whole seconds, and nothing where the status says "unknown" or the copy did
// not answer.
func TestSQLOnCopy_lastAnswerAgeIsTheStatus_3435(t *testing.T) {
	ran := time.Date(2026, 10, 14, 14, 5, 22, 900_000_000, time.UTC)
	tail := time.Date(2026, 10, 14, 14, 3, 12, 0, time.UTC)
	cases := []struct {
		name  string
		a     copyAnswer
		known bool
	}{
		{name: "nothing yet"},
		{name: "mysql", a: copyAnswer{side: "mysql", ranAt: ran, allTailed: true, tailThrough: tail}},
		{name: "refused", a: copyAnswer{side: "refused"}},
		{name: "copy, every table with its tail", a: copyAnswer{side: "copy", ranAt: ran, allTailed: true, tailThrough: tail}, known: true},
		{name: "copy, ahead of the run (another clock): zero", a: copyAnswer{side: "copy", ranAt: tail.Add(-time.Minute), allTailed: true, tailThrough: tail}, known: true},
		{name: "copy, files not known", a: copyAnswer{side: "copy", ranAt: ran}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			q := &SQLOnCopy{}
			q.last.a = c.a
			through, age, known := q.LastAnswerAge(context.Background())
			if known != c.known {
				t.Fatalf("known = %v, want %v", known, c.known)
			}
			rows := map[string]string{}
			for _, p := range q.lastAnswerStatus(context.Background()) {
				rows[p[0]] = p[1]
			}
			if !known {
				if !through.IsZero() || age != 0 {
					t.Errorf("unknown, yet %v and %v", through, age)
				}
				return
			}
			if got := through.UTC().Format(time.RFC3339); got != rows["last_answer_indexed_through"] {
				t.Errorf("instant %s, the status says %s", got, rows["last_answer_indexed_through"])
			}
			if got := strconv.FormatInt(int64(age.Seconds()), 10); got != rows["last_answer_age_seconds"] {
				t.Errorf("age %s, the status says %s", got, rows["last_answer_age_seconds"])
			}
		})
	}
}
