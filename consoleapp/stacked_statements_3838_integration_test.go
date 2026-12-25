//go:build integration

package consoleapp

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// An ALTER TABLE ... ADD COLUMN, a row changed, and a second statement on
// the same column, all written while capture is stopped (#3838), on the real
// capture. The snapshot capture takes when it reads the ADD shows the source
// as it is then, after the second statement, so it gives the column the
// later type. A reader of the row's changes must not turn the value into
// another one with that type: it answers the value the row had, or leaves it
// as the index stores it and says it could not be typed.
func TestIntegrationColumnChangedAgainBeforeItsAddWasRead_3838(t *testing.T) {
	for _, c := range []struct {
		name, add, again, val string
		// What the index stores for the value, when the reader cannot do
		// better than leave it.
		stored string
	}{
		{"varchar then text", "ADD COLUMN memo VARCHAR(40) NULL", "MODIFY memo TEXT NULL", "'beef'", "beef"},
		{"text then varchar", "ADD COLUMN memo TEXT NULL", "MODIFY memo VARCHAR(40) NULL", "'hello'", "aGVsbG8="},
		{"enum then reordered", "ADD COLUMN memo ENUM('a','b') NULL", "MODIFY memo ENUM('b','a') NULL", "'a'", "1"},
		// A second statement on another column: the first one's type stands.
		{"text then another column", "ADD COLUMN memo TEXT NULL", "MODIFY val VARCHAR(60) NOT NULL", "'hello'", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRereadRig(t)
			r.captured(t)
			// A snapshot's time is rounded to the second.
			time.Sleep(1100 * time.Millisecond)
			if err := r.capture.Stop(context.Background(), r.ent.ID); err != nil {
				t.Fatalf("stop the capture: %v", err)
			}
			testutil.MustExec(t, r.src, "ALTER TABLE orders "+c.add)
			testutil.MustExec(t, r.src, "UPDATE orders SET memo = "+c.val+" WHERE id = 3")
			var want string
			if err := r.src.QueryRow("SELECT CAST(memo AS CHAR) FROM orders WHERE id = 3").Scan(&want); err != nil {
				t.Fatal(err)
			}
			testutil.MustExec(t, r.src, "ALTER TABLE orders "+c.again)
			time.Sleep(2 * time.Second)
			if err := r.capture.Start(r.ctx, r.ent); err != nil {
				t.Fatalf("start the capture again: %v", err)
			}
			r.captured(t)
			rows, err := query.New(r.index).Fetch(r.ctx, query.Options{Schema: r.srcName, Table: "orders", PKValues: "3"})
			if err != nil || len(rows) == 0 {
				t.Fatalf("the changes of row 3: %d, %v", len(rows), err)
			}
			reconstruct.MapEventEnumLabels(r.index, nil, r.srcName, "orders", rows)
			typed := reconstruct.DecodeEventBinaries(r.index, r.srcName, "orders", rows)
			got := rows[len(rows)-1].RowAfter["memo"]
			if b, ok := got.([]byte); ok {
				got = string(b)
			}
			s := fmt.Sprint(got)
			switch {
			case s == want:
			case c.stored != "" && s == c.stored && !typed:
			default:
				t.Errorf("memo read from the index = %q (typed %v), the row had %q and the index stores %q", s, typed, want, c.stored)
			}
		})
	}
}
