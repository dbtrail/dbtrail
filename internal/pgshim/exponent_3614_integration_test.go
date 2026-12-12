//go:build integration

package pgshim

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestWriteExponents_samePostgreSQLValue_3614 holds writeExponents to a real
// PostgreSQL: each number with an exponent, alone and in the expressions a
// dashboard writes it in, is the same value of the same type, written the
// same way, as the text writeExponents makes of it. A whole number in place
// of the numeric would change 7 / 2e0 from 3.5000000000000000 to 3.
func TestWriteExponents_samePostgreSQLValue_3614(t *testing.T) {
	dsn := testutil.SkipIfNoPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	pg, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close(ctx)

	nums := []string{"2.592e+06", "1e5", "1E5", "1.5e-3", "1.50e1", "1.5e1", "0.00e3", ".5e1", ".5e-1", "5.e2", "0e0",
		"1e-0", "1e-1", "123.456e1", "00012e1", "0.0e-2", "8.64e+04", "3.6e+03", "6e+04", "1e16", "1e-15"}
	shapes := []string{
		"%s",
		"7 / %s",
		"%s * 3",
		"%s + 1",
		"round(%s, 2)",
		"floor(extract(epoch from timestamp '2024-12-01 05:06:07')/%s)*%s",
		"floor(extract(epoch from timestamptz '2024-12-01 05:06:07+00')/%s)*%s",
	}
	for _, n := range nums {
		w, ok := exponentToDecimal(n)
		if !ok {
			t.Fatalf("%s: not written", n)
		}
		zero := strings.Trim(w, "0.") == ""
		for _, shape := range shapes {
			if zero && strings.Contains(shape, "/") {
				// A division by zero is PostgreSQL's error both ways.
				continue
			}
			orig := strings.ReplaceAll(shape, "%s", n)
			written := writeExponents("SELECT " + orig)
			if want := "SELECT " + strings.ReplaceAll(shape, "%s", w); written != want {
				t.Fatalf("%s: written %q, want %q", orig, written, want)
			}
			q := "SELECT (" + orig + ")::text, pg_typeof(" + orig + ")::text, (" + strings.TrimPrefix(written, "SELECT ") + ")::text, pg_typeof(" + strings.TrimPrefix(written, "SELECT ") + ")::text"
			res, err := pg.Exec(ctx, q).ReadAll()
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			if len(res) != 1 || res[0].Err != nil || len(res[0].Rows) != 1 {
				t.Fatalf("%s: %+v", q, res)
			}
			row := res[0].Rows[0]
			if string(row[0]) != string(row[2]) || string(row[1]) != string(row[3]) {
				t.Errorf("%s: PostgreSQL reads %s (%s), and %s (%s) as written for the copy", orig, row[0], row[1], row[2], row[3])
			}
		}
	}
}
