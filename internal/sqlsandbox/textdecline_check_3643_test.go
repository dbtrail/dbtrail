package sqlsandbox

import (
	"context"
	"errors"
	"testing"
)

// #3643: a decline the checks at the end of the views script raised says so
// (QueryError.Check), so the console can remember it by its check; the same
// text raised by the statement itself, which a client can write with
// error('...'), is not one. And a remembered decline, raised over a condition
// that holds without reading anything, fails the statement with the very
// text the read raised.
func TestDeclineSQL_checkMark_3643(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	const what = "a value in shop.orders (status) that the copy compares another way than MySQL"
	run := func(sqlText, checks string) error {
		t.Helper()
		job := f.job(sqlText)
		job.ViewsSQL += checks
		_, err := r.Run(context.Background(), job)
		return err
	}

	read := run("SELECT id FROM shop.orders", DeclineSQL(`EXISTS (SELECT 1 FROM "shop"."orders" WHERE "status" = 'paid')`, what))
	var q *QueryError
	if !errors.As(read, &q) || !q.Check || !DeclinedValue(read) || !DeclinedBy(read, what) {
		t.Fatalf("a check that found a value: %v (%T, %+v), want a decline marked as the checks'", read, read, q)
	}
	if DeclinedBy(read, what+" and more") {
		t.Errorf("DeclinedBy matched another check's text")
	}

	forced := run("SELECT id FROM shop.orders", DeclineSQL("true", what))
	if forced == nil || forced.Error() != read.Error() || !DeclinedBy(forced, what) {
		t.Errorf("a decline raised without a read:\n got %v\nwant %v", forced, read)
	}

	// Two checks: the first finds nothing, the second a value. The decline
	// is the second's, marked as the checks'.
	two := run("SELECT id FROM shop.orders",
		DeclineSQL(`EXISTS (SELECT 1 FROM "shop"."orders" WHERE "status" = 'none')`, "first")+DeclineSQL("true", what))
	if !DeclinedBy(two, what) || DeclinedBy(two, "first") {
		t.Errorf("the second of two checks: %v", two)
	}

	own := run("SELECT error('"+what+" "+valueDeclinedMark+"')", "")
	if !errors.As(own, &q) || q.Check || DeclinedBy(own, what) {
		t.Errorf("the statement's own error('...') with a check's text: %v (%+v), want it not marked as the checks'", own, q)
	}
	if !DeclinedValue(own) {
		t.Errorf("the statement's own error('...') is no longer a DeclinedValue: %v", own)
	}

	// A check that cannot run fails as the checks' and is no decline.
	broken := run("SELECT id FROM shop.orders", DeclineSQL(`EXISTS (SELECT 1 FROM "shop"."orders" WHERE regexp_matches("no_such", 'x'))`, what))
	if !errors.As(broken, &q) || !q.Check || DeclinedBy(broken, what) {
		t.Errorf("a check that cannot run: %v (%+v)", broken, q)
	}
}
