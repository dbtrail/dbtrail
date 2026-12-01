//go:build integration

package consoleapp

import (
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The fourteen reports of an analytics benchmark over a TPC-C schema
// (tplytics at commit b5f3430, each query's MySQL
// text with its parameters written in), run through the routed port and on
// the source over the same small data. Most divide (ROUND(100.0 * x /
// COUNT(*), 2) and the like): under routing those are the copy's since the
// copy divides as MySQL does, with MySQL's text and types. Q04 must be
// the copy's, without being let past any veto, and MySQL's answer to the
// byte, and so must Q13, whose period_start is a derived table's column
// (#2849), as an expensive statement. For every report the log
// says who answered it and why, and an answer the copy gave without being
// let past a veto must be MySQL's values (a plain INT column is a BIGINT
// on the copy, known and apart). Q01, Q02, Q06, Q08 and Q09 average a
// DECIMAL: the copy's as text, with MySQL's values, and MySQL's prepared
// (#3388).
func TestIntegrationSQLCompareTplyticsReports(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	tplyticsReports(t, srcDB, srcName, testutil.IntegrationDSN(srcName))
}

// The same against a MariaDB source.
func TestIntegrationSQLCompareTplyticsReportsMariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	tplyticsReports(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true")
}

func tplyticsReports(t *testing.T, srcDB *sql.DB, srcName, sourceDSN string) {
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)
	src := openRaw(t, withZone(sourceDSN, "+00:00"))

	base := time.Date(2026, 11, 26, 21, 0, 0, 0, time.UTC)
	const n = `\N`
	var district, item, customer, orders, orderLine, stock [][]string
	itoa := strconv.Itoa
	money := func(cents int) string {
		sign := ""
		if cents < 0 {
			sign, cents = "-", -cents
		}
		return fmt.Sprintf("%s%d.%02d", sign, cents/100, cents%100)
	}
	for i := 1; i <= 60; i++ {
		data := "plain item data"
		if i%7 == 0 {
			data = "item ORIGINAL data"
		}
		item = append(item, []string{itoa(i), itoa(1000 + i), "item" + itoa(i), money(100 + i*137%9900), data})
	}
	line := 0
	for w := 1; w <= 2; w++ {
		for i := 1; i <= 60; i++ {
			sd := "stock data"
			if (i+w)%5 == 0 {
				sd = "ORIGINAL stock"
			}
			stock = append(stock, []string{itoa(i), itoa(w), itoa(10 + (i*w*13)%90), itoa((i * 31 * w) % 500), sd})
		}
		for d := 1; d <= 3; d++ {
			district = append(district, []string{itoa(d), itoa(w), money(3000000 + w*12345 + d*678), "0." + fmt.Sprintf("%04d", (w*1000+d*137)%2000), "41"})
			for c := 1; c <= 12; c++ {
				credit := "GC"
				if c%4 == 0 {
					credit = "BC"
				}
				customer = append(customer, []string{itoa(c), itoa(d), itoa(w), "first" + itoa(c), "last" + itoa(c), credit,
					"0." + fmt.Sprintf("%04d", (c*311+d*17)%5000), money(-1000 + c*d*w*733)})
			}
			for o := 1; o <= 40; o++ {
				entry := base.Add(time.Duration(o*9+d*3+w) * time.Minute).Format("2006-01-02 15:04:05")
				carrier := itoa(1 + o%10)
				if o > 32 {
					carrier = n
				}
				cnt := 5 + (o*d+w)%6
				allLocal := "1"
				if o%6 == 0 {
					allLocal = "0"
				}
				orders = append(orders, []string{itoa(o), itoa(d), itoa(w), itoa(1 + (o*7+d)%12), entry, carrier, itoa(cnt), allLocal})
				for l := 1; l <= cnt; l++ {
					line++
					supply := w
					if allLocal == "0" && l == 1 {
						supply = 3 - w
					}
					delivery := entry
					if carrier == n {
						delivery = n
					}
					orderLine = append(orderLine, []string{itoa(o), itoa(d), itoa(w), itoa(l), itoa(1 + (o*l*7+d*w)%60), delivery,
						money(1 + (line*7919)%999999), itoa(supply), itoa(1 + (o+l)%10)})
				}
			}
		}
	}
	tables := createAndSnapshot(t, src, []struct {
		create string
		rows   [][]string
	}{
		{"CREATE TABLE district (d_id TINYINT NOT NULL, d_w_id INT NOT NULL, d_ytd DECIMAL(12,2), d_tax DECIMAL(4,4), d_next_o_id INT, PRIMARY KEY (d_w_id, d_id))", district},
		{"CREATE TABLE item (i_id INT NOT NULL PRIMARY KEY, i_im_id INT, i_name VARCHAR(24), i_price DECIMAL(5,2), i_data VARCHAR(50))", item},
		{"CREATE TABLE customer (c_id INT NOT NULL, c_d_id TINYINT NOT NULL, c_w_id INT NOT NULL, c_first VARCHAR(16), c_last VARCHAR(16), c_credit CHAR(2), c_discount DECIMAL(4,4), c_balance DECIMAL(12,2), PRIMARY KEY (c_w_id, c_d_id, c_id))", customer},
		{"CREATE TABLE orders (o_id INT NOT NULL, o_d_id TINYINT NOT NULL, o_w_id INT NOT NULL, o_c_id INT, o_entry_d DATETIME, o_carrier_id TINYINT, o_ol_cnt TINYINT, o_all_local TINYINT, PRIMARY KEY (o_w_id, o_d_id, o_id))", orders},
		{"CREATE TABLE order_line (ol_o_id INT NOT NULL, ol_d_id TINYINT NOT NULL, ol_w_id INT NOT NULL, ol_number TINYINT NOT NULL, ol_i_id INT, ol_delivery_d DATETIME, ol_amount DECIMAL(6,2), ol_supply_w_id INT, ol_quantity INT, PRIMARY KEY (ol_w_id, ol_d_id, ol_o_id, ol_number))", orderLine},
		{"CREATE TABLE stock (s_i_id INT NOT NULL, s_w_id INT NOT NULL, s_quantity INT, s_ytd INT, s_data VARCHAR(50), PRIMARY KEY (s_w_id, s_i_id))", stock},
	})
	port := newDivRoutedPort(t, srcName, sourceDSN, tables)

	winStart, winMid, winEnd := "'"+base.Format("2006-01-02 15:04:05")+"'", "'"+base.Add(3*time.Hour).Format("2006-01-02 15:04:05")+"'", "'"+base.Add(8*time.Hour).Format("2006-01-02 15:04:05")+"'"
	fill := strings.NewReplacer("{wh_lo}", "1", "{wh_hi}", "2", "{win_bucket}", "3600", "{win_start}", winStart, "{win_mid}", winMid, "{win_end}", winEnd,
		"{items_lo}", "1", "{items_hi}", "60", "{band}", "10", "{last}", "500", "{cover}", "3", "{min_support}", "2", "{min_qty}", "1",
		"{low}", "1000", "{high}", "6000", "{top}", "20")
	reports := []struct{ id, sql string }{
		{"Q01", strings.ReplaceAll(tplyticsQ01, "{order_by}", "orders_taken")},
		{"Q02", tplyticsQ02},
		{"Q03", tplyticsQ03},
		{"Q04", tplyticsQ04},
		{"Q05", strings.ReplaceAll(tplyticsQ05, "{metric}", "units")},
		{"Q06", tplyticsQ06},
		{"Q07", tplyticsQ07},
		{"Q08", tplyticsQ08},
		{"Q09", tplyticsQ09},
		{"Q10", tplyticsQ10},
		{"Q11", tplyticsQ11},
		{"Q12", strings.ReplaceAll(tplyticsQ12, "{metric}", "revenue")},
		{"Q13", tplyticsQ13},
		{"Q14", tplyticsQ14},
	}
	asText := func(dsn string) string { return strings.Replace(dsn, "parseTime=true", "parseTime=false", 1) }
	routedText := openRaw(t, asText(withZone(port.portDSN, "+00:00")))
	liveText := openRaw(t, asText(withZone(sourceDSN, "+00:00")))
	for _, r := range reports {
		stmt := fill.Replace(r.sql)
		if strings.Contains(stmt, "{") {
			t.Fatalf("%s: a parameter left in %s", r.id, stmt)
		}
		mark := heavyMark(t, port.srv, port.entID)
		got := scaledAnswer(routedText, stmt)
		added := mark()
		want := scaledAnswer(liveText, stmt)
		// The first statement also counts the session's own SET.
		added = strings.TrimSuffix(strings.TrimPrefix(added, "session_setting+"), "+session_setting")
		copyAnswered := added == "expensive_plan" || added == "tables_unchanged" || added == "heavy_on_copy"
		if copyAnswered && timestampFromUnixTime(version) {
			want = strings.Replace(want, "[TIMESTAMP/", "[DATETIME/", 1)
		}
		same := got == want
		// The values alone: a plain INT, TINYINT or CHAR column the copy
		// answers is declared BIGINT or VARCHAR (known, and not this test's).
		sameValues := typesLeftOut.ReplaceAllString(got, "") == typesLeftOut.ReplaceAllString(want, "")
		t.Logf("%s: answered by %s (%s), the same as MySQL's: %v, the same values: %v", r.id, map[bool]string{true: "the copy", false: "MySQL"}[copyAnswered], added, same, sameValues)
		if !same {
			t.Logf("%s:\n  routed %.1500s\n  live   %.1500s", r.id, got, want)
		}
		if strings.HasPrefix(got, "ERROR ") || strings.HasPrefix(want, "ERROR ") {
			t.Errorf("%s: routed %.300s / live %.300s", r.id, got, want)
			continue
		}
		if r.id == "Q04" {
			if added != "expensive_plan" && added != "tables_unchanged" {
				t.Errorf("%s: answered under %q, want the copy's, let past no veto", r.id, added)
			}
			if !same {
				t.Errorf("%s: not MySQL's answer to the byte", r.id)
			}
		}
		switch r.id {
		case "Q01", "Q02", "Q06", "Q08", "Q09":
			// Each averages a DECIMAL: the copy's average of it, with MySQL's
			// values (#3388). Prepared, an AVG in arithmetic is MySQL's.
			if added != "heavy_on_copy" || !sameValues {
				t.Errorf("%s: answered under %q, MySQL's values: %v; want the copy's answer, with MySQL's values", r.id, added, sameValues)
			}
			prepared := strings.Replace(stmt, " BETWEEN 1 ", " BETWEEN ? ", 1)
			if prepared == stmt {
				t.Fatalf("%s: no BETWEEN 1 to prepare", r.id)
			}
			mark := heavyMark(t, port.srv, port.entID)
			got := scaledAnswer(routedText, prepared, 1)
			if added, want := mark(), scaledAnswer(liveText, prepared, 1); got != want || added != "veto" && added != "copy_columns_differ" {
				t.Errorf("%s prepared, under %q:\n  routed %.1500s\n  live   %.1500s", r.id, added, got, want)
			}
		case "Q03":
			// It averages whole numbers: the copy's, as before.
			if added != "heavy_on_copy" || !sameValues {
				t.Errorf("%s: answered under %q, MySQL's values: %v; want the copy's answer, with MySQL's values", r.id, added, sameValues)
			}
		}
		if r.id == "Q13" {
			if added != "heavy_on_copy" || !same || !strings.HasPrefix(want, "[DATETIME/0 ") {
				t.Errorf("%s: answered under %q, MySQL's answer: %v; want the copy's, MySQL's to the byte, period_start a DATETIME with no fraction", r.id, added, same)
			}
			prepared := strings.Replace(stmt, "o_entry_d >= "+winStart, "o_entry_d >= ?", 1)
			if prepared == stmt {
				t.Fatalf("%s: no bound to prepare", r.id)
			}
			mark := heavyMark(t, port.srv, port.entID)
			got := scaledAnswer(routedText, prepared, strings.Trim(winStart, "'"))
			added, want := mark(), scaledAnswer(liveText, prepared, strings.Trim(winStart, "'"))
			t.Logf("%s prepared: under %s, the same as MySQL's: %v", r.id, added, got == want)
			if got != want || added != "veto" && added != "copy_columns_differ" {
				t.Errorf("%s prepared, under %q:\n  routed %.1500s\n  live   %.1500s", r.id, added, got, want)
			}
		}
		if copyAnswered && added != "heavy_on_copy" && !sameValues {
			t.Errorf("%s: the copy answered without being let past a veto, and not with MySQL's answer", r.id)
		}
	}
	for _, row := range port.srv.RouterNumbers().Servers[port.entID].Statements.Rows {
		t.Logf("statement table: %-5s %v %.160s", row.Side, row.Reasons, strings.Join(strings.Fields(row.Statement), " "))
	}
}

// The reports' MySQL text, as tplytics b5f3430 writes them
// (tplytics/queries/q*.toml, [sql] mysql, or its single text where it has
// one), parameters in braces.
const (
	tplyticsQ01 = `SELECT d_w_id                                                   AS w_id,
       SUM(d_next_o_id - 1)                                     AS orders_taken,
       SUM(d_ytd)                                               AS ytd_payments,
       ROUND(SUM(d_ytd) / NULLIF(SUM(d_next_o_id - 1), 0), 2)   AS payment_per_order,
       MAX(d_next_o_id) - MIN(d_next_o_id)                      AS district_spread,
       ROUND(100 * AVG(d_tax), 2)                               AS avg_tax_pct
FROM   district
WHERE  d_w_id BETWEEN {wh_lo} AND {wh_hi}
GROUP  BY d_w_id
ORDER  BY {order_by} DESC, w_id
LIMIT  {top}`
	tplyticsQ02 = `SELECT price_from,
       price_from + {band}                                        AS price_to,
       COUNT(*)                                                   AS items,
       ROUND(AVG(i_price), 2)                                     AS avg_price,
       SUM(is_original)                                           AS original_items,
       ROUND(100.0 * SUM(is_original) / COUNT(*), 2)              AS pct_original
FROM  (SELECT i_price,
              FLOOR(i_price / {band}) * {band}                    AS price_from,
              CASE WHEN i_data LIKE '%ORIGINAL%' THEN 1 ELSE 0 END AS is_original
       FROM   item
       WHERE  i_id BETWEEN {items_lo} AND {items_hi}) t
GROUP  BY price_from
ORDER  BY price_from`
	tplyticsQ03 = `SELECT ol_w_id                                                               AS w_id,
       COUNT(*)                                                              AS order_lines,
       SUM(CASE WHEN ol_delivery_d IS NULL THEN 1 ELSE 0 END)                AS pending_lines,
       SUM(CASE WHEN ol_delivery_d IS NULL THEN ol_amount ELSE 0 END)        AS pending_value,
       SUM(CASE WHEN ol_delivery_d IS NOT NULL THEN ol_amount ELSE 0 END)    AS delivered_value,
       ROUND(AVG(ol_quantity), 2)                                            AS avg_quantity,
       ROUND(100.0 * SUM(CASE WHEN ol_supply_w_id <> ol_w_id THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_remote_supply
FROM   order_line
WHERE  ol_w_id BETWEEN {wh_lo} AND {wh_hi}
GROUP  BY ol_w_id
ORDER  BY ol_w_id`
	tplyticsQ04 = `SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(o.o_entry_d) / {win_bucket}) * {win_bucket}) AS period_start,
       SUM(CASE WHEN ol.ol_number = 1 THEN 1 ELSE 0 END)            AS orders,
       COUNT(*)                                                     AS order_lines,
       SUM(ol.ol_amount)                                            AS revenue,
       ROUND(1.0 * COUNT(*) / NULLIF(SUM(CASE WHEN ol.ol_number = 1 THEN 1 ELSE 0 END), 0), 2) AS lines_per_order,
       ROUND(SUM(ol.ol_amount) / NULLIF(SUM(CASE WHEN ol.ol_number = 1 THEN 1 ELSE 0 END), 0), 2) AS avg_order_value,
       ROUND(100.0 * SUM(CASE WHEN ol.ol_supply_w_id <> ol.ol_w_id THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_remote_lines
FROM   orders o
JOIN   order_line ol ON ol.ol_w_id = o.o_w_id AND ol.ol_d_id = o.o_d_id AND ol.ol_o_id = o.o_id
WHERE  o.o_w_id BETWEEN {wh_lo} AND {wh_hi}
  AND  o.o_entry_d >= {win_start} AND o.o_entry_d < {win_end}
GROUP  BY 1
ORDER  BY 1`
	tplyticsQ05 = `SELECT i.i_id,
       i.i_name,
       i.i_price,
       SUM(ol.ol_quantity)              AS units,
       SUM(ol.ol_amount)                AS revenue,
       COUNT(*)                         AS order_lines,
       COUNT(DISTINCT ol.ol_w_id)       AS warehouses
FROM   district d
JOIN   order_line ol ON ol.ol_w_id = d.d_w_id AND ol.ol_d_id = d.d_id
                    AND ol.ol_o_id >= d.d_next_o_id - {last}
JOIN   item i ON i.i_id = ol.ol_i_id
WHERE  d.d_w_id BETWEEN {wh_lo} AND {wh_hi}
GROUP  BY i.i_id, i.i_name, i.i_price
ORDER  BY {metric} DESC, i.i_id
LIMIT  {top}`
	tplyticsQ06 = `WITH spend AS (
  SELECT o.o_w_id                                              AS w_id,
         o.o_d_id                                              AS d_id,
         o.o_c_id                                              AS c_id,
         SUM(CASE WHEN ol.ol_number = 1 THEN 1 ELSE 0 END)     AS orders,
         SUM(ol.ol_amount)                                     AS amount
  FROM   orders o
  JOIN   order_line ol ON ol.ol_w_id = o.o_w_id AND ol.ol_d_id = o.o_d_id AND ol.ol_o_id = o.o_id
  WHERE  o.o_w_id BETWEEN {wh_lo} AND {wh_hi}
    AND  o.o_entry_d >= {win_start} AND o.o_entry_d < {win_end}
  GROUP  BY o.o_w_id, o.o_d_id, o.o_c_id
), segmented AS (
  SELECT c.c_credit,
         CASE WHEN s.amount IS NULL    THEN '0: inactive'
              WHEN s.amount < {low}    THEN '1: low'
              WHEN s.amount < {high}   THEN '2: medium'
              ELSE                          '3: high' END    AS segment,
         s.orders, s.amount, c.c_discount
  FROM   customer c
  LEFT   JOIN spend s ON s.w_id = c.c_w_id AND s.d_id = c.c_d_id AND s.c_id = c.c_id
  WHERE  c.c_w_id BETWEEN {wh_lo} AND {wh_hi}
)
SELECT c_credit                                      AS credit,
       segment,
       COUNT(*)                                      AS customers,
       COALESCE(SUM(orders), 0)                      AS orders,
       COALESCE(SUM(amount), 0)                      AS revenue,
       ROUND(AVG(amount), 2)                         AS avg_spend,
       ROUND(100 * AVG(c_discount), 2)               AS avg_discount_pct
FROM   segmented
GROUP  BY c_credit, segment
ORDER  BY c_credit, segment`
	tplyticsQ07 = `WITH spend AS (
  SELECT o.o_w_id                                              AS w_id,
         o.o_d_id                                              AS d_id,
         o.o_c_id                                              AS c_id,
         SUM(CASE WHEN ol.ol_number = 1 THEN 1 ELSE 0 END)     AS orders,
         SUM(ol.ol_amount)                                     AS amount
  FROM   orders o
  JOIN   order_line ol ON ol.ol_w_id = o.o_w_id AND ol.ol_d_id = o.o_d_id AND ol.ol_o_id = o.o_id
  WHERE  o.o_w_id BETWEEN {wh_lo} AND {wh_hi}
    AND  o.o_entry_d >= {win_start} AND o.o_entry_d < {win_end}
  GROUP  BY o.o_w_id, o.o_d_id, o.o_c_id
), ranked AS (
  SELECT s.*,
         ROW_NUMBER() OVER (PARTITION BY s.w_id, s.d_id ORDER BY s.amount DESC, s.c_id) AS rnk,
         SUM(s.amount) OVER (PARTITION BY s.w_id, s.d_id)                                AS district_amount
  FROM   spend s
)
SELECT r.w_id, r.d_id, r.rnk,
       r.c_id,
       c.c_first, c.c_last, c.c_credit,
       r.orders,
       r.amount,
       ROUND(100.0 * r.amount / NULLIF(r.district_amount, 0), 2)   AS pct_of_district
FROM   ranked r
JOIN   customer c ON c.c_w_id = r.w_id AND c.c_d_id = r.d_id AND c.c_id = r.c_id
WHERE  r.rnk <= {top}
ORDER  BY r.w_id, r.d_id, r.rnk
LIMIT  500`
	tplyticsQ08 = `WITH early AS (
  SELECT o_w_id AS w_id, o_d_id AS d_id, o_c_id AS c_id, COUNT(*) AS orders
  FROM   orders
  WHERE  o_w_id BETWEEN {wh_lo} AND {wh_hi}
    AND  o_entry_d >= {win_start} AND o_entry_d < {win_mid}
  GROUP  BY o_w_id, o_d_id, o_c_id
), flagged AS (
  SELECT e.*,
         CASE WHEN EXISTS (SELECT 1 FROM orders o2
                           WHERE  o2.o_w_id = e.w_id AND o2.o_d_id = e.d_id AND o2.o_c_id = e.c_id
                             AND  o2.o_entry_d >= {win_mid} AND o2.o_entry_d < {win_end})
              THEN 0 ELSE 1 END AS churned
  FROM   early e
)
SELECT f.w_id,
       COUNT(*)                                                        AS early_customers,
       SUM(f.churned)                                                  AS churned,
       ROUND(100.0 * SUM(f.churned) / COUNT(*), 2)                     AS churn_pct,
       ROUND(AVG(CASE WHEN f.churned = 1 THEN f.orders END), 2)        AS early_orders_churned,
       ROUND(AVG(CASE WHEN f.churned = 0 THEN f.orders END), 2)        AS early_orders_retained,
       ROUND(AVG(CASE WHEN f.churned = 1 THEN c.c_balance END), 2)     AS avg_balance_churned,
       ROUND(AVG(CASE WHEN f.churned = 0 THEN c.c_balance END), 2)     AS avg_balance_retained
FROM   flagged f
JOIN   customer c ON c.c_w_id = f.w_id AND c.c_d_id = f.d_id AND c.c_id = f.c_id
GROUP  BY f.w_id
ORDER  BY churn_pct DESC, f.w_id
LIMIT  {top}`
	tplyticsQ09 = `WITH order_totals AS (
  SELECT o.o_w_id, o.o_d_id, o.o_id, o.o_ol_cnt, o.o_all_local,
         SUM(ol.ol_amount) AS total
  FROM   orders o
  JOIN   order_line ol ON ol.ol_w_id = o.o_w_id AND ol.ol_d_id = o.o_d_id AND ol.ol_o_id = o.o_id
  WHERE  o.o_w_id BETWEEN {wh_lo} AND {wh_hi}
    AND  o.o_entry_d >= {win_start} AND o.o_entry_d < {win_end}
  GROUP  BY o.o_w_id, o.o_d_id, o.o_id, o.o_ol_cnt, o.o_all_local
), deciles AS (
  SELECT t.*, NTILE(10) OVER (ORDER BY t.total) AS decile
  FROM   order_totals t
)
SELECT decile,
       COUNT(*)                                                         AS orders,
       MIN(total)                                                       AS min_value,
       MAX(total)                                                       AS max_value,
       ROUND(AVG(total), 2)                                             AS avg_value,
       ROUND(AVG(o_ol_cnt), 2)                                          AS avg_lines,
       ROUND(100.0 * SUM(total) / NULLIF(SUM(SUM(total)) OVER (), 0), 2) AS pct_of_revenue,
       ROUND(100.0 * SUM(CASE WHEN o_all_local = 0 THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_with_remote
FROM   deciles
GROUP  BY decile
ORDER  BY decile`
	tplyticsQ10 = `WITH demand AS (
  SELECT ol.ol_supply_w_id      AS w_id,
         ol.ol_i_id             AS i_id,
         SUM(ol.ol_quantity)    AS units,
         COUNT(*)               AS order_lines
  FROM   district d
  JOIN   order_line ol ON ol.ol_w_id = d.d_w_id AND ol.ol_d_id = d.d_id
                      AND ol.ol_o_id >= d.d_next_o_id - {last}
  WHERE  d.d_w_id BETWEEN {wh_lo} AND {wh_hi}
  GROUP  BY ol.ol_supply_w_id, ol.ol_i_id
)
SELECT dm.w_id,
       dm.i_id,
       i.i_name,
       i.i_price,
       s.s_quantity                                   AS on_hand,
       dm.units                                       AS recent_demand,
       dm.order_lines,
       ROUND(1.0 * s.s_quantity / dm.units, 2)        AS cover_ratio,
       dm.units * i.i_price                           AS demand_value
FROM   demand dm
JOIN   stock s ON s.s_w_id = dm.w_id AND s.s_i_id = dm.i_id
JOIN   item  i ON i.i_id = dm.i_id
WHERE  s.s_quantity < dm.units * {cover}
ORDER  BY cover_ratio, demand_value DESC, dm.w_id, dm.i_id
LIMIT  {top}`
	tplyticsQ11 = `WITH basket AS (
  SELECT DISTINCT ol.ol_w_id AS w_id, ol.ol_d_id AS d_id, ol.ol_o_id AS o_id, ol.ol_i_id AS i_id
  FROM   district d
  JOIN   order_line ol ON ol.ol_w_id = d.d_w_id AND ol.ol_d_id = d.d_id
                      AND ol.ol_o_id >= d.d_next_o_id - {last}
  WHERE  d.d_w_id BETWEEN {wh_lo} AND {wh_hi}
), item_orders AS (
  SELECT i_id, COUNT(*) AS n FROM basket GROUP BY i_id
), total AS (
  SELECT COUNT(*) AS n FROM (SELECT DISTINCT w_id, d_id, o_id FROM basket) o
), pairs AS (
  SELECT a.i_id AS item_a, b.i_id AS item_b, COUNT(*) AS together
  FROM   basket a
  JOIN   basket b ON b.w_id = a.w_id AND b.d_id = a.d_id AND b.o_id = a.o_id AND b.i_id > a.i_id
  GROUP  BY a.i_id, b.i_id
  HAVING COUNT(*) >= {min_support}
)
SELECT p.item_a,
       ia_item.i_name                                                AS name_a,
       p.item_b,
       ib_item.i_name                                                AS name_b,
       p.together,
       ia.n                                                          AS orders_with_a,
       ib.n                                                          AS orders_with_b,
       ROUND(100.0 * p.together / t.n, 4)                            AS support_pct,
       ROUND(1.0 * p.together / ia.n, 3)                             AS confidence_a_b,
       ROUND(1.0 * p.together * t.n / (ia.n * ib.n), 1)              AS lift
FROM   pairs p
JOIN   item_orders ia ON ia.i_id = p.item_a
JOIN   item_orders ib ON ib.i_id = p.item_b
JOIN   item ia_item   ON ia_item.i_id = p.item_a
JOIN   item ib_item   ON ib_item.i_id = p.item_b
CROSS  JOIN total t
ORDER  BY p.together DESC, lift DESC, p.item_a, p.item_b
LIMIT  {top}`
	tplyticsQ12 = `SELECT ol_supply_w_id                                                          AS supply_w_id,
       COUNT(*)                                                                AS order_lines,
       SUM(ol_quantity)                                                        AS units,
       SUM(ol_amount)                                                          AS revenue,
       ROUND(100.0 * SUM(CASE WHEN ol_supply_w_id <> ol_w_id THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_shipped_remote,
       ROUND(100.0 * SUM(CASE WHEN ol_delivery_d IS NULL THEN 1 ELSE 0 END) / COUNT(*), 2)    AS pct_pending,
       COUNT(DISTINCT ol_i_id)                                                 AS distinct_items
FROM   order_line
WHERE  ol_quantity >= {min_qty}
GROUP  BY ol_supply_w_id
ORDER  BY {metric} DESC, supply_w_id
LIMIT  {top}`
	tplyticsQ13 = `SELECT period_start,
       orders,
       order_lines,
       ROUND(1.0 * order_lines / orders, 2)                     AS lines_per_order,
       ROUND(100.0 * remote_orders / orders, 2)                 AS pct_remote_orders,
       ROUND(100.0 * delivered_orders / orders, 2)              AS pct_delivered,
       active_warehouses,
       SUM(orders) OVER (ORDER BY period_start)                 AS running_orders
FROM  (SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(o_entry_d) / {win_bucket}) * {win_bucket}) AS period_start,
              COUNT(*)                                                      AS orders,
              SUM(o_ol_cnt)                                                 AS order_lines,
              SUM(CASE WHEN o_all_local = 0 THEN 1 ELSE 0 END)              AS remote_orders,
              SUM(CASE WHEN o_carrier_id IS NOT NULL THEN 1 ELSE 0 END)     AS delivered_orders,
              COUNT(DISTINCT o_w_id)                                        AS active_warehouses
       FROM   orders
       WHERE  o_entry_d >= {win_start} AND o_entry_d < {win_end}
       GROUP  BY 1) b
ORDER  BY period_start`
	tplyticsQ14 = `WITH demand AS (
  SELECT ol_i_id AS i_id, SUM(ol_quantity) AS units, COUNT(*) AS order_lines,
         SUM(CASE WHEN ol_delivery_d IS NULL THEN ol_quantity ELSE 0 END) AS pending_units
  FROM   order_line
  WHERE  ol_quantity >= {min_qty}
  GROUP  BY ol_i_id
), supply AS (
  SELECT s_i_id AS i_id, SUM(s_quantity) AS on_hand, SUM(s_ytd) AS shipped_ytd,
         SUM(CASE WHEN s_data LIKE '%ORIGINAL%' THEN 1 ELSE 0 END) AS brand_warehouses
  FROM   stock
  GROUP  BY s_i_id
)
SELECT i.i_id, i.i_name, i.i_price,
       d.units, d.order_lines, d.pending_units,
       s.on_hand, s.shipped_ytd, s.brand_warehouses,
       ROUND(1.0 * s.on_hand / d.units, 3) AS cover_ratio
FROM   demand d
JOIN   supply s ON s.i_id = d.i_id
JOIN   item i   ON i.i_id = d.i_id
ORDER  BY cover_ratio, d.units DESC, i.i_id
LIMIT  {top}`
)
