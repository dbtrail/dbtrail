package pgshim

import (
	"strings"
	"testing"
)

// Grafana's $__timeFilter writes its bounds as RFC 3339 strings in UTC
// ('2026-03-02T10:00:00Z'). PostgreSQL reads the Z against a timestamp column
// by dropping it and against a timestamp with time zone as the UTC instant;
// an offset of zero is the same moment whether an engine drops it or applies
// it, so the copy answers it as PostgreSQL does. Any other offset, a zone's
// name, a time without seconds, or a literal not written as YYYY-MM-DD stays
// the source's.

func TestUTCLiteral(t *testing.T) {
	utc := map[string]string{
		"2026-03-02T10:00:00Z":          "2026-03-02T10:00:00",
		"2026-03-02T10:00:00z":          "2026-03-02T10:00:00",
		"2026-03-02 10:00:00Z":          "2026-03-02 10:00:00",
		"2026-03-02T10:00:00.123Z":      "2026-03-02T10:00:00.123",
		"2026-03-02T10:00:00.123456Z":   "2026-03-02T10:00:00.123456",
		"2026-03-02T10:00:00+00":        "2026-03-02T10:00:00",
		"2026-03-02T10:00:00+00:00":     "2026-03-02T10:00:00",
		"2026-03-02T10:00:00+0000":      "2026-03-02T10:00:00",
		"2026-03-02 23:59:59-00:00":     "2026-03-02 23:59:59",
		"2026-03-02T00:00:00.000000+00": "2026-03-02T00:00:00.000000",
	}
	for in, want := range utc {
		got, ok := utcLiteral(in)
		if !ok || got != want {
			t.Errorf("utcLiteral(%q) = %q, %v; want %q, true", in, got, ok, want)
		}
	}
	for _, in := range []string{
		"", "Z", "2026-03-02", "2026-03-02Z", "2026-03-02 Z", "2026-03-02T10:00:00",
		"2026-03-02T10:00Z", // no seconds: the copy refuses it zoned
		"2026-03-02T10:00:00+02", "2026-03-02T10:00:00-05:00", "2026-03-02T10:00:00+05:30",
		"2026-03-02T10:00:00+00:30", "2026-03-02T10:00:00+0001", "2026-03-02T10:00:00+00:00:01",
		"2026-03-02T10:00:00 Z", "2026-03-02T10:00:00 UTC", "2026-03-02T10:00:00UTC",
		"2026-03-02T10:00:00 Etc/UTC", "2026-03-02T10:00:00 America/Bogota",
		"2026-03-02T10:00:00.1234567Z", // a seventh decimal: rounded on one side, cut on the other
		"26-03-02T10:00:00Z", "2026-3-2T10:00:00Z", "2026-03-02T24:00:00Z", "2026-03-02T10:60:00Z",
		" 2026-03-02T10:00:00Z", "2026-03-02T10:00:00Z ", "2026-03-02T10:00:00ZZ",
		"2026-03-02T10:00:00Z\n", "2026-03-02\tT10:00:00Z",
	} {
		if got, ok := utcLiteral(in); ok {
			t.Errorf("utcLiteral(%q) = %q, true; want false", in, got)
		}
	}
}

func TestCopyScreen_grafanaTimeFilter(t *testing.T) {
	const o = "pgcmp_orders"
	copyOK := []string{
		// What Grafana 13 writes for $__timeFilter(placed_at), on a
		// timestamp and on a timestamp with time zone.
		`SELECT placed_at AS "time", qty FROM ` + o + ` WHERE placed_at BETWEEN '2026-03-02T00:00:00Z' AND '2026-03-03T10:00:00Z' ORDER BY 1`,
		`SELECT seen_at AS "time", qty FROM ` + o + ` WHERE seen_at BETWEEN '2026-03-02T00:00:00Z' AND '2026-03-03T10:00:00Z' ORDER BY 1`,
		`SELECT date_trunc('day', placed_at) AS "time", count(*) FROM ` + o + ` WHERE placed_at BETWEEN '2026-03-02T00:00:00.000Z' AND '2026-03-03T10:00:00.999Z' GROUP BY 1 ORDER BY 1`,
		`SELECT floor(extract(epoch from placed_at)/86400)*86400 AS "time", count(*) FROM ` + o + ` WHERE placed_at BETWEEN '2026-03-02T00:00:00Z' AND '2026-03-03T10:00:00Z' GROUP BY 1 ORDER BY 1`,
		// The same bounds with >=, <=, < and >, either side, and +00.
		`SELECT id FROM ` + o + ` WHERE placed_at >= '2026-03-02T00:00:00Z' AND placed_at < '2026-03-03T00:00:00Z'`,
		`SELECT id FROM ` + o + ` WHERE '2026-03-02T00:00:00Z' <= placed_at`,
		`SELECT id FROM ` + o + ` WHERE placed_at > '2026-03-02 00:00:00+00'`,
		`SELECT id FROM ` + o + ` WHERE placed_at = '2026-03-02 10:00:00+00:00'`,
		`SELECT id FROM ` + o + ` WHERE seen_at < '2026-03-02T10:00:00-00:00'`,
		// The column with its table, and quoted, as builders write it.
		`SELECT id FROM ` + o + ` o WHERE o.placed_at BETWEEN '2026-03-02T00:00:00Z' AND '2026-03-03T10:00:00Z'`,
		`SELECT id FROM ` + o + ` WHERE "placed_at" BETWEEN '2026-03-02T00:00:00Z' AND '2026-03-03T10:00:00Z'`,
		`SELECT id FROM public.` + o + ` WHERE "public"."` + o + `"."placed_at" >= '2026-03-02T00:00:00Z'`,
	}
	for _, q := range copyOK {
		if got := CopyScreen(q, routeTypes); got != "" {
			t.Errorf("%s:\n  sent to the source for %q, want the copy", q, got)
		}
	}
	toSource := map[string]string{
		// Another offset: PostgreSQL drops it against a timestamp, an engine
		// that applies it moves the bound (#3024).
		`SELECT id FROM ` + o + ` WHERE placed_at BETWEEN '2026-03-02T00:00:00+02:00' AND '2026-03-03T10:00:00Z'`: zonedCompareVeto,
		`SELECT id FROM ` + o + ` WHERE placed_at >= '2026-03-02T00:00:00-05:00'`:                                 zonedCompareVeto,
		`SELECT id FROM ` + o + ` WHERE placed_at >= '2026-03-02T00:00:00+05:30'`:                                 zonedCompareVeto,
		`SELECT id FROM ` + o + ` WHERE placed_at >= '2026-03-02 00:00:00 UTC'`:                                   zonedCompareVeto,
		`SELECT id FROM ` + o + ` WHERE placed_at >= '2026-03-02 00:00:00 America/Bogota'`:                        zonedCompareVeto,
		`SELECT id FROM ` + o + ` WHERE placed_at >= '2026-03-02T00:00Z'`:                                         zonedCompareVeto,
		// Quoted, the column is the same timestamp: the same refusal.
		`SELECT id FROM ` + o + ` WHERE "placed_at" >= '2026-03-02T00:00:00+02'`:                                       zonedCompareVeto,
		`SELECT id FROM ` + o + ` WHERE "placed_at" BETWEEN '2026-03-02T00:00:00+02' AND '2026-03-03T10:00:00Z'`:       zonedCompareVeto,
		`SELECT id FROM public.` + o + ` WHERE "public"."` + o + `"."placed_at" >= '2026-03-02 00:00:00 Europe/Paris'`: zonedCompareVeto,
		// A loose form of the date: the source's, Z or not.
		`SELECT id FROM ` + o + ` WHERE placed_at >= '26-03-02T00:00:00Z'`:  "",
		`SELECT id FROM ` + o + ` WHERE placed_at >= '2026-3-2T00:00:00Z'`:  "",
		`SELECT id FROM ` + o + ` WHERE "placed_at" >= '2026-3-2 00:00:00'`: looseTypedVeto,
		// A date column: PostgreSQL reads the date out of it, Z or not.
		`SELECT name FROM pgcmp_customers WHERE signup >= '2026-03-02T00:00:00Z'`: looseTypedVeto,
		// A time column.
		`SELECT id FROM ` + o + ` WHERE starts >= '2026-03-02T10:00:00Z'`: looseTypedVeto,
		// A typed literal with a zone stays the source's (#3024).
		`SELECT id FROM ` + o + ` WHERE placed_at >= TIMESTAMP '2026-03-02T00:00:00Z'`: zonedTypedVeto,
		// Text against a zoned string: compared as text by the source.
		`SELECT id FROM ` + o + ` WHERE note >= '2026-03-02T00:00:00Z'`: "text compared by order",
	}
	for q, why := range toSource {
		got := CopyScreen(q, routeTypes)
		if got == "" || !strings.Contains(got, why) {
			t.Errorf("%s:\n  got %q, want the source for %q", q, got, why)
		}
	}
}
