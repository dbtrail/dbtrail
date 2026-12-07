package sqlsandbox

import "regexp"

// AvgRefusal starts every refusal of avgMacros. The routing port reads it to
// tell such a refusal from a fault of the copy, and sends the statement to
// MySQL under AVG's veto. AvgRefusalDigits is about the digits: an argument
// with more than 14 decimals, or a sum of more than 33 digits.
const (
	AvgRefusal       = "the copy cannot average this as MySQL does"
	avgRefusalType   = AvgRefusal + ": its argument is of a type the copy does not average"
	avgRefusalCut    = AvgRefusal + ": MySQL 8 and MySQL 9 print an AVG(DISTINCT) of 5 or 14 decimals otherwise"
	AvgRefusalDigits = AvgRefusal + ": the argument of an AVG has more than 14 decimals, or its sum more than 33 digits"
)

// avgMacros are MySQL's AVG for the copy (#2920, #3388), the MySQL port's
// spelling of AVG(x) and AVG(DISTINCT x) (readrouter.CopyOptions.MySQLAvg),
// with routing and, since #3515, without.
// DuckDB's avg is a DOUBLE: AVG of 1, 2 and 4 is 2.3333333333333335 there and
// the DECIMAL 2.3333 on MySQL, and DuckDB divides a DECIMAL as a DOUBLE too.
// So the average of whole numbers and of DECIMALs is computed with whole
// numbers only, over the count n and the exact sum s, whose decimals are k (0
// over whole numbers, the argument's over a DECIMAL):
//
//   - the sum as a 128-bit integer U of its last decimal (DuckDB sums whole
//     numbers as one and a DECIMAL as a DECIMAL(38, k), exactly; the integer
//     is read from its text without the point);
//   - |U| times 10^4 divided by n, rounded half away from zero as MySQL
//     rounds it (one 1 among 32 rows is 0.0313, one -1 -0.0313):
//     (2 * |U| * 10^4 + n) // (2 * n), with the sum's sign. MySQL works a
//     quotient out to 9 decimals or a multiple of it and cuts it there
//     (mysqldiv.go), so at k = 5 and k = 14, where it prints all of those,
//     the quotient is cut and not rounded: n is then left out of the sum.
//     MySQL 9.7 rounds an AVG(DISTINCT) there, so that one is refused
//     (avgRefusalCut);
//   - that whole number times 10^-(k+4), a DECIMAL(38, k+4): MySQL's type and
//     scale under div_precision_increment 4, the only value the routing port
//     lets reach the copy.
//
// Over a DOUBLE or a FLOAT column it is the sum over the count, a DOUBLE as MySQL's;
// the last digits may differ, since a sum of DOUBLEs depends on the order of its
// rows on both sides.
//
// No row, or NULLs only, is NULL, as on MySQL. A sum past 8.4e33 of its last
// decimal is refused (AvgRefusalDigits) and one past 128 bits is DuckDB's own
// error, never a wrapped number (TestAvgMacros_overflow_2920); the router
// sends a statement the copy errored on to MySQL. No BIGINT column reaches
// either in fewer than about 10^15 rows.
//
// The type of the argument is read in the engine (_bintrail_avg_check):
// anything but a whole number, a BOOLEAN, a DECIMAL of up to 14 decimals, a
// DOUBLE or a FLOAT (text, a date) fails the statement with AvgRefusal while
// the engine prepares it, before any row (#3388). That happens there because
// the check is the second argument of a round(), as in divMacros; what it adds
// is nothing. It is inside the count, which _bintrail_avg_of names first, so
// that it is what fails, not the sum. The x IS NULL before it changes no
// answer: without it the engine does not create the macro, whose round() it
// would read with x's type not known yet. In _bintrail_avg_of the n IS NULL
// is there for that too, and what is worked out of s is worked out of its
// text, so that it can be written over a DOUBLE as well; which branch is the
// answer is settled as the statement is prepared. The CASE is a DOUBLE over a
// DOUBLE and a DECIMAL(38, k+4) over the rest because the DOUBLE branch is cast
// to the type of the sum times a DECIMAL of 4 decimals.
//
// The router writes one of three (readrouter's avgSources), and m is which:
// _bintrail_avg over a column takes them all ('any'); _bintrail_avg_exact over
// an expression refuses a FLOAT and a DOUBLE ('exact'), since the copy computes
// f * 2 over a FLOAT in single precision and MySQL as a DOUBLE, and a SUM of it
// is a DOUBLE; _bintrail_avg_int, where the type the copy gives the argument
// may not be MySQL's, takes whole numbers and BOOLEANs alone ('int').
//
// Installed after divMacros, whose _bintrail_div_unit they use, for a client
// that writes MySQL (Session.MySQLClock) and a statement that calls one; TEMP,
// as they are. A macro takes no DISTINCT, so AVG(DISTINCT x) has one of its
// own.
const avgMacros = `CREATE OR REPLACE TEMP MACRO _bintrail_avg_check(x, m) AS (
  CASE WHEN typeof(x) IN ('TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'HUGEINT', 'UTINYINT', 'USMALLINT', 'UINTEGER', 'UBIGINT', 'BOOLEAN') THEN 0
  WHEN m <> 'int' AND typeof(x) LIKE 'DECIMAL(%' THEN
    CASE WHEN CAST(regexp_extract(typeof(x), ',([0-9]+)[)]$', 1) AS INTEGER) <= 14 THEN 0 ELSE CAST('` + AvgRefusalDigits + `' AS INTEGER) END
  WHEN m = 'any' AND typeof(x) IN ('DOUBLE', 'FLOAT') THEN 0
  ELSE CAST('` + avgRefusalType + `' AS INTEGER) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_check_distinct(x, m) AS (
  CASE WHEN m <> 'int' AND typeof(x) LIKE 'DECIMAL(%' AND regexp_extract(typeof(x), ',([0-9]+)[)]$', 1) IN ('5', '14') THEN CAST('` + avgRefusalCut + `' AS INTEGER)
  ELSE _bintrail_avg_check(x, m) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_arg(x, m) AS (
  CASE WHEN x IS NULL THEN NULL WHEN round(CAST(0 AS DECIMAL(1,0)), _bintrail_avg_check(x, m)) = 0 THEN x END
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_arg_distinct(x, m) AS (
  CASE WHEN x IS NULL THEN NULL WHEN round(CAST(0 AS DECIMAL(1,0)), _bintrail_avg_check_distinct(x, m)) = 0 THEN x END
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_scale(s) AS (
  CASE WHEN typeof(s) LIKE 'DECIMAL(%' THEN CAST(regexp_extract(typeof(s), ',([0-9]+)[)]$', 1) AS INTEGER) ELSE 0 END
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_units(s) AS (
  CAST(replace(CAST(s AS VARCHAR), '.', '') AS HUGEINT)
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_of(n, s) AS (
  CASE WHEN n IS NULL OR n = 0 THEN NULL
  WHEN typeof(s) IN ('DOUBLE', 'FLOAT') THEN cast_to_type(s / n, s * CAST(0.0001 AS DECIMAL(4,4)))
  WHEN abs(_bintrail_avg_units(s)) > 8400000000000000000000000000000000 THEN error('` + AvgRefusalDigits + `')
  ELSE CAST(sign(_bintrail_avg_units(s))
      * ((abs(_bintrail_avg_units(s)) * 20000 + CASE WHEN _bintrail_avg_scale(s) % 9 = 5 THEN 0 ELSE n END) // (2 * n)) AS DECIMAL(38,0))
    * _bintrail_div_unit(_bintrail_avg_scale(s) + 4)
  END
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg(x) AS (
  _bintrail_avg_of(count(_bintrail_avg_arg(x, 'any')), sum(x))
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_distinct(x) AS (
  _bintrail_avg_of(count(DISTINCT _bintrail_avg_arg_distinct(x, 'any')), sum(DISTINCT x))
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_exact(x) AS (
  _bintrail_avg_of(count(_bintrail_avg_arg(x, 'exact')), sum(x))
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_exact_distinct(x) AS (
  _bintrail_avg_of(count(DISTINCT _bintrail_avg_arg_distinct(x, 'exact')), sum(DISTINCT x))
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_int(x) AS (
  _bintrail_avg_of(count(_bintrail_avg_arg(x, 'int')), sum(x))
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_int_distinct(x) AS (
  _bintrail_avg_of(count(DISTINCT _bintrail_avg_arg_distinct(x, 'int')), sum(DISTINCT x))
);`

// avgRoundMacros are MySQL's ROUND(AVG(x), r) for the copy (#3515), which the
// MySQL port writes ROUND(_bintrail_avg_round(x, r), r) (and _distinct,
// _exact_round, _int_round, as avgMacros). MySQL rounds the AVG it computes
// inside, of more decimals than it prints, not the AVG it prints: of 39,999
// rows of 1.00 and one of 200.99 it prints AVG as 1.005000 and ROUND(AVG, 2)
// as 1.00 (MySQL 8.0.46 and 8.4.13). ROUND over _bintrail_avg would round
// twice and answer 1.01. The quotient inside is cut, not rounded, at 9 or 18
// decimals, and ROUND to fewer decimals than the AVG prints lands on the same
// side of a half whether it reads that or the exact quotient, so the exact
// quotient is rounded here, half away from zero, from the exact sum and count
// as avgMacros work them out:
//
//   - r of at least the AVG's decimals (k + 4), r past -18 decimals from the
//     sum's (2 * n * 10^(k - r) would pass 128 bits), a DOUBLE or no row: the
//     AVG itself, which a ROUND to r leaves as it is;
//   - r of k or more: (2 * |U| * 10^(r - k) + n) // (2 * n), of 10^-r;
//   - fewer: 0 when 2 * |U| // n is under 10^(k - r), where every quotient
//     rounds to 0 and the next line would pass 128 bits, else
//     (2 * |U| + n * 10^(k - r)) // (2 * n * 10^(k - r)), of 10^-r;
//
// with the sum's sign, held at the AVG's own type, DECIMAL(38, k + 4). The
// ROUND around it gives it r decimals, as MySQL types ROUND of a DECIMAL: so
// its type is the one ROUND over _bintrail_avg has. The refusals are the AVG's:
// n is what the macro names first.
//
// Installed with avgMacros, whose _bintrail_avg_of and helpers they use, for
// a statement that calls one.
const avgRoundMacros = `CREATE OR REPLACE TEMP MACRO _bintrail_avg_round_units(n, a, k, r) AS (
  CASE WHEN r >= k THEN (2 * a * _bintrail_div_pow10(r - k) + n) // (2 * n)
  WHEN (2 * a) // n < _bintrail_div_pow10(k - r) THEN 0
  ELSE (2 * a + n * _bintrail_div_pow10(k - r)) // (2 * n * _bintrail_div_pow10(k - r)) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_round_of(n, s, r) AS (
  CASE WHEN n IS NULL OR n = 0 OR typeof(s) IN ('DOUBLE', 'FLOAT') OR r >= _bintrail_avg_scale(s) + 4 OR _bintrail_avg_scale(s) - r > 32
    THEN _bintrail_avg_of(n, s)
  WHEN abs(_bintrail_avg_units(s)) > 8400000000000000000000000000000000 THEN error('` + AvgRefusalDigits + `')
  ELSE CAST(sign(_bintrail_avg_units(s))
      * _bintrail_avg_round_units(n, abs(_bintrail_avg_units(s)), _bintrail_avg_scale(s), r)
      * _bintrail_div_pow10(_bintrail_avg_scale(s) + 4 - r) AS DECIMAL(38,0))
    * _bintrail_div_unit(_bintrail_avg_scale(s) + 4)
  END
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_round(x, r) AS (
  _bintrail_avg_round_of(count(_bintrail_avg_arg(x, 'any')), sum(x), r)
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_round_distinct(x, r) AS (
  _bintrail_avg_round_of(count(DISTINCT _bintrail_avg_arg_distinct(x, 'any')), sum(DISTINCT x), r)
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_exact_round(x, r) AS (
  _bintrail_avg_round_of(count(_bintrail_avg_arg(x, 'exact')), sum(x), r)
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_exact_round_distinct(x, r) AS (
  _bintrail_avg_round_of(count(DISTINCT _bintrail_avg_arg_distinct(x, 'exact')), sum(DISTINCT x), r)
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_int_round(x, r) AS (
  _bintrail_avg_round_of(count(_bintrail_avg_arg(x, 'int')), sum(x), r)
);
CREATE OR REPLACE TEMP MACRO _bintrail_avg_int_round_distinct(x, r) AS (
  _bintrail_avg_round_of(count(DISTINCT _bintrail_avg_arg_distinct(x, 'int')), sum(DISTINCT x), r)
);`

// avgRoundCall is a call of one of avgRoundMacros.
var avgRoundCall = regexp.MustCompile(`_bintrail_avg(?:_exact|_int)?_round(?:_distinct)?[\s\v]*\(`)
