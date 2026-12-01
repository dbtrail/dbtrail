package sqlsandbox

// divMacros are MySQL's division of exact numbers for the copy, the routing
// port's spelling of n / d (readrouter.CopyOptions.MySQLDivision). MySQL
// divides two whole numbers or DECIMALs as a DECIMAL: k / 7 over an INT is
// 0.1429, and DuckDB divides them as a DOUBLE, 0.14285714285714285: another
// type, which a client that prepared the statement against MySQL is not
// ready for, and another text.
//
// MySQL (strings/decimal.c, do_div_mod; measured on MySQL 8.0.46) works the
// quotient out to more decimals than it prints, and cuts it there, toward
// zero: each side's scale is rounded up to a multiple of 9, the
// div_precision_increment of 4 is added less what that rounding added, and
// the sum is rounded up to a multiple of 9 again. 2 / 3 is 0.666666666
// inside (9 decimals), 2.000000 / 3 and 1.00 / 3.000 are worked out to 18.
// It prints the quotient rounded half away from zero to the dividend's scale
// plus 4 (2 / 3 is 0.6667, 1.25 / 3 is 0.416667, 2.000000 / 3 is
// 0.6666666667), and uses that printed value to group, sort, partition and
// remove duplicates by. MySQL 8.0, 8.4 and MariaDB compute with the inner
// one everywhere else (arithmetic, a comparison, SUM, ROUND); MySQL 9.7
// computes with the printed one, so the router writes these only where the
// two agree, or differ by the last decimal alone (readrouter's
// divisioncopy.go).
//
//   - _bintrail_div(n, d) is the inner quotient, a DECIMAL(38,18) cut to
//     MySQL's inner decimals: 2 / 3 is 0.666666666 and nine zeros. It is
//     only compared, so its type reaches no client.
//   - _bintrail_div_shown(n, d) is the printed one, a DECIMAL with the
//     dividend's scale plus 4 decimals: 0.6667.
//   - _bintrail_div_round(n, d, k) is ROUND(n / d, k) as MySQL rounds it:
//     the inner quotient rounded half away from zero to k decimals, but to
//     no more than the printed ones (ROUND(2 / 3, 6) is 0.6667 on MySQL;
//     MariaDB 11.4 rounds to the 6, so the router writes it only for k up
//     to 4, which is never more than the printed ones).
//
// The router (readrouter's division rewrite) decides which one a division
// is given by where it stands: the printed one where MySQL prints, groups or
// sorts, ROUND's, and the inner one for a quotient compared on its own.
//
// Each side must be a whole number or a DECIMAL. Its type is read in the
// engine (_bintrail_div_scale), inside the second argument of a round()
// that is bound before any arithmetic on the side, which the engine
// evaluates while it prepares the statement: a side that is anything else
// fails the statement then, before any row, a derived table's column too,
// with DivisionRefusalApprox (a DOUBLE or a FLOAT) or DivisionRefusalType
// (text, a date, a boolean); so does one of more than 14 decimals, with
// DivisionRefusalDigits. Two sides with decimals whose quotient would need
// more than 18 inner ones, and a dividend too long to work out at 18, fail
// with that one too, at a row. A side too long to be scaled to a whole number
// of 128 bits is the engine's own error. A divisor of zero is
// NULL, as MySQL answers it in a SELECT, typed as the quotient: worked out
// last, after the type is fixed, because a NULL the engine folds while it
// prepares the statement (k / 0, a 0 written) would come out a BIGINT
// through round(). A NULL side is NULL.
//
// Installed for a client that writes MySQL (Session.MySQLClock) and a
// statement that calls one, or one of avgMacros; TEMP, as they are.
// DivisionRefusal starts every refusal of divMacros; the routing port reads
// it to tell the copy's refusal of a division from any other, and sends the
// statement to MySQL under the division's veto. DivisionRefusalApprox is the
// one refusal after which an expensive statement may be answered by the
// copy's own / instead: a DOUBLE or FLOAT side, which MySQL divides as a
// DOUBLE too. After the other two MySQL answers a DECIMAL, or a number read
// from text, the copy's own / would not.
const (
	DivisionRefusal       = "the copy cannot divide this as MySQL does"
	DivisionRefusalApprox = DivisionRefusal + ": a side of the division is a DOUBLE or a FLOAT"
	DivisionRefusalType   = DivisionRefusal + ": a side of the division is not a whole number or a DECIMAL"
	DivisionRefusalDigits = DivisionRefusal + ": the quotient needs more than 18 inner decimals, or the dividend is too long"
)

// divMacros are built with the refusals' text. They are kept small: the
// engine expands every macro call where it stands, and folds it while it
// prepares the statement, so a deep one costs that on every statement (an
// earlier version cost about 145 ms a division). What MySQL's rule above
// comes to, for what the macros take: 9 inner decimals when one side has none
// and the other at most 5, and 18 for the rest (no side over 14 decimals, and
// when both have some, neither over 9 nor the two over 14 together; past that
// MySQL keeps 27 and the division is refused). The quotient is cut there,
// toward zero, and held at scale 18, whichever it is.
//
// _bintrail_div_unit is for avgMacros.
var divMacros = `CREATE OR REPLACE TEMP MACRO _bintrail_div_scale(x) AS (
  CASE WHEN typeof(x) LIKE 'DECIMAL(%' THEN CAST(regexp_extract(typeof(x), ',([0-9]+)[)]$', 1) AS INTEGER)
  WHEN typeof(x) IN ('TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'HUGEINT', 'UTINYINT', 'USMALLINT', 'UINTEGER', 'UBIGINT') THEN 0
  WHEN typeof(x) IN ('DOUBLE', 'FLOAT') THEN CAST('` + DivisionRefusalApprox + `' AS INTEGER)
  ELSE CAST('` + DivisionRefusalType + `' AS INTEGER) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_cap(s) AS (
  CASE WHEN s > 14 THEN CAST('` + DivisionRefusalDigits + `' AS INTEGER) ELSE s END
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_pow10(e) AS (
  [CAST(1 AS HUGEINT), 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000, 10000000000, 100000000000, 1000000000000, 10000000000000, 100000000000000, 1000000000000000, 10000000000000000, 100000000000000000, 1000000000000000000, 10000000000000000000, 100000000000000000000, 1000000000000000000000, 10000000000000000000000, 100000000000000000000000, 1000000000000000000000000, 10000000000000000000000000, 100000000000000000000000000, 1000000000000000000000000000, 10000000000000000000000000000, 100000000000000000000000000000, 1000000000000000000000000000000, 10000000000000000000000000000000, 100000000000000000000000000000000, 1000000000000000000000000000000000, 10000000000000000000000000000000000, 100000000000000000000000000000000000, 1000000000000000000000000000000000000][e + 1]
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_uns(x) AS (
  CASE WHEN x IS NULL THEN NULL
  ELSE CAST((x + round(CAST(0 AS DECIMAL(1,0)), _bintrail_div_cap(_bintrail_div_scale(x)))) * _bintrail_div_pow10(_bintrail_div_scale(x)) AS HUGEINT) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_unit(f) AS (
  round(CAST(_bintrail_div_pow10(18 - f) AS DECIMAL(19,0)) * CAST(0.000000000000000001 AS DECIMAL(18,18)), f)
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_f9(sn, sd) AS ((sn = 0 OR sd = 0) AND sn + sd <= 5);
CREATE OR REPLACE TEMP MACRO _bintrail_div_q(un, ud, sn, sd) AS (
  CASE WHEN sn > 0 AND sd > 0 AND (sn > 9 OR sd > 9 OR sn + sd > 14)
    OR length(ltrim(CAST(un AS VARCHAR), '-0')) + sd - sn + 18 > 38
    THEN error('` + DivisionRefusalDigits + `')
  ELSE CAST((un * _bintrail_div_pow10(sd - sn + CASE WHEN _bintrail_div_f9(sn, sd) THEN 9 ELSE 18 END))
      // CASE WHEN ud = 0 THEN 1 ELSE ud END AS DECIMAL(38,0))
    * CASE WHEN _bintrail_div_f9(sn, sd) THEN CAST(0.000000001 AS DECIMAL(18,18)) ELSE CAST(0.000000000000000001 AS DECIMAL(18,18)) END END
);
CREATE OR REPLACE TEMP MACRO _bintrail_div(n, d) AS (
  CASE WHEN _bintrail_div_uns(d) = 0 THEN NULL
  ELSE _bintrail_div_q(_bintrail_div_uns(n), _bintrail_div_uns(d), _bintrail_div_scale(n), _bintrail_div_scale(d)) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_shown(n, d) AS (
  CASE WHEN _bintrail_div_uns(d) = 0 THEN NULL
  ELSE round(_bintrail_div_q(_bintrail_div_uns(n), _bintrail_div_uns(d), _bintrail_div_scale(n), _bintrail_div_scale(d)), _bintrail_div_scale(n) + 4) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_round(n, d, k) AS (
  CASE WHEN _bintrail_div_uns(d) = 0 THEN NULL
  ELSE round(_bintrail_div_q(_bintrail_div_uns(n), _bintrail_div_uns(d), _bintrail_div_scale(n), _bintrail_div_scale(d)), least(k, _bintrail_div_scale(n) + 4)) END
);`
