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
//   - _bintrail_div(n, d) is the inner quotient, a DECIMAL(38, f) with f
//     MySQL's inner decimals: 2 / 3 is 0.666666666, -2 / 3 -0.666666666.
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
// (text, a date, a boolean). A quotient that would need more than 18 inner
// decimals fails the same way, and one whose sides or result pass 38 digits
// fails at the row; both with DivisionRefusalDigits. A divisor of zero is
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
	DivisionRefusalDigits = DivisionRefusal + ": the quotient needs more than 18 inner decimals, or a side or the quotient more than 38 digits"
)

// divMacros are built with the refusals' text.
var divMacros = `CREATE OR REPLACE TEMP MACRO _bintrail_div_scale(x) AS (
  CASE WHEN typeof(x) LIKE 'DECIMAL(%' THEN CAST(regexp_extract(typeof(x), ',([0-9]+)[)]$', 1) AS INTEGER)
  WHEN typeof(x) IN ('TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'HUGEINT', 'UTINYINT', 'USMALLINT', 'UINTEGER', 'UBIGINT') THEN 0
  WHEN typeof(x) IN ('DOUBLE', 'FLOAT') THEN CAST('` + DivisionRefusalApprox + `' AS INTEGER)
  ELSE CAST('` + DivisionRefusalType + `' AS INTEGER) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_up9(s) AS ((s + 8) // 9 * 9);
CREATE OR REPLACE TEMP MACRO _bintrail_div_inner(sn, sd) AS (
  _bintrail_div_up9(_bintrail_div_up9(sn) + _bintrail_div_up9(sd)
    + greatest(0, 4 - (_bintrail_div_up9(sn) - sn) - (_bintrail_div_up9(sd) - sd)))
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_frac(n, d) AS (
  CASE WHEN _bintrail_div_inner(_bintrail_div_scale(n), _bintrail_div_scale(d)) > 18
    THEN CAST('` + DivisionRefusalDigits + `' AS INTEGER)
  ELSE _bintrail_div_inner(_bintrail_div_scale(n), _bintrail_div_scale(d)) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_pow10(e) AS (
  [CAST(1 AS HUGEINT), 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000, 10000000000, 100000000000, 1000000000000, 10000000000000, 100000000000000, 1000000000000000, 10000000000000000, 100000000000000000, 1000000000000000000, 10000000000000000000, 100000000000000000000, 1000000000000000000000, 10000000000000000000000, 100000000000000000000000, 1000000000000000000000000, 10000000000000000000000000, 100000000000000000000000000, 1000000000000000000000000000, 10000000000000000000000000000, 100000000000000000000000000000, 1000000000000000000000000000000, 10000000000000000000000000000000, 100000000000000000000000000000000, 1000000000000000000000000000000000, 10000000000000000000000000000000000, 100000000000000000000000000000000000, 1000000000000000000000000000000000000][e + 1]
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_text(x) AS (
  replace(CAST(x AS VARCHAR), '.', '')
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_uns(x) AS (
  CASE WHEN x IS NULL THEN NULL
  ELSE CAST((x + round(CAST(0 AS DECIMAL(1,0)), _bintrail_div_scale(x))) * _bintrail_div_pow10(_bintrail_div_scale(x)) AS HUGEINT) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_unit(f) AS (
  round(CAST(_bintrail_div_pow10(18 - f) AS DECIMAL(19,0)) * CAST(0.000000000000000001 AS DECIMAL(18,18)), f)
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_core(n, d) AS (
  CAST(sign(_bintrail_div_uns(n)) * sign(_bintrail_div_uns(d))
      * ((abs(_bintrail_div_uns(n)) * _bintrail_div_pow10(_bintrail_div_scale(d) + _bintrail_div_frac(n, d) - _bintrail_div_scale(n)))
         // greatest(abs(_bintrail_div_uns(d)), 1)) AS DECIMAL(38,0))
    * _bintrail_div_unit(_bintrail_div_frac(n, d))
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_big(n, d) AS (
  length(ltrim(_bintrail_div_text(n), '-0')) + _bintrail_div_scale(d) + _bintrail_div_frac(n, d) - _bintrail_div_scale(n) > 37
);
CREATE OR REPLACE TEMP MACRO _bintrail_div(n, d) AS (
  CASE WHEN _bintrail_div_uns(d) = 0 THEN NULL
  WHEN _bintrail_div_big(n, d) THEN error('` + DivisionRefusalDigits + `')
  ELSE _bintrail_div_core(n, d) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_shown(n, d) AS (
  CASE WHEN _bintrail_div_uns(d) = 0 THEN NULL
  WHEN _bintrail_div_big(n, d) THEN error('` + DivisionRefusalDigits + `')
  ELSE round(_bintrail_div_core(n, d), _bintrail_div_scale(n) + 4) END
);
CREATE OR REPLACE TEMP MACRO _bintrail_div_round(n, d, k) AS (
  CASE WHEN _bintrail_div_uns(d) = 0 THEN NULL
  WHEN _bintrail_div_big(n, d) THEN error('` + DivisionRefusalDigits + `')
  ELSE round(_bintrail_div_core(n, d), least(k, _bintrail_div_scale(n) + 4)) END
);`
