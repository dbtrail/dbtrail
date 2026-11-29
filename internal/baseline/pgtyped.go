package baseline

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/parquet-go/parquet-go"
)

// A PostgreSQL source's snapshot file holds every value as the text
// PostgreSQL wrote (#593, #2755), and the views cast that text back to the
// column's type on every read. Reading text costs most of what a report on
// the copy spends (#3315), so a file can now hold some columns as their type
// instead. Which ones, and as what, the file says itself: MetaKeyPGTypedColumns.
// A file without the key holds every column as text, as every file did
// before it; the readers take both, mixed in one snapshot.
//
// A column is stored typed only when its type has one spelling for each
// value, and the engine that reads the file spells that value back the same
// way: the integers, oid, date, uuid, a numeric with a precision and a
// scale below it, boolean, timestamp, timestamptz and time. So a reader
// that needs PostgreSQL's text of a stored column gets it byte for byte
// with PGTextSQL: CAST(column AS VARCHAR) for most, t and f for a boolean,
// and for a timestamptz its UTC time and +00, as PostgreSQL writes it under
// TimeZone UTC (the cast would write it in the reading session's zone).
// Every reader that compares, carries or writes text again goes on working
// on text. The writer checks it value by value: the text a value is written
// from must be the one it renders back to (pgTypedValueOf), and a value that
// is not (a date before the common era, a numeric NaN, the time 24:00:00) is
// not written typed. The table is then written as text, as before.
//
// float4, float8 and interval stay text: the engine writes 1 as 1.0, NaN as
// nan and 3 mons as 3 months, so their PostgreSQL text could not be read
// back from a stored value. timetz stays text too.
//
// The primary key's columns stay text in every file this build writes: the
// key a change carries is that text (pgdelta.KeyOf), and the pairs beside a
// file find their rows by it. A list of version 3 may name an integer key
// column stored as its type (int2, int4 or int8, whose text has one
// spelling for each value), listed again under "key"; the readers spell it
// back as its text (PGTextSQL). No writer writes one yet.

// MetaKeyPGTypedColumns lists, on a PostgreSQL source's snapshot file, the
// columns the file holds as their type and not as text. The value is JSON:
// {"v":1,"columns":{"<name>":"<DuckDB type>",...}}, each type the one the
// views read the column as (PGCast.As). From version 3 it may also hold
// "key":["<name>",...]: the primary key columns among them (PGTypedList).
const MetaKeyPGTypedColumns = "bintrail.pg_typed_columns"

// pgTypedVersion is the newest version of MetaKeyPGTypedColumns this build
// writes and reads. Version 1 holds the whole numbers, oid, date, uuid and
// numeric; version 2 adds boolean, timestamp, timestamptz and time, whose
// text a build of version 1 would read wrong (it reads every stored column
// back with CAST AS VARCHAR). A list is written as the lowest version that
// holds its types, so a file with none of the new ones still reads in a
// build of version 1, and a newer version is refused (ParsePGTypedColumns).
// Version 3 adds primary key columns stored typed, listed under "key": a
// build of version 2 refuses a key column in the list (CheckPGTypedColumns),
// and one of version 1 or 2 refuses version 3 itself, so no build before it
// reads such a file's key through rules it does not have.
const pgTypedVersion = 3

// pgTypedKeyVersion is the first version of MetaKeyPGTypedColumns that may
// name a primary key column.
const pgTypedKeyVersion = 3

// PGTypedDisableEnv turns the typed columns off when set to 0, false, no or
// off: every column is then written as text, as before #3315.
const PGTypedDisableEnv = "BINTRAIL_PG_TYPED_COPY"

type pgTypedValue struct {
	V       int               `json:"v"`
	Columns map[string]string `json:"columns"`
	Key     []string          `json:"key,omitempty"`
}

// PGTypedList is a MetaKeyPGTypedColumns value read: the columns a file
// stores as their type, by name, and which of them are primary key columns
// (Key, sorted; none before version 3).
type PGTypedList struct {
	Columns map[string]string
	Key     []string
}

// pgTypedKeyAs is the type primary key column c is stored as when a file
// holds it typed, or "" when a key column of its type always stays text:
// only the integers, whose text has one spelling for each value and which
// PostgreSQL never sends as an unchanged TOAST value.
func pgTypedKeyAs(c PGColumn) string {
	switch c.TypeOID {
	case pgOIDInt2, pgOIDInt4, pgOIDInt8:
		return pgCastOf(c)
	}
	return ""
}

// pgTypedKeyType says whether as, a type in a list of stored columns, is one
// a primary key column may be stored as (pgTypedKeyAs).
func pgTypedKeyType(as string) bool {
	switch as {
	case "SMALLINT", "INTEGER", "BIGINT":
		return true
	}
	return false
}

// pgTypedTable says whether a file of rel may store any column typed: rel
// has a primary key recorded, and no two names that differ only in case.
func pgTypedTable(rel PGRelation) bool {
	if len(rel.PrimaryKey) == 0 {
		return false
	}
	// Two columns whose names differ only in case are one to the engine
	// that reads the file, and the readers then read the table as the file
	// is (collectPGRelation): such a table stays text.
	folded := map[string]bool{}
	for _, c := range rel.Columns {
		k := strings.ToLower(c.Name)
		if folded[k] {
			return false
		}
		folded[k] = true
	}
	return true
}

// PGTypedAs is the type column c of a PostgreSQL table is stored as when its
// file holds it typed, or "" when it is always stored as text. It is always
// the type the views read the column as (pgCastOf), so a view reads a stored
// column as it is.
func PGTypedAs(c PGColumn) string {
	if _, ok := pgArrayElements[c.TypeOID]; ok {
		return ""
	}
	switch c.TypeOID {
	case pgOIDInt2, pgOIDInt4, pgOIDInt8, pgOIDOID, pgOIDDate, pgOIDUUID,
		pgOIDBool, pgOIDTimestamp, pgOIDTimestamptz, pgOIDTime:
		return pgCastOf(c)
	case pgOIDNumeric:
		as := pgCastOf(c)
		p, s, ok := pgDecimalOf(as)
		// A scale equal to the precision has no digit before the point,
		// and the engine writes 0.5 as ".50" where PostgreSQL writes
		// "0.50": such a column stays text.
		if !ok || s >= p {
			return ""
		}
		return as
	}
	return ""
}

// PGTypedColumns are the columns of rel a snapshot file stores typed, by
// name: every column PGTypedAs gives a type, but the primary key's. A table
// with no primary key recorded stores none: its rows are told apart by
// other columns, which must stay text.
func PGTypedColumns(rel PGRelation) map[string]string {
	if !pgTypedTable(rel) {
		return nil
	}
	key := make(map[string]bool, len(rel.PrimaryKey))
	for _, k := range rel.PrimaryKey {
		key[k] = true
	}
	out := map[string]string{}
	for _, c := range rel.Columns {
		if key[c.Name] {
			continue
		}
		if as := PGTypedAs(c); as != "" {
			out[c.Name] = as
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// EncodePGTypedColumns is the footer value for columns, none of them a
// primary key column, of the lowest version that holds every one of their
// types: EncodePGTypedList with no key.
func EncodePGTypedColumns(columns map[string]string) (string, error) {
	return EncodePGTypedList(columns, nil)
}

// EncodePGTypedList is the footer value for columns, of which key are the
// primary key columns, of the lowest version that holds them: version 3
// when key names any. Each name of key must be one of columns, stored as a
// type a key column may be stored as (pgTypedKeyAs), so a writer cannot
// write a list the readers refuse.
func EncodePGTypedList(columns map[string]string, key []string) (string, error) {
	v := 1
	for name, as := range columns {
		kind, err := pgTypedKindOf(as)
		if err != nil {
			return "", fmt.Errorf("encode %s: column %q: %w", MetaKeyPGTypedColumns, name, err)
		}
		v = max(v, kind.version())
	}
	var sorted []string
	if len(key) > 0 {
		v = max(v, pgTypedKeyVersion)
		sorted = slices.Clone(key)
		sort.Strings(sorted)
		if err := checkPGTypedKey(columns, sorted); err != nil {
			return "", fmt.Errorf("encode %s: %w", MetaKeyPGTypedColumns, err)
		}
	}
	b, err := json.Marshal(pgTypedValue{V: v, Columns: columns, Key: sorted})
	if err != nil {
		return "", fmt.Errorf("encode %s: %w", MetaKeyPGTypedColumns, err)
	}
	return string(b), nil
}

// ParsePGTypedColumns reads a MetaKeyPGTypedColumns value: the stored
// columns, by name, and which of them are primary key columns. An empty
// value is no column. A value of another version, one that names a type
// this build does not store, or a key column that is not one of the stored
// columns or not stored as a whole number, is an error: the file would be
// read through the wrong rules. The version is read first, so a newer one
// is refused for being newer whatever shape the rest has.
func ParsePGTypedColumns(s string) (PGTypedList, error) {
	if strings.TrimSpace(s) == "" {
		return PGTypedList{}, nil
	}
	var version struct {
		V int `json:"v"`
	}
	if err := json.Unmarshal([]byte(s), &version); err != nil {
		return PGTypedList{}, fmt.Errorf("parse %s: %w", MetaKeyPGTypedColumns, err)
	}
	if version.V < 1 || version.V > pgTypedVersion {
		return PGTypedList{}, fmt.Errorf("parse %s: version %d, and this build reads versions 1 to %d; a newer DBTrail wrote this file", MetaKeyPGTypedColumns, version.V, pgTypedVersion)
	}
	var v pgTypedValue
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return PGTypedList{}, fmt.Errorf("parse %s: %w", MetaKeyPGTypedColumns, err)
	}
	for name, as := range v.Columns {
		if name == "" {
			return PGTypedList{}, fmt.Errorf("parse %s: a column with no name", MetaKeyPGTypedColumns)
		}
		kind, err := pgTypedKindOf(as)
		if err != nil {
			return PGTypedList{}, fmt.Errorf("parse %s: column %q: %w", MetaKeyPGTypedColumns, name, err)
		}
		if kind.version() > v.V {
			// No build writes it: a build of that version would read the
			// column through rules it does not have.
			return PGTypedList{}, fmt.Errorf("parse %s: column %q is stored as %s, which version %d does not hold", MetaKeyPGTypedColumns, name, as, v.V)
		}
	}
	if v.Key != nil && v.V < pgTypedKeyVersion {
		// No build writes it, and a build of that version would read the
		// key column as it reads the others.
		return PGTypedList{}, fmt.Errorf("parse %s: version %d names key columns, which only version %d and later hold", MetaKeyPGTypedColumns, v.V, pgTypedKeyVersion)
	}
	var key []string
	if len(v.Key) > 0 {
		key = slices.Clone(v.Key)
		sort.Strings(key)
		if err := checkPGTypedKey(v.Columns, key); err != nil {
			return PGTypedList{}, fmt.Errorf("parse %s: %w", MetaKeyPGTypedColumns, err)
		}
	}
	return PGTypedList{Columns: v.Columns, Key: key}, nil
}

// checkPGTypedKey refuses key, sorted, the key columns of a list of stored
// columns, when one has no name, is named twice, is not one of columns, or
// is stored as a type no key column is stored as.
func checkPGTypedKey(columns map[string]string, key []string) error {
	for i, name := range key {
		if name == "" {
			return fmt.Errorf("a key column with no name")
		}
		if i > 0 && key[i-1] == name {
			return fmt.Errorf("key column %q is named twice", name)
		}
		as, ok := columns[name]
		if !ok {
			return fmt.Errorf("key column %q is not one of the columns stored as their type", name)
		}
		if !pgTypedKeyType(as) {
			return fmt.Errorf("key column %q is stored as %s, and a key column is stored typed only as a whole number", name, as)
		}
	}
	return nil
}

// CheckPGTypedColumns refuses a list of stored columns that does not agree
// with the table's shape: a column the shape does not have, one whose type
// is not the one its shape gives, or one of the primary key that is not an
// integer listed under "key" (and every name under "key" must be one of the
// primary key). The views read a stored column as it is, and the pairs
// beside a file find its rows by their key's text, so a disagreement would
// read a column as another type than the table's.
//
// The key columns are checked here on their own, not by PGTypedColumns,
// which leaves the key out of what a file of this build stores: a list may
// name less than it does (an older file), never more.
func CheckPGTypedColumns(rel PGRelation, l PGTypedList) error {
	if len(l.Columns) == 0 && len(l.Key) == 0 {
		return nil
	}
	pk := make(map[string]bool, len(rel.PrimaryKey))
	for _, k := range rel.PrimaryKey {
		pk[k] = true
	}
	listed := make(map[string]bool, len(l.Key))
	for _, k := range l.Key {
		if !pk[k] {
			return fmt.Errorf("%s names %q as a key column, and the table's primary key is %q", MetaKeyPGTypedColumns, k, rel.PrimaryKey)
		}
		listed[k] = true
	}
	want := PGTypedColumns(rel)
	byName := make(map[string]PGColumn, len(rel.Columns))
	for _, c := range rel.Columns {
		byName[c.Name] = c
	}
	for name, as := range l.Columns {
		if !pk[name] {
			if as == "" || want[name] != as {
				return fmt.Errorf("%s names column %q as %s, and the table's shape stores it as %q", MetaKeyPGTypedColumns, name, as, want[name])
			}
			continue
		}
		if !listed[name] {
			return fmt.Errorf("%s names key column %q as %s without listing it under \"key\"", MetaKeyPGTypedColumns, name, as)
		}
		keyAs := ""
		if c, ok := byName[name]; ok && pgTypedTable(rel) {
			keyAs = pgTypedKeyAs(c)
		}
		if keyAs == "" || keyAs != as {
			return fmt.Errorf("%s names key column %q as %s, and the table's shape stores it as %q", MetaKeyPGTypedColumns, name, as, keyAs)
		}
	}
	for k := range listed {
		if _, ok := l.Columns[k]; !ok {
			return fmt.Errorf("%s lists key column %q under \"key\" and not among the columns stored as their type", MetaKeyPGTypedColumns, k)
		}
	}
	return nil
}

// PGTextSQL is the SQL of column q's PostgreSQL text, for a column of a
// PostgreSQL source's snapshot file whether the file holds it as text or
// typed: the text itself for a text column, and the text the value was
// written from for a stored one (pgTypedValueOf checks it when it writes).
//
// It is one expression for a column of any type, chosen by the type the
// column has where it is read (typeof, which the engine folds to a constant
// when it plans the statement): so it reads every column of a file whose
// list of stored columns it does not know, and reads alike the files of
// several snapshots. CAST AS VARCHAR for most types; t and f for a boolean,
// as PostgreSQL writes it; and for a timestamptz the time in UTC and +00,
// as PostgreSQL writes it under TimeZone UTC, whatever the zone of the
// session that reads it (a CAST would write the session's zone, and drop
// the seconds of an offset such as Bogota's -04:56:16 before 1914): its
// microseconds read as a TIMESTAMP, which no zone touches. The
// branches of the other types are never run for a column, so their casts,
// which a column of another type could not take, are never applied to one.
func PGTextSQL(q string) string {
	return "CASE typeof(" + q + ")" +
		" WHEN 'BOOLEAN' THEN CASE CAST(" + q + " AS BOOLEAN) WHEN true THEN 't' WHEN false THEN 'f' END" +
		" WHEN 'TIMESTAMP WITH TIME ZONE' THEN CASE WHEN CAST(" + q + " AS TIMESTAMPTZ) IN ('infinity'::TIMESTAMPTZ, '-infinity'::TIMESTAMPTZ) THEN CAST(" + q + " AS VARCHAR)" +
		" ELSE CAST(make_timestamp(epoch_us(CAST(" + q + " AS TIMESTAMPTZ))) AS VARCHAR) || '+00' END" +
		" ELSE CAST(" + q + " AS VARCHAR) END"
}

// PGAllTextSQL is the select list that reads every column of a PostgreSQL
// source's snapshot file as PostgreSQL's text, under its own name and in the
// file's order, whatever the file holds typed. except names columns left
// out (file_row_number, for a read that adds it); qualifier, when not "",
// is the relation the columns are read from.
func PGAllTextSQL(qualifier string, except ...string) string {
	star := "*"
	if qualifier != "" {
		star = qualifier + ".*"
	}
	if len(except) > 0 {
		star += " EXCLUDE (" + strings.Join(except, ", ") + ")"
	}
	// Every COLUMNS of the expression is the same, so the engine expands
	// them together, one column at a time, under the column's own name.
	return PGTextSQL("COLUMNS(" + star + ")")
}

// PGScanSource is the FROM source a reader of every column of the snapshot
// file at lit (a SQL string literal of its path) reads it through:
// parquet_scan(lit), or, for a file of a PostgreSQL source that stores
// columns typed (MetaKeyPGTypedColumns), the same with every column as
// PostgreSQL's text, so the reader gets what it got from a file of text.
// Only the file's footer is read to tell.
//
// A list of another version is an error: this build checked the rendering
// only of the types it stores itself.
func PGScanSource(ctx context.Context, db *sql.DB, lit string) (string, error) {
	rows, err := db.QueryContext(ctx, "SELECT decode(value) FROM parquet_kv_metadata("+lit+") WHERE key = "+sqlQuoteLiteral(MetaKeyPGTypedColumns))
	if err != nil {
		return "", fmt.Errorf("read the footer of %s: %w", lit, err)
	}
	var values []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			rows.Close()
			return "", fmt.Errorf("read the footer of %s: %w", lit, err)
		}
		values = append(values, v)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("read the footer of %s: %w", lit, err)
	}
	if len(values) == 0 {
		return "parquet_scan(" + lit + ")", nil
	}
	for _, v := range values {
		if _, err := ParsePGTypedColumns(v); err != nil {
			return "", fmt.Errorf("%s: %w; update DBTrail to read it", lit, err)
		}
	}
	return "(SELECT " + PGAllTextSQL("") + " FROM parquet_scan(" + lit + "))", nil
}

// ErrPGNotTyped is a value a stored column cannot hold as its type with the
// same text: the table is written as text instead. PGWriter.WriteRow returns
// it as a *PGNotTypedError, which names the column.
var ErrPGNotTyped = errors.New("a value that is not written typed")

// PGNotTypedError is ErrPGNotTyped for one column. It does not carry the
// value: a row's contents do not go into a log.
type PGNotTypedError struct{ Column string }

func (e *PGNotTypedError) Error() string {
	return fmt.Sprintf("column %q holds a value its type does not hold with the same text", e.Column)
}

func (e *PGNotTypedError) Unwrap() error { return ErrPGNotTyped }

type pgTypedKind int

const (
	pgKindInt16 pgTypedKind = iota + 1
	pgKindInt32
	pgKindInt64
	pgKindOID
	pgKindDate
	pgKindUUID
	pgKindDecimal
	pgKindBool
	pgKindTimestamp
	pgKindTimestamptz
	pgKindTime
)

// version is the first version of MetaKeyPGTypedColumns that holds kind.
func (k pgTypedKind) version() int {
	if k >= pgKindBool {
		return 2
	}
	return 1
}

// pgTypedKindOf is the kind of a stored type. A DECIMAL is any precision and
// scale pgTypedValue takes.
func pgTypedKindOf(as string) (pgTypedKind, error) {
	switch as {
	case "SMALLINT":
		return pgKindInt16, nil
	case "INTEGER":
		return pgKindInt32, nil
	case "BIGINT":
		return pgKindInt64, nil
	case "UINTEGER":
		return pgKindOID, nil
	case "DATE":
		return pgKindDate, nil
	case "UUID":
		return pgKindUUID, nil
	case "BOOLEAN":
		return pgKindBool, nil
	case "TIMESTAMP":
		return pgKindTimestamp, nil
	case "TIMESTAMPTZ":
		return pgKindTimestamptz, nil
	case "TIME":
		return pgKindTime, nil
	}
	if p, s, ok := pgDecimalOf(as); ok && s < p {
		return pgKindDecimal, nil
	}
	return 0, fmt.Errorf("%q is not a type a column is stored as", as)
}

// pgDecimalOf reads "DECIMAL(p,s)" as pgNumericCast writes it.
func pgDecimalOf(as string) (precision, scale int, ok bool) {
	inner, found := strings.CutPrefix(as, "DECIMAL(")
	if !found {
		return 0, 0, false
	}
	inner, found = strings.CutSuffix(inner, ")")
	if !found {
		return 0, 0, false
	}
	ps, ss, found := strings.Cut(inner, ",")
	if !found {
		return 0, 0, false
	}
	p, err1 := strconv.Atoi(ps)
	s, err2 := strconv.Atoi(ss)
	if err1 != nil || err2 != nil || p < 1 || p > MaxDuckDBDecimalPrecision || s < 0 || s > p || fmt.Sprintf("DECIMAL(%d,%d)", p, s) != as {
		return 0, 0, false
	}
	return p, s, true
}

// pgTypedNode is the Parquet node of a stored column, optional like every
// column of a snapshot file.
func pgTypedNode(as string) (parquet.Node, error) {
	kind, err := pgTypedKindOf(as)
	if err != nil {
		return nil, err
	}
	// Whole numbers are written as differences from the one before
	// (DELTA_BINARY_PACKED): the plain encoding holds four or eight bytes
	// for every value, and left the file larger than its text.
	delta := func(n parquet.Node) parquet.Node {
		return parquet.Optional(parquet.Encoded(n, &parquet.DeltaBinaryPacked))
	}
	switch kind {
	case pgKindInt16:
		return delta(parquet.Int(16)), nil
	case pgKindInt32:
		return delta(parquet.Int(32)), nil
	case pgKindInt64:
		return delta(parquet.Int(64)), nil
	case pgKindOID:
		return delta(parquet.Uint(32)), nil
	case pgKindDate:
		return delta(parquet.Date()), nil
	case pgKindUUID:
		return parquet.Optional(parquet.UUID()), nil
	case pgKindBool:
		return parquet.Optional(parquet.Leaf(parquet.BooleanType)), nil
	case pgKindTimestamptz:
		// isAdjustedToUTC: the engine reads it as a TIMESTAMPTZ.
		return delta(parquet.Timestamp(parquet.Microsecond)), nil
	case pgKindTimestamp:
		return delta(parquet.Leaf(pgLocalTimestamp{parquet.Timestamp(parquet.Microsecond).Type()})), nil
	case pgKindTime:
		return delta(parquet.Leaf(pgLocalTime{parquet.Time(parquet.Microsecond).Type()})), nil
	}
	p, s, _ := pgDecimalOf(as)
	switch {
	case p <= 9:
		return delta(parquet.Decimal(s, p, parquet.Int32Type)), nil
	case p <= 18:
		return delta(parquet.Decimal(s, p, parquet.Int64Type)), nil
	}
	return parquet.Optional(parquet.Decimal(s, p, parquet.FixedLenByteArrayType(16))), nil
}

// The days a DATE holds for infinity and -infinity, as the engine that reads
// the file holds them.
const (
	pgDateInfinity    = math.MaxInt32
	pgDateNegInfinity = -math.MaxInt32
)

// pgTypedValue is raw, a value PostgreSQL wrote for a column stored as as,
// as the Parquet value the column holds. ok is false when raw is not the one
// text PostgreSQL writes for the value it reads as, so that the value would
// not read back as raw: the column cannot be stored typed.
func pgTypedValueOf(kind pgTypedKind, precision, scale int, raw string) (parquet.Value, bool) {
	switch kind {
	case pgKindInt16, pgKindInt32, pgKindInt64:
		bits := map[pgTypedKind]int{pgKindInt16: 16, pgKindInt32: 32, pgKindInt64: 64}[kind]
		n, err := strconv.ParseInt(raw, 10, bits)
		if err != nil || strconv.FormatInt(n, 10) != raw {
			return parquet.Value{}, false
		}
		if kind == pgKindInt64 {
			return parquet.Int64Value(n), true
		}
		return parquet.Int32Value(int32(n)), true
	case pgKindOID:
		n, err := strconv.ParseUint(raw, 10, 32)
		if err != nil || strconv.FormatUint(n, 10) != raw {
			return parquet.Value{}, false
		}
		return parquet.Int32Value(int32(uint32(n))), true
	case pgKindDate:
		days, ok := pgDateDays(raw)
		if !ok {
			return parquet.Value{}, false
		}
		return parquet.Int32Value(days), true
	case pgKindUUID:
		b, ok := pgUUIDBytes(raw)
		if !ok {
			return parquet.Value{}, false
		}
		return parquet.FixedLenByteArrayValue(b), true
	case pgKindDecimal:
		return pgDecimalValue(precision, scale, raw)
	case pgKindBool:
		switch raw {
		case "t":
			return parquet.BooleanValue(true), true
		case "f":
			return parquet.BooleanValue(false), true
		}
		return parquet.Value{}, false
	case pgKindTimestamp:
		us, ok := pgTimestampMicros(raw)
		return parquet.Int64Value(us), ok
	case pgKindTimestamptz:
		us, ok := pgTimestamptzMicros(raw)
		return parquet.Int64Value(us), ok
	case pgKindTime:
		us, ok := pgClockMicros(raw)
		return parquet.Int64Value(us), ok
	}
	return parquet.Value{}, false
}

// pgDateDays reads a date as PostgreSQL writes it under DateStyle ISO (the
// pinned setting): YYYY-MM-DD, the year of four digits or more, or infinity
// and -infinity. A date before the common era ends in " BC" and is not taken.
func pgDateDays(raw string) (int32, bool) {
	switch raw {
	case "infinity":
		return pgDateInfinity, true
	case "-infinity":
		return pgDateNegInfinity, true
	}
	if len(raw) < 10 || raw[len(raw)-3] != '-' || raw[len(raw)-6] != '-' {
		return 0, false
	}
	ys, ms, ds := raw[:len(raw)-6], raw[len(raw)-5:len(raw)-3], raw[len(raw)-2:]
	if len(ys) < 4 || len(ys) > 7 || !allDigits(ys) || !allDigits(ms) || !allDigits(ds) {
		return 0, false
	}
	y, _ := strconv.ParseInt(ys, 10, 64)
	m, _ := strconv.Atoi(ms)
	d, _ := strconv.Atoi(ds)
	if y < 1 || m < 1 || m > 12 || d < 1 || d > 31 {
		return 0, false
	}
	days := daysFromCivil(y, m, d)
	if days <= pgDateNegInfinity || days >= pgDateInfinity {
		return 0, false
	}
	var buf [16]byte
	if string(appendPGDate(buf[:0], int32(days))) != raw {
		// 2023-02-29 lands on 2023-03-01: not the text it was read from.
		return 0, false
	}
	return int32(days), true
}

// pgDateText is days as PostgreSQL writes the date under DateStyle ISO.
func pgDateText(days int32) string {
	switch days {
	case pgDateInfinity:
		return "infinity"
	case pgDateNegInfinity:
		return "-infinity"
	}
	return string(appendPGDate(nil, days))
}

// appendPGDate is pgDateText appended to b, without the work of a format:
// the writer renders every value it stores, millions to a table.
func appendPGDate(b []byte, days int32) []byte {
	switch days {
	case pgDateInfinity:
		return append(b, "infinity"...)
	case pgDateNegInfinity:
		return append(b, "-infinity"...)
	}
	y, m, d := civilFromDays(int64(days))
	if y < 0 {
		// Never a value the writer stores (pgDateDays takes no year
		// before 1): spelled anyway, so it cannot pass for one.
		return fmt.Appendf(b, "%04d-%02d-%02d", y, m, d)
	}
	b = appendZeroPadded(b, y, 4)
	b = append(b, '-')
	b = appendZeroPadded(b, int64(m), 2)
	b = append(b, '-')
	return appendZeroPadded(b, int64(d), 2)
}

// appendZeroPadded appends n, not negative, with zeros before it to width
// digits.
func appendZeroPadded(b []byte, n int64, width int) []byte {
	var tmp [20]byte
	digits := strconv.AppendInt(tmp[:0], n, 10)
	for i := len(digits); i < width; i++ {
		b = append(b, '0')
	}
	return append(b, digits...)
}

// daysFromCivil is the days since 1970-01-01 of a date of the proleptic
// Gregorian calendar (Howard Hinnant's algorithm), for any year.
func daysFromCivil(y int64, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := y / 400
	if y < 0 && y%400 != 0 {
		era--
	}
	yoe := y - era*400
	mp := (m + 9) % 12
	doy := int64((153*mp+2)/5 + d - 1)
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}

// civilFromDays is daysFromCivil the other way.
func civilFromDays(z int64) (y int64, m, d int) {
	z += 719468
	era := z / 146097
	if z < 0 && z%146097 != 0 {
		era--
	}
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y = yoe + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d = int(doy - (153*mp+2)/5 + 1)
	if mp < 10 {
		m = int(mp + 3)
	} else {
		m = int(mp - 9)
	}
	if m <= 2 {
		y++
	}
	return y, m, d
}

// pgUUIDBytes reads a uuid as PostgreSQL writes it: 32 lowercase hex digits
// in groups of 8, 4, 4, 4 and 12. Any other spelling is not PostgreSQL's.
func pgUUIDBytes(raw string) ([]byte, bool) {
	if len(raw) != 36 {
		return nil, false
	}
	out := make([]byte, 16)
	j := 0
	for i := 0; i < 36; {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if raw[i] != '-' {
				return nil, false
			}
			i++
			continue
		}
		hi, ok1 := lowerHex(raw[i])
		lo, ok2 := lowerHex(raw[i+1])
		if !ok1 || !ok2 {
			return nil, false
		}
		out[j] = hi<<4 | lo
		j++
		i += 2
	}
	return out, true
}

func lowerHex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	}
	return 0, false
}

// pgUUIDText is 16 bytes as PostgreSQL writes the uuid.
func pgUUIDText(b []byte) string {
	const hexd = "0123456789abcdef"
	out := make([]byte, 0, 36)
	for i, c := range b {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out = append(out, '-')
		}
		out = append(out, hexd[c>>4], hexd[c&15])
	}
	return string(out)
}

// pgDecimalValue reads a numeric(precision, scale) as PostgreSQL writes it:
// an optional minus, the digits before the point (one 0 when there are
// none), and exactly scale digits after it (no point for a scale of 0). The
// value is the integer of all its digits, unscaled, as Parquet stores a
// DECIMAL. NaN, Infinity, a minus zero and any digit past the precision are
// not taken.
func pgDecimalValue(precision, scale int, raw string) (parquet.Value, bool) {
	s := raw
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	intPart, frac := s, ""
	if scale > 0 {
		var found bool
		intPart, frac, found = strings.Cut(s, ".")
		if !found || len(frac) != scale || !allDigits(frac) {
			return parquet.Value{}, false
		}
	}
	if intPart == "" || !allDigits(intPart) || (len(intPart) > 1 && intPart[0] == '0') || len(intPart) > precision-scale {
		return parquet.Value{}, false
	}
	digits := strings.TrimLeft(intPart+frac, "0")
	if digits == "" {
		if neg {
			return parquet.Value{}, false
		}
		digits = "0"
	}
	if precision <= 18 {
		n, err := strconv.ParseInt(digits, 10, 64)
		if err != nil {
			return parquet.Value{}, false
		}
		if neg {
			n = -n
		}
		if precision <= 9 {
			return parquet.Int32Value(int32(n)), true
		}
		return parquet.Int64Value(n), true
	}
	n, ok := new(big.Int).SetString(digits, 10)
	if !ok {
		return parquet.Value{}, false
	}
	if neg {
		n.Neg(n)
	}
	return parquet.FixedLenByteArrayValue(decimal128Bytes(n)), true
}

// decimal128Bytes is n as 16 bytes, big-endian two's complement, how
// Parquet stores a DECIMAL in a fixed length of 16.
func decimal128Bytes(n *big.Int) []byte {
	v := new(big.Int).Set(n)
	if v.Sign() < 0 {
		v.Add(v, new(big.Int).Lsh(big.NewInt(1), 128))
	}
	out := make([]byte, 16)
	v.FillBytes(out)
	return out
}

// pgDecimalText is an unscaled DECIMAL as PostgreSQL writes the numeric.
func pgDecimalText(unscaled *big.Int, scale int) string {
	neg := unscaled.Sign() < 0
	digits := new(big.Int).Abs(unscaled).String()
	if scale > 0 {
		if len(digits) <= scale {
			digits = strings.Repeat("0", scale-len(digits)+1) + digits
		}
		digits = digits[:len(digits)-scale] + "." + digits[len(digits)-scale:]
	}
	if neg {
		return "-" + digits
	}
	return digits
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return s != ""
}

// pgTypedText is a stored value back as PostgreSQL's text: what the file's
// reader gets with PGTextSQL, written here for the writer's own tests.
func pgTypedText(kind pgTypedKind, scale int, v parquet.Value) string {
	switch kind {
	case pgKindInt16, pgKindInt32:
		return strconv.FormatInt(int64(v.Int32()), 10)
	case pgKindInt64:
		return strconv.FormatInt(v.Int64(), 10)
	case pgKindOID:
		return strconv.FormatUint(uint64(uint32(v.Int32())), 10)
	case pgKindDate:
		return pgDateText(v.Int32())
	case pgKindUUID:
		return pgUUIDText(v.ByteArray())
	case pgKindBool:
		if v.Boolean() {
			return "t"
		}
		return "f"
	case pgKindTimestamp:
		return pgTimestampText(v.Int64())
	case pgKindTimestamptz:
		return pgTimestamptzText(v.Int64())
	case pgKindTime:
		return pgClockText(v.Int64())
	case pgKindDecimal:
		var n *big.Int
		switch v.Kind() {
		case parquet.Int32:
			n = big.NewInt(int64(v.Int32()))
		case parquet.Int64:
			n = big.NewInt(v.Int64())
		default:
			n = new(big.Int).SetBytes(v.ByteArray())
			if len(v.ByteArray()) > 0 && v.ByteArray()[0]&0x80 != 0 {
				n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(8*len(v.ByteArray()))))
			}
		}
		return pgDecimalText(n, scale)
	}
	return ""
}

// PGWriter writes one table of a PostgreSQL source's snapshot: the columns of
// typed as their type, every other column as text, as Writer writes them.
// The rows, their order and the row groups are Writer's, so a file written
// typed holds every row at the row number the text file of the same COPY
// would (file_row_number, which a table delta names its rows by).
//
// In a file that stores columns typed, a text column is written with a
// dictionary when its values repeat (pgDictionaryColumns), which the writer
// tells from the table's first
// pgDictionarySampleRows rows (or as many as fill pgDictionarySampleBytes):
// it holds them until then, and opens the file after. The choice holds for
// the whole file: a column whose values repeat in the first rows and not
// later keeps its dictionary, which the Parquet library does not drop. Without a dictionary the Parquet library writes a string
// DELTA_LENGTH_BYTE_ARRAY, and a read of the key columns (a fresh view's join
// against its tail) spent most of its time decoding them; with one for a
// column whose every value differs, the file came out nearly twice the size.
// A file of text alone is written without, as before: the Parquet library
// writes a column's dictionary indices uncompressed (in the second version
// of its data pages, the only one the engine reads back with these
// encodings), and with them that file came out larger than without.
type PGWriter struct {
	pw          *parquet.Writer
	file        *os.File
	cols        []pgWriterColumn
	sourceOrder []int
	// Until the file is opened (pw nil): the schema without the text
	// columns' nodes, the rows held, each text column's values seen.
	group     parquet.Group
	opts      []parquet.WriterOption
	held      []parquet.Row
	heldBytes int
	// distinct are a text column's values seen, nil once there are too
	// many for a dictionary (overflow) and for a stored column; nonNull
	// counts its values that are not NULL.
	distinct []map[string]struct{}
	overflow []bool
	nonNull  []int
	md       map[string]string
}

type pgWriterColumn struct {
	name      string
	kind      pgTypedKind // 0: text
	precision int
	scale     int
}

// pgDictionarySampleRows is how many of a table's first rows decide which
// text columns get a dictionary.
const pgDictionarySampleRows = 100_000

// pgDictionarySampleBytes bounds what the sample holds, every column's
// values and the text columns' counts: a table of wide rows decides on
// fewer rows, and holds no more than this at a time.
const pgDictionarySampleBytes = 64 << 20

// pgHeldCellBytes is what a held value costs besides its bytes.
const pgHeldCellBytes = 24

// pgHeldRowBytes is what a held row costs besides its cells: its slice in
// the rows held.
const pgHeldRowBytes = 24

// pgDistinctKeyBytes is what a value a column's count keeps costs besides
// its bytes: the key's string and its slot in the map, at the map's
// emptiest, just after it grows.
const pgDistinctKeyBytes = 48

// pgDictionaryMaxDistinct is the share of distinct values, among the values
// sampled that are not NULL, above which a text column is written without a dictionary: one
// that holds a value per row (a random code, a unique id) takes as much
// space in the dictionary as without it, plus an index per row.
const pgDictionaryMaxDistinct = 0.5

// NewPGWriter creates the file at path for the columns names (the table's
// order, as the rows give their values), storing typed's columns typed.
// A name of typed that names no column is an error.
func NewPGWriter(path string, names []string, typed map[string]string, cfg WriterConfig) (*PGWriter, error) {
	cols := make([]Column, len(names))
	for i, n := range names {
		cols[i] = Column{Name: n, RawText: true}
	}
	sorted, order := sortColumnsForParquet(cols)
	group := make(parquet.Group, len(sorted))
	wcols := make([]pgWriterColumn, len(sorted))
	distinct := make([]map[string]struct{}, len(sorted))
	used := 0
	for i, c := range sorted {
		wcols[i] = pgWriterColumn{name: c.Name}
		as, ok := typed[c.Name]
		if !ok {
			distinct[i] = map[string]struct{}{}
			continue
		}
		used++
		node, err := pgTypedNode(as)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", c.Name, err)
		}
		kind, _ := pgTypedKindOf(as)
		p, s, _ := pgDecimalOf(as)
		wcols[i] = pgWriterColumn{name: c.Name, kind: kind, precision: p, scale: s}
		group[c.Name] = node
	}
	if used != len(typed) {
		var missing []string
		for n := range typed {
			if !slices.Contains(names, n) {
				missing = append(missing, n)
			}
		}
		sort.Strings(missing)
		return nil, fmt.Errorf("typed columns %v are not columns of the table", missing)
	}
	if err := ValidateCodec(cfg.Compression); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create output directory: %w", err)
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create parquet file: %w", err)
	}
	opts := []parquet.WriterOption{parquet.MaxRowsPerRowGroup(int64(cfg.RowGroupSize))}
	for k, v := range cfg.Metadata {
		opts = append(opts, parquet.KeyValueMetadata(k, v))
	}
	if codec := resolveCodec(cfg.Compression); codec != nil {
		opts = append(opts, parquet.Compression(codec))
	}
	w := &PGWriter{file: f, cols: wcols, sourceOrder: order, group: group, opts: opts, distinct: distinct,
		overflow: make([]bool, len(sorted)), nonNull: make([]int, len(sorted))}
	hasText := slices.ContainsFunc(wcols, func(c pgWriterColumn) bool { return c.kind == 0 })
	if len(typed) == 0 || !hasText {
		// Every column text, which gets no dictionary, or none: nothing
		// to sample.
		w.overflow = slices.Repeat([]bool{true}, len(sorted))
		if err := w.open(); err != nil {
			f.Close()
			return nil, err
		}
	}
	return w, nil
}

// pgDictionaryColumns are the text columns, of the rows sampled, written
// with a dictionary: each whose distinct values are at most
// pgDictionaryMaxDistinct of its values that are not NULL (every one, with
// none at all).
func (w *PGWriter) pgDictionaryColumns() []bool {
	out := make([]bool, len(w.cols))
	for i, c := range w.cols {
		out[i] = c.kind == 0 && !w.overflow[i] && float64(len(w.distinct[i])) <= pgDictionaryMaxDistinct*float64(max(w.nonNull[i], 1))
	}
	return out
}

// open decides the text columns' encoding from the rows held, opens the
// file and writes them.
func (w *PGWriter) open() error {
	dict := w.pgDictionaryColumns()
	for i, c := range w.cols {
		if c.kind != 0 {
			continue
		}
		if dict[i] {
			w.group[c.name] = parquet.Optional(parquet.Encoded(parquet.String(), &parquet.RLEDictionary))
		} else {
			w.group[c.name] = parquet.Optional(parquet.String())
		}
	}
	w.pw = parquet.NewWriter(w.file, append([]parquet.WriterOption{parquet.NewSchema("row", w.group)}, w.opts...)...)
	for k, v := range w.md {
		w.pw.SetKeyValueMetadata(k, v)
	}
	held := w.held
	w.held, w.distinct, w.md, w.heldBytes = nil, nil, nil, 0
	if len(held) == 0 {
		return nil
	}
	_, err := w.pw.WriteRows(held)
	return err
}

// WriteRow writes one row, its values in the table's order. A value of a
// stored column that is not the one text PostgreSQL writes for it is
// ErrPGNotTyped, naming the column: nothing of the row is written.
func (w *PGWriter) WriteRow(values []string, nulls []bool) error {
	row := make(parquet.Row, len(w.cols))
	for i, c := range w.cols {
		src := w.sourceOrder[i]
		if src >= len(nulls) || nulls[src] {
			row[i] = parquet.NullValue().Level(0, 0, i)
			continue
		}
		raw := ""
		if src < len(values) {
			raw = values[src]
		}
		if c.kind == 0 {
			row[i] = parquet.ByteArrayValue([]byte(raw)).Level(0, 1, i)
			continue
		}
		v, ok := pgTypedValueOf(c.kind, c.precision, c.scale, raw)
		if !ok {
			return &PGNotTypedError{Column: c.name}
		}
		row[i] = v.Level(0, 1, i)
	}
	if w.pw == nil {
		// What the row holds counts whatever the column: every value's
		// cell and the bytes it holds besides (a text's, a UUID's, a wide
		// DECIMAL's), the column typed or text, with a dictionary to come
		// or not.
		w.heldBytes += pgHeldRowBytes + len(row)*pgHeldCellBytes
		for i, d := range w.distinct {
			if row[i].IsNull() {
				continue
			}
			switch row[i].Kind() {
			case parquet.ByteArray, parquet.FixedLenByteArray:
				w.heldBytes += len(row[i].ByteArray())
			}
			if d == nil {
				// Typed, or a text column past a dictionary.
				continue
			}
			v := row[i].ByteArray()
			w.nonNull[i]++
			n := len(d)
			d[string(v)] = struct{}{}
			if len(d) > n {
				// A value new to the count: the copy it keeps, and its key.
				w.heldBytes += len(v) + pgDistinctKeyBytes
			}
			if float64(len(d)) > pgDictionaryMaxDistinct*pgDictionarySampleRows {
				// More than any sample takes: no dictionary, and no
				// more values kept to count.
				w.distinct[i], w.overflow[i] = nil, true
			}
		}
		w.held = append(w.held, row)
		if len(w.held) < pgDictionarySampleRows && w.heldBytes < pgDictionarySampleBytes {
			return nil
		}
		return w.open()
	}
	_, err := w.pw.WriteRows([]parquet.Row{row})
	return err
}

// SetMetadata is Writer.SetMetadata.
func (w *PGWriter) SetMetadata(key, value string) {
	if w.pw == nil {
		if w.md == nil {
			w.md = map[string]string{}
		}
		w.md[key] = value
		return
	}
	w.pw.SetKeyValueMetadata(key, value)
}

// Abort closes the file without writing what it holds, for a file its
// caller removes: the rows held are dropped, not encoded.
func (w *PGWriter) Abort() {
	w.held, w.distinct = nil, nil
	w.file.Close()
}

// Close flushes and closes the file: a table of fewer rows than the sample
// is written here.
func (w *PGWriter) Close() error {
	if w.pw == nil {
		if err := w.open(); err != nil {
			w.file.Close()
			return fmt.Errorf("write parquet rows: %w", err)
		}
	}
	if err := w.pw.Close(); err != nil {
		w.file.Close()
		return fmt.Errorf("close parquet writer: %w", err)
	}
	return w.file.Close()
}
