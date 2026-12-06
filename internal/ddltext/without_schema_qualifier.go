package ddltext

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

// WithoutSchemaQualifier returns a CREATE TABLE statement with the database
// part of the table's name taken out (CREATE TABLE shop.t becomes CREATE TABLE
// t), and true. Every other byte is kept. A statement that is not a CREATE
// TABLE, or whose name has no database part, comes back as it is, with true.
// One whose name has a database part this cannot take out cleanly (a comment
// inside the name, a name of three parts) returns "" and false: the caller
// then has no statement to use, rather than one that still names a database.
//
// Why (#3545): a table's schema file is loaded into the database the loader
// selects (mysql scratch < file, myloader -B scratch). A CREATE TABLE that
// names its database creates the table there instead, which for a recorded
// statement is the live database.
//
// The statement must already be a plain CREATE TABLE: the clause of a CREATE
// TABLE IF NOT EXISTS, or the OR REPLACE, is taken out first (see
// WithoutIfNotExists).
func WithoutSchemaQualifier(stmt string) (string, bool) {
	name, isCreate := createdName(stmt)
	if !isCreate || name.Schema == "" {
		return stmt, true
	}
	loc := createTableHeadRe.FindStringIndex(stmt)
	if loc == nil {
		return "", false
	}
	start := loc[1]
	i, ok := skipRawIdent(stmt, start)
	if !ok {
		return "", false
	}
	for i < len(stmt) && IsSpace(stmt[i]) {
		i++
	}
	if i >= len(stmt) || stmt[i] != '.' {
		return "", false
	}
	i++
	for i < len(stmt) && IsSpace(stmt[i]) {
		i++
	}
	out := stmt[:start] + stmt[i:]
	// The rewrite must leave the same table with no database part.
	if got, ok := createdName(out); !ok || got.Schema != "" || got.Table != name.Table {
		return "", false
	}
	return out, true
}

// createdName reads the name a CREATE TABLE statement creates, with its
// database part in Schema ("" when it has none). isCreate is false for any
// other statement.
func createdName(stmt string) (name struct{ Schema, Table string }, isCreate bool) {
	m := VerbRe.FindStringSubmatch(Normalize(stmt))
	if m == nil || !strings.EqualFold(m[1], "CREATE TABLE") {
		return name, false
	}
	sc := Scanner{S: m[2]}
	sc.Keyword("IF NOT EXISTS")
	t, ok := sc.QualifiedName("")
	if !ok {
		return name, false
	}
	name.Schema, name.Table = t.Schema, t.Table
	return name, true
}

// createTableHeadRe matches CREATE TABLE and the space after it at the start
// of a statement, past any leading comments.
var createTableHeadRe = regexp.MustCompile(`(?is)^(?:\s+|/\*.*?\*/|--[^\n]*(?:\n|$)|#[^\n]*(?:\n|$))*CREATE\s+TABLE\s+`)

// skipRawIdent returns the offset just past the name that starts at s[i]: a
// backticked or double-quoted name, where a doubled quote stands for itself,
// or an unquoted one.
func skipRawIdent(s string, i int) (int, bool) {
	if i >= len(s) {
		return i, false
	}
	if q := s[i]; q == '`' || q == '"' {
		for j := i + 1; j < len(s); j++ {
			if s[j] != q {
				continue
			}
			if j+1 < len(s) && s[j+1] == q {
				j++
				continue
			}
			return j + 1, j > i+1
		}
		return i, false
	}
	j := i
	for j < len(s) {
		r, size := utf8.DecodeRuneInString(s[j:])
		if !IsNameRune(r) {
			break
		}
		j += size
	}
	return j, j > i
}
