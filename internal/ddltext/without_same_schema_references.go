package ddltext

import (
	"strings"
	"unicode/utf8"
)

// WithoutSameSchemaReferences returns a CREATE TABLE statement with the
// database part taken out of every REFERENCES that names schema (REFERENCES
// shop.customers(id) becomes REFERENCES customers(id)), and true. Everything
// else is kept byte for byte. A REFERENCES that names another database, or
// whose name it cannot read (a comment before it, an unclosed comment), returns
// "" and false: the caller then has no statement to use.
//
// Why (#3545): a table's schema file is loaded into the database the loader
// selects, often a scratch one beside the live tables. A foreign key that names
// the live database ties the copy to the live parent table, which then refuses
// a DELETE or UPDATE of a referenced row (1451) and an ALTER of the referenced
// column (3780) for as long as the copy exists. Without its database part the
// key points at the table of that name in the database the file is loaded into.
//
// A database name is compared byte for byte, as MySQL does on a server with
// lower_case_table_names=0: SHOP is another database than shop.
//
// Text in strings and plain comments is not read. The body of an executable
// comment (/*!50100 ... */) is, since the server runs it.
func WithoutSameSchemaReferences(stmt, schema string) (string, bool) {
	var out strings.Builder
	last := 0 // stmt[last:i] is not copied yet
	open := 0 // executable comments whose closing */ is still ahead
	for i := 0; i < len(stmt); {
		rest := stmt[i:]
		switch c := stmt[i]; {
		case strings.HasPrefix(rest, "/*!") || strings.HasPrefix(rest, "/*M!"):
			i += strings.Index(rest, "!") + 1
			for i < len(stmt) && stmt[i] >= '0' && stmt[i] <= '9' {
				i++
			}
			open++
		case strings.HasPrefix(rest, "*/") && open > 0:
			open--
			i += 2
		case strings.HasPrefix(rest, "/*"):
			end := strings.Index(rest[2:], "*/")
			if end < 0 {
				return "", false
			}
			i += 2 + end + 2
		case c == '#' || strings.HasPrefix(rest, "--") && (len(rest) == 2 || IsSpace(rest[2])):
			nl := strings.IndexByte(rest, '\n')
			if nl < 0 {
				i = len(stmt)
			} else {
				i += nl + 1
			}
		case c == '\'' || c == '"' || c == '`':
			end, ok := skipQuotedText(stmt, i)
			if !ok {
				return "", false
			}
			i = end
		default:
			r, size := utf8.DecodeRuneInString(rest)
			if !IsNameRune(r) {
				i += size
				continue
			}
			j := i
			for j < len(stmt) {
				r, size := utf8.DecodeRuneInString(stmt[j:])
				if !IsNameRune(r) {
					break
				}
				j += size
			}
			word := stmt[i:j]
			i = j
			if !strings.EqualFold(word, "REFERENCES") {
				continue
			}
			// The referenced name: [database.]table, written out.
			for i < len(stmt) && IsSpace(stmt[i]) {
				i++
			}
			nameStart := i
			first, ok := skipRawIdent(stmt, nameStart)
			if !ok {
				return "", false
			}
			k := first
			for k < len(stmt) && IsSpace(stmt[k]) {
				k++
			}
			if k >= len(stmt) || stmt[k] != '.' {
				i = first // no database part
				continue
			}
			if unquoteIdent(stmt[nameStart:first]) != schema {
				return "", false
			}
			k++
			for k < len(stmt) && IsSpace(stmt[k]) {
				k++
			}
			if _, ok := skipRawIdent(stmt, k); !ok {
				return "", false
			}
			out.WriteString(stmt[last:nameStart])
			last = k
			i = k
		}
	}
	out.WriteString(stmt[last:])
	return out.String(), true
}

// skipQuotedText returns the offset just past the quoted text that starts at s[i]
// (a string or a quoted name). A doubled quote stands for itself; inside a
// string, a backslash escapes the next byte.
func skipQuotedText(s string, i int) (int, bool) {
	q := s[i]
	for j := i + 1; j < len(s); j++ {
		switch {
		case s[j] == '\\' && q != '`':
			j++
		case s[j] == q:
			if j+1 < len(s) && s[j+1] == q {
				j++
				continue
			}
			return j + 1, true
		}
	}
	return len(s), false
}

// unquoteIdent returns a name as written by skipRawIdent without its quotes,
// a doubled quote read as one.
func unquoteIdent(raw string) string {
	if len(raw) >= 2 && (raw[0] == '`' || raw[0] == '"') && raw[len(raw)-1] == raw[0] {
		q := string(raw[0])
		return strings.ReplaceAll(raw[1:len(raw)-1], q+q, q)
	}
	return raw
}

// SplitCreateTable reads a plain CREATE TABLE statement as the table's name
// (unquoted) and the text after the name, and true. Comments before CREATE
// are dropped. A statement that is not a plain CREATE TABLE, whose name has a
// database part, or that has an executable comment before its name, returns
// false.
func SplitCreateTable(stmt string) (table, rest string, ok bool) {
	name, isCreate := createdName(stmt)
	if !isCreate || name.Schema != "" {
		return "", "", false
	}
	loc := createTableHeadRe.FindStringIndex(stmt)
	if loc == nil {
		return "", "", false
	}
	head := stmt[:loc[1]]
	if strings.Contains(head, "/*!") || strings.Contains(head, "/*M!") {
		return "", "", false
	}
	end, ok := skipRawIdent(stmt, loc[1])
	if !ok {
		return "", "", false
	}
	table = unquoteIdent(stmt[loc[1]:end])
	if table != name.Table {
		return "", "", false
	}
	return table, stmt[end:], true
}
