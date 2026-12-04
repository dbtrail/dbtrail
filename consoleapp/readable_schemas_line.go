package consoleapp

import (
	"fmt"
	"strings"
)

// readableSchemasLine says that a server added with no databases named
// records only the ones its capture user can read (decision of 2026-12-04),
// and how a database made later gets recorded: by naming it, with edit (the
// command as the surface spells it, editSchemasCommand). Shared by `server
// add` and CHANGE REPLICATION SOURCE TO on the MySQL port.
func readableSchemasLine(server, user, edit string, schemas, unlisted []string) string {
	s := fmt.Sprintf("%q records only the databases %s can read: %s.", server, user, strings.Join(schemas, ", "))
	if len(unlisted) > 0 {
		q := make([]string, len(unlisted))
		for i, u := range unlisted {
			q[i] = fmt.Sprintf("%q", u)
		}
		s += fmt.Sprintf(" Not recorded, though it can read them: %s (a comma, or a space at an end of a name, cannot be in a list of databases).", strings.Join(q, ", "))
	}
	return s + " A database made later is recorded once you name it:  " + edit
}

// editSchemasCommand is the command that adds a database to server's list.
func editSchemasCommand(prefix, server string, schemas []string) string {
	return prefix + " " + mysqlLineUser(server) + " --schemas " + shellWord(strings.Join(schemas, ",")+",<database>")
}

// shellWord is w as one word for a POSIX shell: as is when it holds only
// letters, digits and , _ . -, else in single quotes (the <database>
// placeholder always is: a bare < is a redirection).
func shellWord(w string) string {
	for _, c := range w {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == ',', c == '_', c == '.', c == '-':
		default:
			return "'" + strings.ReplaceAll(w, "'", `'\''`) + "'"
		}
	}
	return w
}
