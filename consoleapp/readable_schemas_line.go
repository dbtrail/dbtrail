package consoleapp

import (
	"fmt"
	"strings"

	"github.com/dbtrail/dbtrail/internal/console"
)

// readableSchemasLine says that a server added with no databases named
// records only the ones its capture user can read (decision of 2026-12-04),
// and how a database made later gets recorded: by naming it, with edit (the
// command as the surface spells it, editSchemasCommand). Shared by `server
// add` and CHANGE REPLICATION SOURCE TO on the MySQL port.
func readableSchemasLine(server, user, edit string, schemas, unlisted []string) string {
	s := fmt.Sprintf("%q records only the databases %s can read: %s.", server, user, console.NamesUpTo(schemas, console.MaxNamesSaid, false))
	if len(schemas) > console.MaxNamesSaid {
		s += " The server's page in the web interface lists them all."
	}
	if len(unlisted) > 0 {
		s += fmt.Sprintf(" Not recorded, though it can read them: %s (a comma, or a space at an end of a name, cannot be in a list of databases).",
			console.NamesUpTo(unlisted, console.MaxNamesSaid, true))
	}
	return s + " A database made later is recorded once you name it:  " + edit
}

// editSchemasCommand is the command that adds a database to server's list:
// the list as it is, then the new one. A list too long to say whole is left
// as a placeholder.
func editSchemasCommand(prefix, server string, schemas []string) string {
	list := strings.Join(schemas, ",")
	if len(schemas) > console.MaxNamesSaid {
		list = "<its list>"
	}
	return prefix + " " + mysqlLineUser(server) + " --schemas " + shellWord(list+",<database>")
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
