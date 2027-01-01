package pgshim

import "fmt"

// DEALLOCATE (#3970). psycopg 3 prepares a statement by itself once it ran
// more than five times, and sends DEALLOCATE ALL after a ROLLBACK, as a
// statement of its own. The statements it means are the ones the client
// prepared with the extended protocol, which the port keeps (extState.stmts)
// and has parsed on the source where they ran there, so the port answers it.

// deallocateStmt reads a statement that is one DEALLOCATE [PREPARE] name or
// DEALLOCATE [PREPARE] ALL, nil for any other. A name is read as PostgreSQL
// keeps it (nameWords): "ALL" in quotes is a name.
func deallocateStmt(qstr string) *sessionCmd {
	w, ok := nameWords(qstr)
	if !ok || len(w) < 2 || w[0].quoted || w[0].text != "deallocate" {
		return nil
	}
	w = w[1:]
	if len(w) == 2 && !w[0].quoted && w[0].text == "prepare" {
		w = w[1:]
	}
	if len(w) != 1 {
		return nil
	}
	if !w[0].quoted && w[0].text == "all" {
		return &sessionCmd{kind: cmdDeallocate, all: true}
	}
	return &sessionCmd{kind: cmdDeallocate, name: w[0].text}
}

// deallocate drops the client's prepared statement c names, or every named
// one, here and on the source where it was parsed there. As on PostgreSQL,
// the unnamed statement stays with ALL, and a portal already bound goes on.
func (s *session) deallocate(c *sessionCmd) *pgErr {
	if !c.all {
		if _, ok := s.ext.stmts[c.name]; !ok {
			return &pgErr{"26000", fmt.Sprintf("prepared statement %q does not exist", c.name)}
		}
	}
	for name := range s.ext.stmts {
		if name != "" && (c.all || name == c.name) {
			delete(s.ext.stmts, name)
		}
	}
	// A connection to be reset before its next use (needsReset) holds none:
	// claimSource cleared them.
	up := s.up
	if up == nil || !s.hasSource() {
		return nil
	}
	there := false
	for name := range up.stmts {
		if name != "" && (c.all || name == c.name) {
			delete(up.stmts, name)
			there = true
		}
	}
	if !there {
		return nil
	}
	// The port's own text, never the client's.
	text := "DEALLOCATE ALL"
	if !c.all {
		text = "DEALLOCATE " + quoteIdentAlways(c.name)
	}
	_, perr, lost := s.internal(up, text)
	if lost != nil {
		s.loseSource(lost.why)
		return s.lostError(lost)
	}
	return perr
}
