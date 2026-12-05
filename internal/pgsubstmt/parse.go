package pgsubstmt

import (
	"errors"
	"fmt"
	"unicode/utf8"
)

// Verb is which subscription statement a Statement is.
type Verb int

const (
	Create Verb = iota + 1
	Alter
	Drop
)

func (v Verb) String() string {
	switch v {
	case Create:
		return "CREATE SUBSCRIPTION"
	case Alter:
		return "ALTER SUBSCRIPTION"
	case Drop:
		return "DROP SUBSCRIPTION"
	}
	return "?"
}

// Action is what an ALTER SUBSCRIPTION does.
type Action int

const (
	NoAction           Action = iota
	Enable                    // ENABLE
	Disable                   // DISABLE
	SetConnection             // CONNECTION '...'
	SetOptions                // SET ( ... )
	SetPublication            // SET PUBLICATION a, b [WITH (...)]
	AddPublication            // ADD PUBLICATION a, b [WITH (...)]
	DropPublication           // DROP PUBLICATION a, b [WITH (...)]
	RefreshPublication        // REFRESH PUBLICATION [WITH (...)]
	Skip                      // SKIP ( ... )
	OwnerTo                   // OWNER TO role
	RenameTo                  // RENAME TO name
)

// Option is one item of a WITH ( ... ), SET ( ... ) or SKIP ( ... ) list,
// in the order written. Which names exist, which repeat (PostgreSQL refuses
// a repeated one, "conflicting or redundant options", in the same loop that
// refuses an unknown one) and what their values mean is for the caller.
type Option struct {
	// Name in lower case.
	Name string
	// Value as written: a string's content with its escapes read, a word in
	// lower case (NONE is "none"), a number as written with its sign.
	Value string
	// HasValue is false for a name alone, WITH (copy_data).
	HasValue bool
	// Pos is where the name is, in characters from 1.
	Pos int
}

// Statement is one CREATE, ALTER or DROP SUBSCRIPTION, read whole.
type Statement struct {
	Verb Verb
	// Name is the subscription's name as PostgreSQL keeps it: folded to
	// lower case from A to Z unless quoted, and cut to 63 bytes (never in
	// the middle of a character), NameTruncated then set.
	Name          string
	NameTruncated bool
	// Connection is the connection string's content (CREATE, ALTER ...
	// CONNECTION). It holds the source's password.
	Connection    string
	HasConnection bool
	Publications  []string
	Options       []Option
	// Action is what an ALTER does.
	Action Action
	// NewName is OWNER TO's role or RENAME TO's name.
	NewName string
	// IfExists and Behavior ("cascade", "restrict" or "") are DROP's.
	IfExists bool
	Behavior string
}

// ErrNotSubscription is Parse's answer to a text whose statement is not one
// of the three. Changes may still hold such a text (the words inside a
// value): Parse reads only a statement that starts with them.
var ErrNotSubscription = errors.New("not a CREATE, ALTER or DROP SUBSCRIPTION")

// ErrSeveral is Parse's answer to a text of more than one statement.
var ErrSeveral = errors.New("more than one statement")

// Error is a statement PostgreSQL would refuse to read, with its SQLSTATE,
// its words and where (characters from 1), as PostgreSQL 15 to 18 say it.
type Error struct {
	Code     string
	Message  string
	Position int
}

func (e *Error) Error() string { return e.Message }

// nameDataLen is PostgreSQL's NAMEDATALEN: a name keeps 63 bytes.
const nameDataLen = 64

// Parse reads text as one CREATE, ALTER or DROP SUBSCRIPTION, as
// PostgreSQL's grammar reads it, with standard_conforming_strings on.
//
// It is the grammar only: which options exist and what their values mean is
// the caller's, and a reserved keyword where a name goes (DROP SUBSCRIPTION
// select) is taken as the name, which PostgreSQL refuses.
func Parse(text string) (*Statement, error) {
	res := lex(text, lexOptions{})
	toks := res.toks
	// Semicolons cut statements; empty ones are nothing.
	var stmts [][]token
	start := 0
	for i := 0; i <= len(toks); i++ {
		if i < len(toks) && !(toks[i].kind == kOp && toks[i].text == ";") {
			continue
		}
		if i > start {
			stmts = append(stmts, toks[start:i])
		}
		start = i + 1
	}
	if len(stmts) == 0 {
		return nil, ErrNotSubscription
	}
	first := stmts[0]
	if len(first) < 2 || first[0].kind != kWord || !verbs[first[0].text] || first[1].kind != kWord || first[1].text != "subscription" {
		if len(stmts) > 1 {
			for _, st := range stmts[1:] {
				if len(st) >= 2 && st[0].kind == kWord && verbs[st[0].text] && st[1].kind == kWord && st[1].text == "subscription" {
					return nil, ErrSeveral
				}
			}
		}
		return nil, ErrNotSubscription
	}
	if len(stmts) > 1 {
		return nil, ErrSeveral
	}
	p := &parser{text: text, toks: first, i: 2}
	// Past the statement's last token: the semicolon, or the end of text.
	p.end, p.semi = len(text), -1
	if after := len(first); after < len(toks) {
		p.end, p.semi = toks[after].start, toks[after].start
	}
	if res.openComment >= 0 && len(stmts) == 1 {
		p.openComment = res.openComment
	} else {
		p.openComment = -1
	}
	st := &Statement{}
	var err error
	switch first[0].text {
	case "create":
		st.Verb = Create
		err = p.create(st)
	case "alter":
		st.Verb = Alter
		err = p.alter(st)
	case "drop":
		st.Verb = Drop
		err = p.drop(st)
	}
	if err == nil {
		err = p.done()
	}
	if err != nil {
		return nil, err
	}
	return st, nil
}

type parser struct {
	text string
	toks []token
	i    int
	// end is where the statement's text ends, for "at end of input".
	end int
	// openComment is where a comment that never closes starts, -1 if none.
	openComment int
	// semi is where the semicolon that ends the statement is, -1 if none:
	// PostgreSQL reads it as a token, so a statement cut short there is a
	// syntax error at or near ";".
	semi int
}

// pos is byte offset b in characters from 1.
func (p *parser) pos(b int) int { return utf8.RuneCountInString(p.text[:b]) + 1 }

func (p *parser) peek() (token, bool) {
	if p.i < len(p.toks) {
		return p.toks[p.i], true
	}
	return token{}, false
}

// fail is PostgreSQL's error at the token p stands on.
func (p *parser) fail() error {
	t, ok := p.peek()
	if !ok {
		if p.openComment >= 0 {
			return &Error{"42601", fmt.Sprintf("unterminated /* comment at or near \"%s\"", p.text[p.openComment:]), p.pos(p.openComment)}
		}
		if p.semi >= 0 {
			return &Error{"42601", `syntax error at or near ";"`, p.pos(p.semi)}
		}
		return &Error{"42601", "syntax error at end of input", p.pos(p.end)}
	}
	return p.failAt(t)
}

func (p *parser) failAt(t token) error {
	switch {
	case t.unclosed && t.kind == kString:
		return &Error{"42601", fmt.Sprintf("unterminated quoted string at or near \"%s\"", t.raw), p.pos(t.start)}
	case t.unclosed && t.kind == kQuoted:
		return &Error{"42601", fmt.Sprintf("unterminated quoted identifier at or near \"%s\"", t.raw), p.pos(t.start)}
	case t.badEscape:
		return &Error{"42601", "invalid Unicode escape", p.pos(t.start)}
	case t.kind == kQuoted && t.text == "":
		return &Error{"42601", fmt.Sprintf("zero-length delimited identifier at or near \"%s\"", t.raw), p.pos(t.start)}
	}
	return &Error{"42601", fmt.Sprintf("syntax error at or near \"%s\"", t.raw), p.pos(t.start)}
}

// keyword takes the word w, if p stands on it.
func (p *parser) keyword(w string) bool {
	if t, ok := p.peek(); ok && t.kind == kWord && t.text == w {
		p.i++
		return true
	}
	return false
}

func (p *parser) expect(w string) error {
	if !p.keyword(w) {
		return p.fail()
	}
	return nil
}

func (p *parser) op(c string) bool {
	if t, ok := p.peek(); ok && t.kind == kOp && t.text == c {
		p.i++
		return true
	}
	return false
}

// name reads a name: a word, or a quoted name that is not empty.
func (p *parser) name() (string, bool, error) {
	t, ok := p.peek()
	if !ok {
		return "", false, p.fail()
	}
	if t.kind == kWord || t.kind == kQuoted && t.text != "" && !t.unclosed && !t.badEscape {
		p.i++
		name, cut := truncateName(t.text)
		return name, cut, nil
	}
	return "", false, p.failAt(t)
}

// truncateName cuts a name to the 63 bytes PostgreSQL keeps, never in the
// middle of a character.
func truncateName(s string) (string, bool) {
	if len(s) < nameDataLen {
		return s, false
	}
	n := nameDataLen - 1
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n], true
}

// sconst reads a string constant.
func (p *parser) sconst() (string, error) {
	t, ok := p.peek()
	if !ok {
		return "", p.fail()
	}
	if t.kind != kString || t.unclosed || t.badEscape {
		return "", p.failAt(t)
	}
	p.i++
	return t.text, nil
}

func (p *parser) nameList() ([]string, error) {
	var out []string
	for {
		n, _, err := p.name()
		if err != nil {
			return nil, err
		}
		out = append(out, n)
		if !p.op(",") {
			return out, nil
		}
	}
}

// definition reads ( name [= value], ... ).
func (p *parser) definition() ([]Option, error) {
	if !p.op("(") {
		return nil, p.fail()
	}
	var out []Option
	for {
		t, ok := p.peek()
		if !ok || t.kind != kWord && !(t.kind == kQuoted && t.text != "" && !t.unclosed) {
			return nil, p.fail()
		}
		p.i++
		o := Option{Name: t.text, Pos: p.pos(t.start)}
		if p.op("=") {
			v, err := p.defArg()
			if err != nil {
				return nil, err
			}
			o.Value, o.HasValue = v, true
		}
		out = append(out, o)
		if p.op(")") {
			return out, nil
		}
		if !p.op(",") {
			return nil, p.fail()
		}
	}
}

// defArg reads an option's value: a word, a string, or a number with an
// optional sign.
func (p *parser) defArg() (string, error) {
	t, ok := p.peek()
	if !ok {
		return "", p.fail()
	}
	sign := ""
	if t.kind == kOp && (t.text == "-" || t.text == "+") {
		p.i++
		sign = t.text
		if t, ok = p.peek(); !ok {
			return "", p.fail()
		}
		if t.kind != kNumber {
			return "", p.failAt(t)
		}
	}
	switch {
	case t.kind == kWord || t.kind == kNumber:
		p.i++
		return sign + t.text, nil
	case (t.kind == kString || t.kind == kQuoted && t.text != "") && !t.unclosed && !t.badEscape:
		p.i++
		return t.text, nil
	}
	return "", p.failAt(t)
}

// optDefinition reads an optional WITH ( ... ).
func (p *parser) optDefinition() ([]Option, error) {
	if !p.keyword("with") {
		return nil, nil
	}
	return p.definition()
}

// done says the statement ends here.
func (p *parser) done() error {
	if _, ok := p.peek(); ok || p.openComment >= 0 {
		return p.fail()
	}
	return nil
}

// CREATE SUBSCRIPTION name CONNECTION 'conninfo' PUBLICATION a [, ...] [WITH ( ... )]
func (p *parser) create(st *Statement) (err error) {
	if st.Name, st.NameTruncated, err = p.name(); err != nil {
		return err
	}
	if err = p.expect("connection"); err != nil {
		return err
	}
	if st.Connection, err = p.sconst(); err != nil {
		return err
	}
	st.HasConnection = true
	if err = p.expect("publication"); err != nil {
		return err
	}
	if st.Publications, err = p.nameList(); err != nil {
		return err
	}
	st.Options, err = p.optDefinition()
	return err
}

// ALTER SUBSCRIPTION name { ENABLE | DISABLE | CONNECTION '...' | SET ( ... )
// | SET / ADD / DROP PUBLICATION a [, ...] [WITH ( ... )]
// | REFRESH PUBLICATION [WITH ( ... )] | SKIP ( ... ) | OWNER TO role
// | RENAME TO name }
func (p *parser) alter(st *Statement) (err error) {
	if st.Name, st.NameTruncated, err = p.name(); err != nil {
		return err
	}
	switch {
	case p.keyword("enable"):
		st.Action = Enable
	case p.keyword("disable"):
		st.Action = Disable
	case p.keyword("connection"):
		st.Action = SetConnection
		if st.Connection, err = p.sconst(); err != nil {
			return err
		}
		st.HasConnection = true
	case p.keyword("set"):
		if p.keyword("publication") {
			st.Action = SetPublication
			return p.publications(st)
		}
		st.Action = SetOptions
		st.Options, err = p.definition()
	case p.keyword("add"):
		st.Action = AddPublication
		if err = p.expect("publication"); err != nil {
			return err
		}
		return p.publications(st)
	case p.keyword("drop"):
		st.Action = DropPublication
		if err = p.expect("publication"); err != nil {
			return err
		}
		return p.publications(st)
	case p.keyword("refresh"):
		st.Action = RefreshPublication
		if err = p.expect("publication"); err != nil {
			return err
		}
		st.Options, err = p.optDefinition()
	case p.keyword("skip"):
		st.Action = Skip
		st.Options, err = p.definition()
	case p.keyword("owner"):
		st.Action = OwnerTo
		if err = p.expect("to"); err != nil {
			return err
		}
		st.NewName, _, err = p.name()
	case p.keyword("rename"):
		st.Action = RenameTo
		if err = p.expect("to"); err != nil {
			return err
		}
		st.NewName, _, err = p.name()
	default:
		return p.fail()
	}
	return err
}

func (p *parser) publications(st *Statement) (err error) {
	if st.Publications, err = p.nameList(); err != nil {
		return err
	}
	st.Options, err = p.optDefinition()
	return err
}

// DROP SUBSCRIPTION [IF EXISTS] name [CASCADE | RESTRICT]
func (p *parser) drop(st *Statement) (err error) {
	// IF EXISTS, unless the subscription is called if.
	if t, ok := p.peek(); ok && t.kind == kWord && t.text == "if" && p.i+1 < len(p.toks) {
		if n := p.toks[p.i+1]; n.kind == kWord && n.text == "exists" {
			p.i += 2
			st.IfExists = true
		}
	}
	if st.Name, st.NameTruncated, err = p.name(); err != nil {
		return err
	}
	switch {
	case p.keyword("cascade"):
		st.Behavior = "cascade"
	case p.keyword("restrict"):
		st.Behavior = "restrict"
	}
	return nil
}
