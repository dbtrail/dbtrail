package replicastmt

import (
	"errors"
	"fmt"
	"strings"
)

// Verb is which replication statement a text is.
type Verb int

const (
	VerbNone Verb = iota
	// VerbChangeSource: CHANGE REPLICATION SOURCE TO / CHANGE MASTER TO.
	VerbChangeSource
	// VerbChangeFilter: CHANGE REPLICATION FILTER.
	VerbChangeFilter
	VerbStart
	VerbStop
	VerbReset
	// VerbShow: SHOW REPLICA / SLAVE STATUS, SHOW ALL SLAVES STATUS.
	VerbShow
)

// Spelling is which of MySQL's two vocabularies the statement used: REPLICA
// and SOURCE (MySQL 8.0.22 and later), or SLAVE and MASTER (older MySQL,
// MariaDB). SHOW SLAVE STATUS answers with the old column names, SHOW
// REPLICA STATUS with the new ones.
type Spelling int

const (
	SpellingReplica Spelling = iota
	SpellingSlave
)

// Statement is one replication statement, read.
type Statement struct {
	Verb     Verb
	Spelling Spelling
	// Channel is the channel named (FOR CHANNEL 'x', or MariaDB's
	// connection name: CHANGE MASTER 'x' TO, START SLAVE 'x', SHOW SLAVE 'x'
	// STATUS), lower-cased as MySQL stores it. ChannelGiven tells
	// FOR CHANNEL '' (the default channel, given) from no channel at all.
	Channel      string
	ChannelGiven bool
	// ConnectionName: the channel was named MariaDB's way, in front of TO or
	// STATUS or after REPLICA/SLAVE, not with FOR CHANNEL. MySQL does not take
	// that syntax, so only a MariaDB client sends it, and SHOW SLAVE 'x'
	// STATUS answers with MariaDB's columns.
	ConnectionName bool
	// All: START / STOP ALL SLAVES, SHOW ALL SLAVES STATUS (MariaDB).
	All bool
	// ResetAll: RESET REPLICA ALL.
	ResetAll bool
	// IOThread / SQLThread: the thread types START or STOP named; neither
	// means both.
	IOThread, SQLThread bool
	// Until: START ... UNTIL was given (its condition is not read).
	Until bool
	// ConnectionOptions names the options START was given for its own
	// connection (USER, PASSWORD, DEFAULT_AUTH, PLUGIN_DIR). Their values are
	// not kept: PASSWORD is a secret, and nothing here uses them.
	ConnectionOptions []string
	// Options are CHANGE's options in the order given. A name given twice is
	// in the list twice; Option returns the last, as MySQL keeps the last.
	Options []Option
}

// Option is one name = value of CHANGE.
type Option struct {
	// Name is the option's keyword as MySQL 8.0.23+ spells it
	// (SOURCE_HOST for MASTER_HOST), or MariaDB's own (MASTER_USE_GTID).
	Name string
	// Value is the string, number or word given; for a list, its items.
	Value string
	List  []string
	// Null: the value was NULL.
	Null bool
	// OldName: the option was written with its old MASTER_ keyword
	// (MASTER_HOST for SOURCE_HOST). False for an option that has one
	// keyword only. MySQL 8.4 knows the new keywords alone, so a statement
	// that mixes the two is a syntax error there (verified); 8.0 takes it.
	OldName bool
}

// Option returns the last value given for the option name (canonical
// spelling), and whether it was given.
func (s *Statement) Option(name string) (Option, bool) {
	for i := len(s.Options) - 1; i >= 0; i-- {
		if s.Options[i].Name == name {
			return s.Options[i], true
		}
	}
	return Option{}, false
}

// Error is a refusal to read a statement, as a MySQL error code and its
// message. The message never holds a value of the statement.
type Error struct {
	Code    uint16
	Message string
}

func (e *Error) Error() string { return e.Message }

// MySQL's codes for the refusals Parse makes.
const (
	CodeParse          = 1064 // ER_PARSE_ERROR
	CodeChannelInvalid = 3076 // "Couldn't create channel: Channel name is either invalid or too long."
)

// ErrNotReplication: the text is not a replication statement.
var ErrNotReplication = errors.New("not a replication statement")

// maxChannelLen is MySQL's longest channel name.
const maxChannelLen = 64

func syntaxErr(format string, args ...any) *Error {
	return &Error{Code: CodeParse, Message: "You have an error in your SQL syntax: " + fmt.Sprintf(format, args...) +
		" (DBTrail does not repeat the statement's text, which can hold a password)"}
}

// Parse reads one replication statement. It returns ErrNotReplication when
// text is not one, and an *Error when it is one that cannot be read.
// Executable comments are refused: a replication statement is read as
// written, not as one server version or another would run it.
func Parse(text string) (*Statement, error) {
	res := lex(text, lexOptions{escSingle: true, escDouble: true})
	toks := res.toks
	if res.sawExec {
		// Read as the server would run it: is it one of these?
		if verbOf(lex(text, lexOptions{escSingle: true, escDouble: true, execAsCode: true}).toks) == VerbNone && !Changes(text) {
			return nil, ErrNotReplication
		}
		return nil, syntaxErr("an executable comment (/*! ... */) is not read in a replication statement")
	}
	if verbOf(toks) == VerbNone {
		return nil, ErrNotReplication
	}
	switch res.state {
	case lexOpenString:
		return nil, syntaxErr("a quoted string is not closed")
	case lexOpenOther:
		return nil, syntaxErr("a comment or quoted name is not closed")
	}
	for len(toks) > 0 && isPunct(toks[len(toks)-1], ";") {
		toks = toks[:len(toks)-1]
	}
	for _, t := range toks {
		if isPunct(t, ";") {
			return nil, syntaxErr("more than one statement in one query; send one statement at a time")
		}
	}
	p := &parser{toks: toks}
	st, err := p.statement()
	if err != nil {
		return nil, err
	}
	if p.i < len(p.toks) {
		return nil, syntaxErr("unexpected %s after the statement", p.describe(p.i))
	}
	return st, nil
}

func isPunct(t token, v string) bool { return t.kind == tokPunct && t.val == v }

// verbOf is which statement the first words open, VerbNone for any other.
func verbOf(toks []token) Verb {
	w := func(i int) string {
		if i < len(toks) && toks[i].kind == tokWord {
			return toks[i].val
		}
		return ""
	}
	switch w(0) {
	case "change":
		switch w(1) {
		case "master":
			return VerbChangeSource
		case "replication":
			switch w(2) {
			case "filter":
				return VerbChangeFilter
			}
			return VerbChangeSource
		}
	case "start", "stop":
		v := VerbStart
		if w(0) == "stop" {
			v = VerbStop
		}
		switch w(1) {
		case "replica", "slave":
			return v
		case "all":
			if s := w(2); s == "slaves" || s == "replicas" {
				return v
			}
		}
	case "reset":
		switch w(1) {
		case "replica", "slave":
			return VerbReset
		}
	case "show":
		switch w(1) {
		case "replica", "slave":
			// SHOW SLAVE HOSTS / SHOW REPLICAS are other statements.
			for _, i := range []int{2, 3} {
				if w(i) == "status" {
					return VerbShow
				}
			}
			if i := 2; i < len(toks) && (toks[i].kind == tokString || toks[i].kind == tokQuoted) && w(3) == "status" {
				return VerbShow
			}
		case "all":
			if s := w(2); (s == "slaves" || s == "replicas") && w(3) == "status" {
				return VerbShow
			}
		}
	}
	return VerbNone
}

type parser struct {
	toks []token
	i    int
}

func (p *parser) peekWord(i int) string {
	if p.i+i < len(p.toks) && p.toks[p.i+i].kind == tokWord {
		return p.toks[p.i+i].val
	}
	return ""
}

func (p *parser) accept(word string) bool {
	if p.peekWord(0) == word {
		p.i++
		return true
	}
	return false
}

func (p *parser) acceptPunct(v string) bool {
	if p.i < len(p.toks) && isPunct(p.toks[p.i], v) {
		p.i++
		return true
	}
	return false
}

func (p *parser) expect(word string) error {
	if !p.accept(word) {
		return syntaxErr("expected %s, found %s", strings.ToUpper(word), p.describe(p.i))
	}
	return nil
}

// describe names the token at i without its value: a keyword this package
// knows is named, anything else by its kind and position.
func (p *parser) describe(i int) string {
	if i >= len(p.toks) {
		return "the end of the statement"
	}
	t := p.toks[i]
	switch t.kind {
	case tokWord:
		if knownWords[t.val] || optionByName(t.val) != nil {
			return strings.ToUpper(t.val)
		}
		return fmt.Sprintf("a word that is not a keyword here (word %d of the statement)", i+1)
	case tokString:
		return "a quoted string"
	case tokNumber:
		return "a number"
	case tokQuoted:
		return "a `quoted` name"
	}
	return fmt.Sprintf("%q", t.val)
}

// knownWords are the keywords of these statements, which describe may name.
var knownWords = map[string]bool{
	"change": true, "replication": true, "source": true, "master": true, "filter": true, "to": true,
	"for": true, "channel": true, "start": true, "stop": true, "reset": true, "show": true, "replica": true,
	"slave": true, "all": true, "slaves": true, "replicas": true, "status": true, "io_thread": true,
	"sql_thread": true, "until": true, "user": true, "password": true, "default_auth": true, "plugin_dir": true,
	"null": true,
}

func (p *parser) statement() (*Statement, error) {
	st := &Statement{Verb: verbOf(p.toks)}
	switch p.toks[p.i].val {
	case "change":
		p.i++
		return st, p.change(st)
	case "start", "stop":
		p.i++
		return st, p.startStop(st)
	case "reset":
		p.i++
		return st, p.reset(st)
	default:
		p.i++
		return st, p.show(st)
	}
}

// replicaWord reads REPLICA or SLAVE (and ALL SLAVES / ALL REPLICAS when all
// is allowed), setting the spelling.
func (p *parser) replicaWord(st *Statement, all bool) error {
	switch {
	case p.accept("replica"):
		st.Spelling = SpellingReplica
	case p.accept("slave"):
		st.Spelling = SpellingSlave
	case all && p.accept("all"):
		st.All = true
		switch {
		case p.accept("replicas"):
			st.Spelling = SpellingReplica
		case p.accept("slaves"):
			st.Spelling = SpellingSlave
		default:
			return syntaxErr("expected SLAVES or REPLICAS after ALL, found %s", p.describe(p.i))
		}
	default:
		return syntaxErr("expected REPLICA or SLAVE, found %s", p.describe(p.i))
	}
	return nil
}

// connectionName reads MariaDB's connection name, the channel in front of
// TO or STATUS or after REPLICA/SLAVE: a string, a `quoted` name, or a bare
// word that is not one of the keywords that can follow there.
func (p *parser) connectionName(st *Statement, stop ...string) error {
	if p.i >= len(p.toks) {
		return nil
	}
	t := p.toks[p.i]
	switch t.kind {
	case tokString, tokQuoted:
	case tokWord:
		for _, s := range stop {
			if t.val == s {
				return nil
			}
		}
		if knownWords[t.val] {
			return nil
		}
	default:
		return nil
	}
	p.i++
	if err := setChannel(st, t.val); err != nil {
		return err
	}
	st.ConnectionName = true
	return nil
}

func setChannel(st *Statement, name string) error {
	if st.ChannelGiven {
		return syntaxErr("the channel is named twice")
	}
	if len(name) > maxChannelLen || strings.TrimSpace(name) != name {
		return &Error{Code: CodeChannelInvalid, Message: "Couldn't create channel: Channel name is either invalid or too long."}
	}
	st.Channel, st.ChannelGiven = strings.ToLower(name), true
	return nil
}

// forChannel reads an optional FOR CHANNEL 'name'.
func (p *parser) forChannel(st *Statement) error {
	if !p.accept("for") {
		return nil
	}
	if err := p.expect("channel"); err != nil {
		return err
	}
	if p.i >= len(p.toks) || p.toks[p.i].kind != tokString {
		return syntaxErr("expected the channel name as a quoted string after FOR CHANNEL, found %s", p.describe(p.i))
	}
	name := p.toks[p.i].val
	p.i++
	return setChannel(st, name)
}

func (p *parser) change(st *Statement) error {
	switch {
	case p.accept("master"):
		st.Spelling = SpellingSlave
		if err := p.connectionName(st, "to"); err != nil {
			return err
		}
		if err := p.expect("to"); err != nil {
			return err
		}
	case p.accept("replication"):
		if p.accept("filter") {
			return p.filters(st)
		}
		if err := p.expect("source"); err != nil {
			return err
		}
		if err := p.expect("to"); err != nil {
			return err
		}
	}
	// MySQL 8.0 takes either vocabulary's option keywords under either
	// statement, mixed too (verified); 8.4 dropped the old keywords. Both are
	// read here, under both statements.
	for n := 1; ; n++ {
		if p.i >= len(p.toks) || p.toks[p.i].kind != tokWord || p.peekWord(0) == "for" {
			return syntaxErr("expected an option (option %d), found %s", n, p.describe(p.i))
		}
		word := p.toks[p.i].val
		def := optionByName(word)
		if def == nil {
			return syntaxErr("option %d is not an option of CHANGE REPLICATION SOURCE TO or CHANGE MASTER TO", n)
		}
		p.i++
		if !p.acceptPunct("=") {
			return syntaxErr("expected = after %s", def.name)
		}
		opt, err := p.value(def)
		if err != nil {
			return err
		}
		opt.OldName = def.alias != "" && word == strings.ToLower(def.alias)
		st.Options = append(st.Options, opt)
		if !p.acceptPunct(",") {
			break
		}
	}
	return p.forChannel(st)
}

// value reads the value of option def.
func (p *parser) value(def *optionDef) (Option, error) {
	opt := Option{Name: def.name}
	bad := func() (Option, error) {
		return opt, syntaxErr("%s takes %s, found %s", def.name, def.kind.what(), p.describe(p.i))
	}
	if p.i >= len(p.toks) {
		return bad()
	}
	t := p.toks[p.i]
	switch def.kind {
	case kString:
		if t.kind != tokString {
			return bad()
		}
		opt.Value = t.val
	case kNumber:
		if t.kind != tokNumber {
			return bad()
		}
		opt.Value = t.val
	case kStringOrNull:
		switch {
		case t.kind == tokString:
			opt.Value = t.val
		case t.kind == tokWord && t.val == "null":
			opt.Null = true
		default:
			return bad()
		}
	case kWord:
		if t.kind != tokWord || !def.words[t.val] {
			return bad()
		}
		opt.Value = t.val
	case kWordOrString:
		switch {
		case t.kind == tokString:
			opt.Value = t.val
		case t.kind == tokWord && def.words[t.val]:
			opt.Value = t.val
		default:
			return bad()
		}
	case kUser:
		// 'user'@'host', 'user', or NULL.
		switch {
		case t.kind == tokWord && t.val == "null":
			opt.Null = true
		case t.kind == tokString || t.kind == tokQuoted || t.kind == tokWord:
			opt.Value = t.val
			if p.i+2 < len(p.toks) && isPunct(p.toks[p.i+1], "@") {
				h := p.toks[p.i+2]
				if h.kind != tokString && h.kind != tokQuoted && h.kind != tokWord {
					return bad()
				}
				opt.Value += "@" + h.val
				p.i += 2
			}
		default:
			return bad()
		}
	case kList:
		if !isPunct(t, "(") {
			return bad()
		}
		p.i++
		items, err := p.list(def)
		if err != nil {
			return opt, err
		}
		opt.List = items
		return opt, nil
	}
	p.i++
	return opt, nil
}

// list reads the items of a parenthesised list after its "(", through ")".
func (p *parser) list(def *optionDef) ([]string, error) {
	var items []string
	if p.acceptPunct(")") {
		return items, nil
	}
	for {
		if p.i >= len(p.toks) {
			return nil, syntaxErr("the list of %s is not closed", def.name)
		}
		t := p.toks[p.i]
		switch t.kind {
		case tokNumber, tokString, tokQuoted, tokWord:
			v := t.val
			p.i++
			// db.table and ('from','to') pairs of the filters.
			for p.i+1 < len(p.toks) && isPunct(p.toks[p.i], ".") {
				v += "." + p.toks[p.i+1].val
				p.i += 2
			}
			items = append(items, v)
		case tokPunct:
			if t.val == "(" {
				p.i++
				inner, err := p.list(def)
				if err != nil {
					return nil, err
				}
				items = append(items, "("+strings.Join(inner, ",")+")")
			} else {
				return nil, syntaxErr("unexpected %s in the list of %s", p.describe(p.i), def.name)
			}
		}
		if p.acceptPunct(")") {
			return items, nil
		}
		if !p.acceptPunct(",") {
			return nil, syntaxErr("expected , or ) in the list of %s, found %s", def.name, p.describe(p.i))
		}
	}
}

// filters reads CHANGE REPLICATION FILTER's filter = (list) items.
func (p *parser) filters(st *Statement) error {
	for n := 1; ; n++ {
		if p.i >= len(p.toks) || p.toks[p.i].kind != tokWord {
			return syntaxErr("expected a filter (filter %d), found %s", n, p.describe(p.i))
		}
		name := p.toks[p.i].val
		if !filterNames[name] {
			return syntaxErr("filter %d is not a filter of CHANGE REPLICATION FILTER", n)
		}
		p.i++
		if !p.acceptPunct("=") {
			return syntaxErr("expected = after %s", strings.ToUpper(name))
		}
		if !p.acceptPunct("(") {
			return syntaxErr("%s takes a list in parentheses, found %s", strings.ToUpper(name), p.describe(p.i))
		}
		def := &optionDef{name: strings.ToUpper(name), kind: kList}
		items, err := p.list(def)
		if err != nil {
			return err
		}
		st.Options = append(st.Options, Option{Name: def.name, List: items})
		if !p.acceptPunct(",") {
			break
		}
	}
	return p.forChannel(st)
}

var filterNames = map[string]bool{
	"replicate_do_db": true, "replicate_ignore_db": true, "replicate_do_table": true, "replicate_ignore_table": true,
	"replicate_wild_do_table": true, "replicate_wild_ignore_table": true, "replicate_rewrite_db": true,
}

func (p *parser) threadTypes(st *Statement) error {
	for {
		switch {
		case p.accept("io_thread"):
			st.IOThread = true
		case p.accept("sql_thread"):
			st.SQLThread = true
		default:
			return nil
		}
		if !p.acceptPunct(",") {
			return nil
		}
		if w := p.peekWord(0); w != "io_thread" && w != "sql_thread" {
			return syntaxErr("expected IO_THREAD or SQL_THREAD after the comma, found %s", p.describe(p.i))
		}
	}
}

var startConnectionWords = map[string]bool{"user": true, "password": true, "default_auth": true, "plugin_dir": true}

func (p *parser) startStop(st *Statement) error {
	if err := p.replicaWord(st, true); err != nil {
		return err
	}
	if !st.All {
		if err := p.connectionName(st); err != nil {
			return err
		}
	}
	if err := p.threadTypes(st); err != nil {
		return err
	}
	if st.All {
		return nil
	}
	if st.Verb == VerbStart && p.accept("until") {
		st.Until = true
		for p.i < len(p.toks) && !startConnectionWords[p.peekWord(0)] && p.peekWord(0) != "for" {
			p.i++
		}
	}
	if st.Verb == VerbStart {
		for startConnectionWords[p.peekWord(0)] {
			name := strings.ToUpper(p.toks[p.i].val)
			p.i++
			if !p.acceptPunct("=") {
				return syntaxErr("expected = after %s", name)
			}
			if p.i >= len(p.toks) || p.toks[p.i].kind != tokString {
				return syntaxErr("%s takes a quoted string, found %s", name, p.describe(p.i))
			}
			p.i++
			st.ConnectionOptions = append(st.ConnectionOptions, name)
		}
	}
	return p.forChannel(st)
}

func (p *parser) reset(st *Statement) error {
	if err := p.replicaWord(st, false); err != nil {
		return err
	}
	if err := p.connectionName(st, "all"); err != nil {
		return err
	}
	st.ResetAll = p.accept("all")
	return p.forChannel(st)
}

func (p *parser) show(st *Statement) error {
	if err := p.replicaWord(st, true); err != nil {
		return err
	}
	if !st.All {
		if err := p.connectionName(st, "status"); err != nil {
			return err
		}
	}
	if err := p.expect("status"); err != nil {
		return err
	}
	if st.All {
		return nil
	}
	return p.forChannel(st)
}
