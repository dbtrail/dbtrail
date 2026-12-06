package pgshim

import (
	"sort"
	"strings"
)

// The admin's subscription views (#3324): on the admin's connection, which
// opens no server, the statements that list subscriptions answer one row for
// each PostgreSQL server dbtrail captures. A server is the subscription: its
// name is the server's, its publication and slot are the capture's, and
// "enabled" is whether capture is meant to run. Only the admin's connection
// answers them (B8); on any other connection the same text is what it was.

// Subscription is one PostgreSQL server dbtrail captures, as the admin's
// connection lists it.
type Subscription struct {
	// Name is the server's name in dbtrail.
	Name string
	// Owner is who the subscription is said to belong to: the admin's login.
	Owner string
	// Enabled says capture is meant to run (it is started, or starting).
	Enabled bool
	// ConnInfo is where the capture connects, written as libpq's keywords:
	// host, port, user and dbname. Never a password: the host leaves it out
	// before it gets here, and the port writes no other keyword.
	Host, Port, User, Database string
	// Slot and Publication are the capture's replication slot and
	// publication, "" for none set.
	Slot, Publication string
	// State is the capture supervisor's state (stopped, pending, running,
	// stalled, lost_position, failed; unknown where the web interface runs
	// no capture), and LastError what its last failure said, "" for none.
	State, LastError string
}

// oidPgLSN is pg_lsn's type OID.
const oidPgLSN = 3220

// The statements below are what psql sends for \dRs and \dRs+ to a server
// that says it is a 14, which this port says it is: psql 15 to 18 send the
// same text (testdata/subscription_3324). The SELECT * forms answer with
// PostgreSQL 15's columns, the oldest whose names and types were measured
// (the design's §11.2); \dRs+ against a 14 reads only columns 15 has.
const (
	psqlListSubscriptions        = `SELECT subname AS "Name" , pg_catalog.pg_get_userbyid(subowner) AS "Owner" , subenabled AS "Enabled" , subpublications AS "Publication" FROM pg_catalog.pg_subscription WHERE subdbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database())ORDER BY 1`
	psqlListSubscriptionsVerbose = `SELECT subname AS "Name" , pg_catalog.pg_get_userbyid(subowner) AS "Owner" , subenabled AS "Enabled" , subpublications AS "Publication" , subbinary AS "Binary" , substream AS "Streaming" , subsynccommit AS "Synchronous commit" , subconninfo AS "Conninfo" FROM pg_catalog.pg_subscription WHERE subdbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database())ORDER BY 1`
)

// subscriptionStatusStmt is the port's own statement for the capture's
// state of each subscription.
const subscriptionStatusStmt = "SHOW dbtrail.subscription_status"

// adminSubscriptionStmts are the admin's subscription statements.
func adminSubscriptionStmts() []*catalogStmt {
	subCols := []catCol{
		{"oid", oidOID}, {"subdbid", oidOID}, {"subskiplsn", oidPgLSN}, {"subname", oidName}, {"subowner", oidOID},
		{"subenabled", oidBool}, {"subbinary", oidBool}, {"substream", oidBool}, {"subtwophasestate", oidChar},
		{"subdisableonerr", oidBool}, {"subconninfo", oidText}, {"subslotname", oidName}, {"subsynccommit", oidText},
		{"subpublications", oidTextArray},
	}
	subRows := func(v *catalogView, _ []string) ([][]any, *pgErr) {
		out := make([][]any, 0, len(v.subs))
		for _, s := range v.subs {
			out = append(out, []any{subscriptionOID(s), madeOID("database:" + v.database), "0/0", s.Name, uint32(10),
				s.Enabled, false, false, byte('d'), false, s.connInfo(), nullIfEmpty(s.Slot), "off", s.publications()})
		}
		return out, nil
	}
	statCols := []catCol{
		{"subid", oidOID}, {"subname", oidName}, {"pid", oidInt4}, {"relid", oidOID}, {"received_lsn", oidPgLSN},
		{"last_msg_send_time", oidTimestamptz}, {"last_msg_receipt_time", oidTimestamptz},
		{"latest_end_lsn", oidPgLSN}, {"latest_end_time", oidTimestamptz},
	}
	// No worker of PostgreSQL's runs for a subscription here, so what
	// PostgreSQL fills from one is NULL, as it is for a subscription whose
	// worker is not running; SHOW dbtrail.subscription_status says how
	// capture is doing.
	statRows := func(v *catalogView, _ []string) ([][]any, *pgErr) {
		out := make([][]any, 0, len(v.subs))
		for _, s := range v.subs {
			out = append(out, []any{subscriptionOID(s), s.Name, nil, nil, nil, nil, nil, nil, nil})
		}
		return out, nil
	}
	list := []*catalogStmt{
		{name: "pg_subscription", text: "SELECT * FROM pg_subscription", cols: subCols, rows: subRows},
		{name: "pg_catalog.pg_subscription", text: "SELECT * FROM pg_catalog.pg_subscription", cols: subCols, rows: subRows},
		{name: "pg_stat_subscription", text: "SELECT * FROM pg_stat_subscription", cols: statCols, rows: statRows},
		{name: "pg_catalog.pg_stat_subscription", text: "SELECT * FROM pg_catalog.pg_stat_subscription", cols: statCols, rows: statRows},
		{name: `\dRs`, text: psqlListSubscriptions,
			cols: []catCol{{"Name", oidName}, {"Owner", oidName}, {"Enabled", oidBool}, {"Publication", oidTextArray}},
			rows: func(v *catalogView, _ []string) ([][]any, *pgErr) {
				out := make([][]any, 0, len(v.subs))
				for _, s := range v.subs {
					out = append(out, []any{s.Name, s.Owner, s.Enabled, s.publications()})
				}
				return out, nil
			}},
		{name: `\dRs+`, text: psqlListSubscriptionsVerbose,
			cols: []catCol{{"Name", oidName}, {"Owner", oidName}, {"Enabled", oidBool}, {"Publication", oidTextArray},
				{"Binary", oidBool}, {"Streaming", oidBool}, {"Synchronous commit", oidText}, {"Conninfo", oidText}},
			rows: func(v *catalogView, _ []string) ([][]any, *pgErr) {
				out := make([][]any, 0, len(v.subs))
				for _, s := range v.subs {
					out = append(out, []any{s.Name, s.Owner, s.Enabled, s.publications(), false, false, "off", s.connInfo()})
				}
				return out, nil
			}},
		{name: subscriptionStatusStmt, text: subscriptionStatusStmt,
			cols: []catCol{{"subname", oidName}, {"enabled", oidBool}, {"state", oidText}, {"last_error", oidText}},
			rows: func(v *catalogView, _ []string) ([][]any, *pgErr) {
				out := make([][]any, 0, len(v.subs))
				for _, s := range v.subs {
					out = append(out, []any{s.Name, s.Enabled, s.State, nullIfEmpty(s.LastError)})
				}
				return out, nil
			}},
	}
	for _, st := range list {
		st.subs = true
	}
	return list
}

// sortedSubscriptions is list in name order, as \dRs's ORDER BY 1 asks
// (by bytes: the port's names are compared as C does).
func sortedSubscriptions(list []Subscription) []Subscription {
	out := append([]Subscription(nil), list...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func subscriptionOID(s Subscription) uint32 { return madeOID("subscription:" + s.Name) }

// publications is subpublications as PostgreSQL writes a text[]: {} for
// none.
func (s Subscription) publications() string {
	if s.Publication == "" {
		return "{}"
	}
	return "{" + textArrayElement(s.Publication) + "}"
}

// textArrayElement writes one element of an array's text form, quoted as
// PostgreSQL quotes it: when it is empty, NULL, or holds a blank, a brace,
// a comma, a quote or a backslash.
func textArrayElement(e string) string {
	if e != "" && !strings.EqualFold(e, "null") && !strings.ContainsAny(e, " \t\n\r\v\f{},\"\\") {
		return e
	}
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(e) + `"`
}

// connInfo is subconninfo: host, port, user and dbname as libpq's keywords,
// each value quoted as libpq reads one when it needs it. No other keyword is
// written, so no password can be.
func (s Subscription) connInfo() string {
	var parts []string
	for _, kv := range [][2]string{{"host", s.Host}, {"port", s.Port}, {"user", s.User}, {"dbname", s.Database}} {
		if kv[1] != "" {
			parts = append(parts, kv[0]+"="+conninfoValue(kv[1]))
		}
	}
	return strings.Join(parts, " ")
}

// conninfoValue quotes v as libpq reads a keyword's value: in single quotes,
// with \ before a quote or a backslash, when it is empty or holds a blank, a
// quote or a backslash.
func conninfoValue(v string) string {
	if v != "" && !strings.ContainsAny(v, " \t\n\r\v\f'\\") {
		return v
	}
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(v) + "'"
}

// subscriptions reads the subscriptions for the admin's statement now
// answered: refused as any other statement where the host gives none.
func (s *session) subscriptions() ([]Subscription, *pgErr) {
	if s.bound == nil || s.bound.Subscriptions == nil {
		return nil, adminLoginRefusal
	}
	ctx, done := s.statementContext()
	defer done()
	list, err := s.bound.Subscriptions(ctx)
	if err != nil {
		return nil, &pgErr{err.Code, err.Message}
	}
	return sortedSubscriptions(list), nil
}
