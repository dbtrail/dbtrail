package readableschemas

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
)

// mockSource answers Find's questions: grants are SHOW GRANTS' lines,
// schemata information_schema.SCHEMATA's names, and probe the error number
// the probe of a database answers (0: it reads; absent: never asked).
type mockSource struct {
	grants   []string
	schemata []string
	probe    map[string]int
	global   int // the probe of the database nobody made, when asked
}

func run(t *testing.T, m mockSource) (Result, error) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// The probes run several at a time, in no set order.
	mock.MatchExpectationsInOrder(false)
	gr := sqlmock.NewRows([]string{"Grants"})
	for _, g := range m.grants {
		gr.AddRow(g)
	}
	mock.ExpectQuery(regexp.QuoteMeta("SHOW GRANTS FOR CURRENT_USER()")).WillReturnRows(gr)
	answer := func(q *sqlmock.ExpectedQuery, n int) {
		if n == 0 {
			q.WillReturnRows(sqlmock.NewRows([]string{"1"}))
		} else {
			q.WillReturnError(&mysql.MySQLError{Number: uint16(n), Message: "x"})
		}
	}
	if m.global != 0 {
		answer(mock.ExpectQuery("SELECT 1 FROM `dbtrail_probe_[0-9a-f]{12}`\\.`dbtrail_readable_probe_[0-9a-f]{12}` LIMIT 0"), m.global)
	}
	if m.schemata != nil {
		sr := sqlmock.NewRows([]string{"SCHEMA_NAME"})
		for _, s := range m.schemata {
			sr.AddRow(s)
		}
		mock.ExpectQuery(regexp.QuoteMeta("SELECT SCHEMA_NAME FROM information_schema.SCHEMATA ORDER BY SCHEMA_NAME")).WillReturnRows(sr)
		for _, s := range m.schemata {
			n, asked := m.probe[s]
			if !asked {
				continue
			}
			answer(mock.ExpectQuery(regexp.QuoteMeta("SELECT 1 FROM "+quote(s)+".`dbtrail_readable_probe_")+"[0-9a-f]{12}` LIMIT 0"), n)
		}
	}
	res, err := Find(context.Background(), db)
	if err == nil {
		if e := mock.ExpectationsWereMet(); e != nil {
			t.Errorf("questions asked: %v", e)
		}
	}
	return res, err
}

const (
	noTable = 1146
	denied  = 1142
)

func TestFind(t *testing.T) {
	quickStart := []string{
		"GRANT RELOAD, PROCESS, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `dbtrail`@`%`",
		"GRANT BACKUP_ADMIN ON *.* TO `dbtrail`@`%`",
		"GRANT SELECT, SHOW VIEW ON `shop`.* TO `dbtrail`@`%`",
	}
	for _, tc := range []struct {
		name string
		m    mockSource
		want Result
	}{
		{"SELECT on *.*: every database, as before (made later included)",
			mockSource{grants: []string{"GRANT SELECT, RELOAD ON *.* TO `dbtrail`@`%`"}, global: noTable},
			Result{All: true}},
		{"MySQL answers 1049 for a database nobody made",
			mockSource{grants: []string{"GRANT SELECT ON *.* TO `u`@`%`"}, global: 1049},
			Result{All: true}},
		{"ALL PRIVILEGES on *.* is every database too",
			mockSource{grants: []string{"GRANT ALL PRIVILEGES ON *.* TO `root`@`%` WITH GRANT OPTION"}, global: noTable},
			Result{All: true}},
		{"MariaDB's ALL with a password clause",
			mockSource{grants: []string{"GRANT ALL PRIVILEGES ON *.* TO `root`@`%` IDENTIFIED BY PASSWORD '*AB'"}, global: noTable},
			Result{All: true}},
		{"SELECT on *.* taken back on one database by a partial revoke: a list",
			mockSource{
				grants:   []string{"GRANT SELECT ON *.* TO `u`@`%`", "REVOKE SELECT ON `otra`.* FROM `u`@`%`"},
				schemata: []string{"information_schema", "mysql", "performance_schema", "shop", "sys"},
				probe:    map[string]int{"shop": noTable},
			},
			Result{Schemas: []string{"shop"}}},
		{"a partial revoke of INSERT leaves SELECT on *.* whole",
			mockSource{grants: []string{"GRANT SELECT, INSERT ON *.* TO `u`@`%`", "REVOKE INSERT ON `otra`.* FROM `u`@`%`"}, global: noTable},
			Result{All: true}},
		{"a partial revoke of every privilege: a list",
			mockSource{
				grants:   []string{"GRANT ALL PRIVILEGES ON *.* TO `u`@`%`", "REVOKE ALL PRIVILEGES ON `otra`.* FROM `u`@`%`"},
				schemata: []string{"shop"},
				probe:    map[string]int{"shop": noTable},
			},
			Result{Schemas: []string{"shop"}}},
		{"SELECT on *.* that the server does not honour: a list",
			mockSource{
				grants:   []string{"GRANT SELECT ON *.* TO `u`@`%`"},
				global:   denied,
				schemata: []string{"shop"},
				probe:    map[string]int{"shop": noTable},
			},
			Result{Schemas: []string{"shop"}}},
		{"the Quick Start's user: shop alone",
			mockSource{grants: quickStart, schemata: []string{"information_schema", "performance_schema", "shop"}, probe: map[string]int{"shop": noTable}},
			Result{Schemas: []string{"shop"}}},
		{"a database listed for an INSERT grant is not read",
			mockSource{grants: quickStart, schemata: []string{"otra", "shop"}, probe: map[string]int{"otra": denied, "shop": noTable}},
			Result{Schemas: []string{"shop"}, Unreadable: []string{"otra"}}},
		{"a pattern grant: the server says which names it covers",
			mockSource{
				grants:   []string{"GRANT SELECT ON `sh%`.* TO `u`@`%`"},
				schemata: []string{"otra", "shAx", "sh_x", "shop", "shop2"},
				probe:    map[string]int{"otra": denied, "shAx": noTable, "sh_x": noTable, "shop": noTable, "shop2": noTable},
			},
			Result{Schemas: []string{"shAx", "sh_x", "shop", "shop2"}, Unreadable: []string{"otra"}}},
		{"the % pattern is a list, not every database",
			mockSource{
				grants:   []string{"GRANT SELECT ON `%`.* TO `u`@`%`"},
				schemata: []string{"a", "b"},
				probe:    map[string]int{"a": noTable, "b": noTable},
			},
			Result{Schemas: []string{"a", "b"}}},
		{"SELECT on single tables only: nothing whole to read",
			mockSource{
				grants:   []string{"GRANT USAGE ON *.* TO `u`@`%`", "GRANT SELECT ON `shop`.`orders` TO `u`@`%`"},
				schemata: []string{"shop"},
				probe:    map[string]int{"shop": denied},
			},
			Result{Unreadable: []string{"shop"}}},
		{"no read privilege at all",
			mockSource{grants: []string{"GRANT REPLICATION SLAVE ON *.* TO `u`@`%`"}, schemata: []string{}},
			Result{}},
		{"through a role: the role is named",
			mockSource{
				grants:   []string{"GRANT USAGE ON *.* TO `u`@`%`", "GRANT `r_shop`@`%` TO `u`@`%`"},
				schemata: []string{"shop"},
				probe:    map[string]int{"shop": noTable},
			},
			Result{Schemas: []string{"shop"}, Role: true}},
		{"a role that is not active: nothing, and the role is named",
			mockSource{grants: []string{"GRANT USAGE ON *.* TO `u`@`%`", "GRANT `r_shop`@`%` TO `u`@`%`"}, schemata: []string{}},
			Result{Role: true}},
		{"capitals are kept as the server spells them; a user database named SYS or Mysql is one like any other",
			mockSource{
				grants:   []string{"GRANT SELECT ON `Shop`.* TO `u`@`%`", "GRANT SELECT ON `SYS`.* TO `u`@`%`"},
				schemata: []string{"Mysql", "SYS", "Shop", "mysql", "sys"},
				probe:    map[string]int{"Mysql": denied, "SYS": noTable, "Shop": noTable},
			},
			Result{Schemas: []string{"SYS", "Shop"}, Unreadable: []string{"Mysql"}}},
		{"a partial revoke on a database named Mysql takes SELECT back from a recorded one",
			mockSource{
				grants:   []string{"GRANT SELECT ON *.* TO `u`@`%`", "REVOKE SELECT ON `Mysql`.* FROM `u`@`%`"},
				schemata: []string{"Mysql", "shop"},
				probe:    map[string]int{"Mysql": denied, "shop": noTable},
			},
			Result{Schemas: []string{"shop"}, Unreadable: []string{"Mysql"}}},
		{"a name a comma-separated list cannot hold is left out by name",
			mockSource{
				grants:   []string{"GRANT SELECT ON `a,b`.* TO `u`@`%`"},
				schemata: []string{" lead", "a,b", "shop", "trail "},
				probe:    map[string]int{" lead": noTable, "a,b": noTable, "shop": noTable, "trail ": noTable},
			},
			Result{Schemas: []string{"shop"}, Unlisted: []string{" lead", "a,b", "trail "}}},
		{"a backquote in a name is quoted",
			mockSource{
				grants:   []string{"GRANT SELECT ON `we``ird`.* TO `u`@`%`"},
				schemata: []string{"we`ird"},
				probe:    map[string]int{"we`ird": noTable},
			},
			Result{Schemas: []string{"we`ird"}}},
		{"a database dropped since it was listed is skipped",
			mockSource{grants: quickStart, schemata: []string{"gone", "shop"}, probe: map[string]int{"gone": 1049, "shop": noTable}},
			Result{Schemas: []string{"shop"}}},
		{"a table named like the probe that reads is readable",
			mockSource{grants: quickStart, schemata: []string{"shop"}, probe: map[string]int{"shop": 0}},
			Result{Schemas: []string{"shop"}}},
		{"a broken view with the probe's name: the SELECT is there",
			mockSource{grants: quickStart, schemata: []string{"shop"}, probe: map[string]int{"shop": 1356}},
			Result{Schemas: []string{"shop"}}},
		{"REVOKE SELECT ON mysql.* leaves every recorded database readable",
			mockSource{grants: []string{"GRANT SELECT ON *.* TO `u`@`%`", "REVOKE SELECT ON `mysql`.* FROM `u`@`%`"}, global: noTable},
			Result{All: true}},
		{"access denied to the database is not readable",
			mockSource{grants: quickStart, schemata: []string{"otra", "shop"}, probe: map[string]int{"otra": 1044, "shop": noTable}},
			Result{Schemas: []string{"shop"}, Unreadable: []string{"otra"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := run(t, tc.m)
			if err != nil {
				t.Fatal(err)
			}
			if got.All != tc.want.All || got.Role != tc.want.Role ||
				!slices.Equal(got.Schemas, tc.want.Schemas) || !slices.Equal(got.Unlisted, tc.want.Unlisted) ||
				!slices.Equal(got.Unreadable, tc.want.Unreadable) {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
			// Every case names its account on a GRANT line, as a server does.
			if want := accountOfCase(tc.m.grants); got.Account != want {
				t.Errorf("account %q, want %q", got.Account, want)
			}
		})
	}
}

// An error the probe cannot read is an error, never a guess either way.
func TestFindErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		m    func(sqlmock.Sqlmock)
		want string
	}{
		{"SHOW GRANTS fails", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW GRANTS").WillReturnError(errors.New("boom"))
		}, "cannot read the account's grants: boom"},
		{"the list fails", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW GRANTS").WillReturnRows(sqlmock.NewRows([]string{"g"}))
			m.ExpectQuery("SCHEMATA").WillReturnError(errors.New("boom"))
		}, "cannot list the databases: boom"},
		{"a probe answers something else", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW GRANTS").WillReturnRows(sqlmock.NewRows([]string{"g"}))
			m.ExpectQuery("SCHEMATA").WillReturnRows(sqlmock.NewRows([]string{"s"}).AddRow("shop"))
			m.ExpectQuery("SELECT 1 FROM `shop`").WillReturnError(&mysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded"})
		}, "cannot tell whether database shop can be read: Error 1205: Lock wait timeout exceeded"},
		{"the global probe answers something else", func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SHOW GRANTS").WillReturnRows(sqlmock.NewRows([]string{"g"}).AddRow("GRANT SELECT ON *.* TO `u`@`%`"))
			m.ExpectQuery("SELECT 1 FROM `dbtrail_probe_").WillReturnError(errors.New("bad connection"))
		}, "can be read: bad connection"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			tc.m(mock)
			_, err = Find(context.Background(), db)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want it to hold %q", err, tc.want)
			}
		})
	}
}

func TestRevokesSelect(t *testing.T) {
	for line, want := range map[string]bool{
		"REVOKE SELECT ON `otra`.* FROM `u`@`%`":                       true,
		"REVOKE INSERT, SELECT ON `otra`.* FROM `u`@`%`":               true,
		"REVOKE ALL PRIVILEGES ON `otra`.* FROM `u`@`%`":               true,
		"REVOKE INSERT ON `otra`.* FROM `u`@`%`":                       false,
		"REVOKE SELECT INTO ON `otra`.* FROM `u`@`%`":                  false,
		"GRANT SELECT ON *.* TO `u`@`%`":                               false,
		"REVOKE `r`@`%` FROM `u`@`%`":                                  false,
		"REVOKE SELECT ON `mysql`.* FROM `u`@`%`":                      false,
		"REVOKE SELECT ON `SYS`.* FROM `u`@`%`":                        true,
		"REVOKE ALL PRIVILEGES ON `performance_schema`.* FROM `u`@`%`": false,
		"REVOKE SELECT ON \"information_schema\".* FROM \"u\"@\"%\"":   false,
		"REVOKE SELECT ON `mysqlx`.* FROM `u`@`%`":                     true,
		"REVOKE SELECT ON `Mysql`.* FROM `u`@`%`":                      true,
		"REVOKE SELECT ON `mysql```.* FROM `u`@`%`":                    true,
		"REVOKE SELECT ON `\"mysql\"`.* FROM `u`@`%`":                  true,
		"REVOKE SELECT ON `mysql.x`.* FROM `u`@`%`":                    true,
		"REVOKE SELECT ON \"mysql\".* FROM \"u\"@\"%\"":                false,
		"revoke select on `otra`.* from `u`@`%`":                       true,
	} {
		if got := revokesSelect(line); got != want {
			t.Errorf("%s: %v, want %v", line, got, want)
		}
	}
}

func TestSelectOnEverything(t *testing.T) {
	for line, want := range map[string]bool{
		"GRANT SELECT ON *.* TO `u`@`%`":                       true,
		"GRANT RELOAD, SELECT ON *.* TO `u`@`%`":               true,
		"GRANT ALL PRIVILEGES ON *.* TO `u`@`%`":               true,
		"GRANT SELECT ON `shop`.* TO `u`@`%`":                  false,
		"GRANT SELECT (id) ON `shop`.`t` TO `u`@`%`":           false,
		"GRANT SHOW VIEW, SELECT INTO ON *.* TO `u`@`%`":       false,
		"GRANT RELOAD ON *.* TO `u`@`%`":                       false,
		"GRANT `r`@`%` TO `u`@`%`":                             false,
		"REVOKE SELECT ON *.* FROM `u`@`%`":                    false,
		"GRANT SELECT ON *.* TO \"u\"@\"%\" WITH GRANT OPTION": true,
	} {
		if got := selectOnEverything(line); got != want {
			t.Errorf("%s: %v, want %v", line, got, want)
		}
	}
}

// Four probes at once, as the PostgreSQL copy's reads (#3115): more is what
// an account with a low MAX_USER_CONNECTIONS refuses first. consoleapp caps
// its pool with the same constant.
func TestProbeConnsIsFour(t *testing.T) {
	if ProbeConns != 4 {
		t.Errorf("ProbeConns = %d, want 4", ProbeConns)
	}
}

// The probe's table name is new on every Find: a real table with a fixed
// name, readable alone, would answer for its whole database.
func TestProbeTableIsNewEachFind(t *testing.T) {
	var tables []string
	re := regexp.MustCompile("`(dbtrail_readable_probe_[0-9a-f]{12})`")
	for range 2 {
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherFunc(func(want, got string) error {
			if m := re.FindStringSubmatch(got); m != nil {
				tables = append(tables, m[1])
			}
			return sqlmock.QueryMatcherRegexp.Match(want, got)
		})))
		if err != nil {
			t.Fatal(err)
		}
		mock.ExpectQuery("SHOW GRANTS").WillReturnRows(sqlmock.NewRows([]string{"g"}))
		mock.ExpectQuery("SCHEMATA").WillReturnRows(sqlmock.NewRows([]string{"s"}).AddRow("shop"))
		mock.ExpectQuery("SELECT 1 FROM `shop`").WillReturnError(&mysql.MySQLError{Number: noTable})
		if _, err := Find(context.Background(), db); err != nil {
			t.Fatal(err)
		}
		db.Close()
	}
	if len(tables) != 2 || tables[0] == tables[1] {
		t.Errorf("probe tables %v: want two, each with a suffix of its own", tables)
	}
}

// Probes run ProbeConns at a time: 16 databases at 200 ms each take about
// 0.8 s, not 3.2 s. A context that ends first is an error, not a guess.
func TestProbesRunAtOnce(t *testing.T) {
	setup := func(delay time.Duration) (*sql.DB, func()) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		mock.MatchExpectationsInOrder(false)
		mock.ExpectQuery("SHOW GRANTS").WillReturnRows(sqlmock.NewRows([]string{"g"}))
		rows := sqlmock.NewRows([]string{"s"})
		for i := range 16 {
			rows.AddRow(fmt.Sprintf("db%02d", i))
		}
		mock.ExpectQuery("SCHEMATA").WillReturnRows(rows)
		for i := range 16 {
			mock.ExpectQuery(fmt.Sprintf("SELECT 1 FROM `db%02d`", i)).WillDelayFor(delay).WillReturnError(&mysql.MySQLError{Number: noTable})
		}
		return db, func() { db.Close() }
	}
	db, done := setup(200 * time.Millisecond)
	start := time.Now()
	res, err := Find(context.Background(), db)
	took := time.Since(start)
	done()
	if err != nil || len(res.Schemas) != 16 || res.Schemas[0] != "db00" || res.Schemas[15] != "db15" {
		t.Fatalf("got %+v, %v", res, err)
	}
	if took > 1200*time.Millisecond {
		t.Errorf("16 probes of 200 ms took %v: they ran one at a time", took)
	}
	t.Logf("16 probes of 200 ms: %v", took)

	// Ended before any probe started: an error, never "none readable".
	db0, mock0, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db0.Close()
	_ = mock0
	gone, stop := context.WithCancel(context.Background())
	stop()
	if a, err := probeAll(gone, db0, []string{"a", "b"}, "t"); err == nil {
		t.Errorf("probes of an ended context answered %v and no error", a)
	}

	db, done = setup(time.Second)
	defer done()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := Find(ctx, db); err == nil {
		t.Error("a context that ended before the probes did answered with no error")
	}
}

// An account allowed fewer connections than the probes use: the source
// refuses one with 1226, and Find goes on one at a time on one connection.
func TestTooManyConnectionsGoesOneAtATime(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectQuery("SHOW GRANTS").WillReturnRows(sqlmock.NewRows([]string{"g"}))
	mock.ExpectQuery("SCHEMATA").WillReturnRows(sqlmock.NewRows([]string{"s"}).AddRow("shop"))
	mock.ExpectQuery("SELECT 1 FROM `shop`").WillReturnError(&mysql.MySQLError{Number: 1226, Message: "User 'u' has exceeded the 'max_user_connections' resource"})
	mock.ExpectQuery("SELECT 1 FROM `shop`").WillReturnError(&mysql.MySQLError{Number: noTable})
	res, err := Find(context.Background(), db)
	if err != nil || !slices.Equal(res.Schemas, []string{"shop"}) {
		t.Fatalf("got %+v, %v", res, err)
	}
	for _, n := range []uint16{1226, 1203, 1040} {
		if !tooManyConnections(fmt.Errorf("x: %w", &mysql.MySQLError{Number: n})) {
			t.Errorf("%d is not taken as too many connections", n)
		}
	}
	if tooManyConnections(&mysql.MySQLError{Number: 1142}) || tooManyConnections(nil) {
		t.Error("1142 or no error taken as too many connections")
	}
}

// accountOfCase is the account TestFind's grants name: `dbtrail`@`%`, `root`@`%` or
// `u`@`%`, as its first line names, "" with none.
func accountOfCase(grants []string) string {
	if len(grants) == 0 {
		return ""
	}
	for _, who := range []string{"dbtrail", "root"} {
		if strings.Contains(grants[0], "`"+who+"`") {
			return "`" + who + "`@`%`"
		}
	}
	return "`u`@`%`"
}

// #3528: the account a GRANT built from it names is the one SHOW GRANTS
// prints, host part included, so the statement runs as written.
func TestGrantAccount(t *testing.T) {
	for line, want := range map[string]string{
		"GRANT SELECT, SHOW VIEW ON `shop`.* TO `dbtrail`@`10.0.%`":                                          "`dbtrail`@`10.0.%`",
		"GRANT RELOAD, PROCESS ON *.* TO `dbtrail`@`%` IDENTIFIED BY PASSWORD '*34C67B4B481AE7CF5F4B933D3B'": "`dbtrail`@`%`",
		"GRANT ALL PRIVILEGES ON *.* TO `root`@`localhost` WITH GRANT OPTION":                                "`root`@`localhost`",
		"GRANT `r_shop`@`%` TO `u`@`%`":                                                                      "`u`@`%`",
		"REVOKE SELECT ON `mysql`.* FROM `u`@`%`":                                                            "`u`@`%`",
		"GRANT USAGE ON *.* TO `we``ird`@`h`":                                                                "`we``ird`@`h`",
		"GRANT USAGE ON *.* TO 'old'@'h'":                                                                    "'old'@'h'",
		"GRANT SELECT ON `a TO b`.* TO `u`@`%`":                                                              "`u`@`%`",
		"SET DEFAULT ROLE ALL":                                                                               "",
		"":                                                                                                   "",
	} {
		if got := grantAccount(line); got != want {
			t.Errorf("%q: %q, want %q", line, got, want)
		}
	}
}
