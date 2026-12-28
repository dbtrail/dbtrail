package console

import (
	"path/filepath"
	"testing"
)

// #3870: an installation made for PostgreSQL that has no server yet says so,
// instead of speaking as a MySQL installation until the first server is
// added. The family it was made for (Config.Family, from
// BINTRAIL_CONSOLE_FAMILY) is read only while there is no server at all.

func TestFamilySetting_3870(t *testing.T) {
	for v, want := range map[string]struct {
		family string
		ok     bool
	}{
		"":             {"", true},
		"  ":           {"", true},
		"postgres":     {FamilyPostgres, true},
		"PostgreSQL":   {FamilyPostgres, true},
		" postgres\n":  {FamilyPostgres, true},
		"mysql":        {FamilyMySQL, true},
		"MariaDB":      {FamilyMySQL, true},
		"pg":           {"", false},
		"oracle":       {"", false},
		"postgres,all": {"", false},
	} {
		family, ok := FamilySetting(v)
		if family != want.family || ok != want.ok {
			t.Errorf("FamilySetting(%q) = %q, %v; want %q, %v", v, family, ok, want.family, want.ok)
		}
	}
}

func newFamilySettingServer(t *testing.T, family string) *Server {
	t.Helper()
	clearStores(t)
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New(Config{Listen: "127.0.0.1:8090", Token: "t", Registry: reg, Family: family})
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

// With no server the servers list answers the family the installation was
// made for, which is what makes the page open the PostgreSQL form and name
// PostgreSQL. With a server, the servers alone are read.
func TestServersList_anEmptyInstallationSaysWhatItWasMadeFor_3870(t *testing.T) {
	for _, tc := range []struct {
		name, setting string
		add           []ServerEntry
		want          string
	}{
		{"not said, no server", "", nil, ""},
		{"made for PostgreSQL, no server", FamilyPostgres, nil, FamilyPostgres},
		{"made for MySQL, no server", FamilyMySQL, nil, FamilyMySQL},
		{"made for PostgreSQL, a PostgreSQL server", FamilyPostgres, []ServerEntry{familyTestEntry("ledger", "postgres")}, FamilyPostgres},
		{"made for PostgreSQL, a MySQL server", FamilyPostgres, []ServerEntry{familyTestEntry("shop", "mysql")}, FamilyMySQL},
		{"made for MySQL, a PostgreSQL server", FamilyMySQL, []ServerEntry{familyTestEntry("ledger", "postgres")}, FamilyPostgres},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newFamilySettingServer(t, tc.setting)
			for _, e := range tc.add {
				if _, err := srv.cm.reg.Add(e); err != nil {
					t.Fatal(err)
				}
			}
			if got := listFamily(t, srv); got.Family != tc.want || got.Mixed != nil {
				t.Fatalf("the list says %+v, want family %q", got, tc.want)
			}
		})
	}
}

// What the installation was made for is words and the form that opens, never
// a refusal: the first server of either family is still taken.
func TestFamilySetting_refusesNothing_3870(t *testing.T) {
	srv := newFamilySettingServer(t, FamilyPostgres)
	for _, flavor := range []string{"mysql", "mariadb", "postgres"} {
		if err := srv.newServerFamilyRefusal(flavor); err != nil {
			t.Errorf("a first %s server is refused on an installation made for PostgreSQL: %v", flavor, err)
		}
	}
	if _, err := srv.cm.reg.Add(familyTestEntry("shop", "mysql")); err != nil {
		t.Fatalf("the registry refused a first MySQL server: %v", err)
	}
	if err := srv.newServerFamilyRefusal("postgres"); err == nil {
		t.Error("with a MySQL server saved, a PostgreSQL one is not refused: the servers decide, not the setting")
	}
}

// The log lines about the port for SQL clients name PostgreSQL on a new
// PostgreSQL installation, and never give it the MySQL router's address.
func TestSQLPortName_anEmptyInstallationMadeForPostgres_3870(t *testing.T) {
	for _, tc := range []struct {
		setting    string
		add        func(t *testing.T, reg *Registry)
		want       string
		wantListen bool
	}{
		{"", nil, "the MySQL port", true},
		{FamilyMySQL, nil, "the MySQL port", true},
		{FamilyPostgres, nil, "the PostgreSQL port", false},
		{FamilyPostgres, func(t *testing.T, r *Registry) { addMySQLEntry(t, r, "m1", FlavorMySQL) }, "the MySQL port", true},
		{FamilyMySQL, func(t *testing.T, r *Registry) { addPGEntry(t, r, "p1") }, "the PostgreSQL port", false},
	} {
		reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		s, _, _ := newManagedFlashback(t, Config{Registry: reg, Family: tc.setting})
		if tc.add != nil {
			tc.add(t, reg)
		}
		if got := s.sqlPortName(); got != tc.want {
			t.Errorf("made for %q: name %q, want %q", tc.setting, got, tc.want)
		}
		hasListen := false
		for _, a := range s.sqlPortWhereAttrs("0.0.0.0:3309") {
			if attr, ok := a.(interface{ String() string }); ok && len(attr.String()) > 7 && attr.String()[:7] == "listen=" {
				hasListen = true
			}
		}
		if hasListen != tc.wantListen {
			t.Errorf("made for %q: the MySQL router's address in the log: %v, want %v", tc.setting, hasListen, tc.wantListen)
		}
	}
}
