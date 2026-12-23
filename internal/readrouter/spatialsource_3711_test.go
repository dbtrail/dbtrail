package readrouter

import "testing"

// Whose spatial functions the copy's macros answer as: MySQL 8 and later.
func TestSpatialSource(t *testing.T) {
	for version, want := range map[string][2]bool{
		"8.0.46":                  {true, true},
		"8.4.13-commercial":       {true, true},
		"9.7.4":                   {true, true},
		"8.0.39-30":               {true, true},
		"5.7.44-log":              {false, true},
		"5.5.5-10.11.20-MariaDB":  {false, true},
		"11.4.14-MariaDB-ubu2404": {false, true},
		"12.3.1-mariadb":          {false, true},
		"":                        {false, false},
		"proxy":                   {false, false},
	} {
		if mysql8, known := spatialSource(version); [2]bool{mysql8, known} != want {
			t.Errorf("spatialSource(%q) = %v %v, want %v", version, mysql8, known, want)
		}
	}
	if mysql8, known := (&Forwarder{}).SpatialSource(); mysql8 || known {
		t.Error("before there is a connection, the source is not known")
	}
}
