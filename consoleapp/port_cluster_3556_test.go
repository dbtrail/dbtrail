package consoleapp

import (
	"bytes"
	"errors"
	"io/fs"
	"strings"
	"testing"
)

// inPod makes this test run as the dbtrail command does in a pod of the
// charts (#3556).
func inPod(t *testing.T, ns, host string) {
	t.Helper()
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.43.0.1")
	t.Setenv(k8sNamespaceEnv, ns)
	t.Setenv(k8sPortHostEnv, host)
}

// noPod makes sure the runner's own environment does not put the test in a pod.
func noPod(t *testing.T) {
	t.Helper()
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
}

func TestPortLines_inAPodNameAClientPod(t *testing.T) {
	on := true
	saved := portSaved{ok: true}
	mysqlLine := "kubectl -n dbtrail run client --rm -it --image=mysql:8.4.9 -- mysql -h dbtrail-mysql -P 3309 -u shop@copy -p"
	pgLine := `kubectl -n dbtrail run psql --rm -it --image=postgres:17 -- psql "host=dbtrail-postgres port=5433 dbname=shop user=dbtrail_connect sslmode=require"`

	cases := []struct {
		name, want, host string
		print            func(*bytes.Buffer)
	}{
		{"server add, MySQL, turned on", mysqlLine, "dbtrail-mysql", func(b *bytes.Buffer) {
			printNewServerPort(b, &ctlNewServerPort{ctlPort: ctlPort{Enabled: &on, RoutingOn: true, Password: "bfp_x", SettingsFile: "/s"}, TurnedOn: true}, "shop", false, saved)
		}},
		{"server add, MySQL, on already", mysqlLine, "dbtrail-mysql", func(b *bytes.Buffer) {
			printNewServerPort(b, &ctlNewServerPort{ctlPort: ctlPort{Enabled: &on, HasPassword: true, SettingsFile: "/s"}}, "shop", false, saved)
		}},
		{"port status, MySQL", mysqlLine, "dbtrail-mysql", func(b *bytes.Buffer) {
			printPort(b, ctlPort{Enabled: &on, SettingsFile: "/s"}, "shop")
		}},
		{"server add, PostgreSQL", pgLine, "dbtrail-postgres", func(b *bytes.Buffer) {
			printNewServerPortPG(b, &ctlNewServerPort{ctlPort: ctlPort{Enabled: &on, Password: "bfp_x"}, TurnedOn: true}, "shop", false, saved)
		}},
		{"port status, PostgreSQL", pgLine, "dbtrail-postgres", func(b *bytes.Buffer) {
			printPortPG(b, ctlPort{Enabled: &on, SettingsFile: "/s"}, "shop")
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			inPod(t, "dbtrail", c.host)
			var b bytes.Buffer
			c.print(&b)
			out := b.String()
			if !strings.Contains(out, c.want) {
				t.Errorf("no client pod line %q:\n%s", c.want, out)
			}
			if !strings.Contains(out, k8sPasswordNote) {
				t.Errorf("no word on the hidden password question:\n%s", out)
			}
			for _, bad := range []string{"port connect shop", "127.0.0.1", "From this machine"} {
				if strings.Contains(out, bad) {
					t.Errorf("a line that does not work in a pod (%q):\n%s", bad, out)
				}
			}
			if c.host == "dbtrail-postgres" && strings.Contains(out, "MySQL") {
				t.Errorf("a PostgreSQL text names MySQL:\n%s", out)
			}
		})
	}
}

// Outside a pod nothing changes: the lines are this machine's, as before.
func TestPortLines_outsideAPodUnchanged(t *testing.T) {
	noPod(t)
	on := true
	var b bytes.Buffer
	printPort(&b, ctlPort{Enabled: &on, SettingsFile: "/s"}, "shop")
	printNewServerPortPG(&b, &ctlNewServerPort{ctlPort: ctlPort{Enabled: &on, Password: "bfp_x"}, TurnedOn: true}, "shop", false, portSaved{ok: true})
	out := b.String()
	if strings.Contains(out, "kubectl") || strings.Contains(out, k8sPasswordNote) {
		t.Errorf("a Kubernetes line outside a pod:\n%s", out)
	}
	for _, want := range []string{"From this machine, with no password to type:\n\n  bintrail-console port connect shop", "mysql -h 127.0.0.1 -P 3309 -u shop -p", `psql "host=127.0.0.1 port=5433 dbname=shop`} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q:\n%s", want, out)
		}
	}
}

// A pod made without the charts gets placeholders, never a wrong name.
func TestK8sLines_placeholdersWithoutTheChart(t *testing.T) {
	inPod(t, "", "")
	if got := k8sMySQLLine("shop"); got != "kubectl -n <namespace> run client --rm -it --image=mysql:8.4.9 -- mysql -h <release>-mysql -P 3309 -u shop@copy -p" {
		t.Errorf("got %q", got)
	}
	if got := k8sPGLine("shop"); !strings.Contains(got, "-n <namespace>") || !strings.Contains(got, "host=<release>-postgres") {
		t.Errorf("got %q", got)
	}
}

// port connect in a pod says what to run instead of offering to install a
// client the next pod would not have.
func TestPortConnect_inAPodNamesTheClientPod(t *testing.T) {
	inPod(t, "dbtrail", "dbtrail-mysql")
	none := clientFinder{
		lookPath: func(string) (string, error) { return "", errors.New("not found") },
		stat:     func(string) (fs.FileInfo, error) { return nil, fs.ErrNotExist },
		osID:     func() string { return "ubuntu" },
	}
	_, err := none.find()
	if err == nil || !strings.Contains(err.Error(), "kubectl -n dbtrail run client") || strings.Contains(err.Error(), "apt") {
		t.Errorf("MySQL: %v", err)
	}
	t.Setenv(k8sPortHostEnv, "dbtrail-postgres")
	_, err = findPsql(none)
	if err == nil || !strings.Contains(err.Error(), "kubectl -n dbtrail run psql") || strings.Contains(err.Error(), "MySQL") {
		t.Errorf("PostgreSQL: %v", err)
	}
}
