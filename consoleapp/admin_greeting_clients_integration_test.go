//go:build integration

package consoleapp

import (
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"
)

// TestIntegrationAdminGreetingClients_3257: with the real clients, the
// console's username, an unknown one, a server's name, an application login
// and the monitor login read the same answer to a wrong or empty password,
// over TLS and without it, with the port on and off; and the logins with
// their own passwords get past the handshake. With docker: the mysql 8.0
// and 8.4 and mariadb 11.4 clients; PyMySQL with BINTRAIL_TEST_PY_CLIENTS=1;
// the Go driver always.
func TestIntegrationAdminGreetingClients_3257(t *testing.T) {
	users := []string{"admin", "nobody", "shop", "app1", "monitor"}
	for _, portOn := range []bool{true, false} {
		t.Run(fmt.Sprintf("port_on=%v", portOn), func(t *testing.T) {
			p := newGreetPort(t, portOn, "")
			// Every attempt here comes from 127.0.0.1, more than the limit takes
			// in a minute: the limit's clock jumps a whole window at each one,
			// so none is refused for the ones before it (the limit itself is
			// TestAdminGreetingLockedAddress's).
			var tick atomic.Int64
			p.admin.now = func() time.Time { return time.Now().Add(time.Duration(tick.Add(1)) * adminLoginWindow) }
			_, port, _ := net.SplitHostPort(p.addr)
			outputs := map[string]map[string]string{} // client → "mode user" → answer
			add := func(client, mode, user, answer string) {
				if outputs[client] == nil {
					outputs[client] = map[string]string{}
				}
				outputs[client][mode+" "+user] = normalizeClientAnswer(answer, user)
			}

			// The Go driver.
			for _, tlsParam := range []string{"skip-verify", "false"} {
				for _, pw := range []string{"Wr0ng-pw", ""} {
					for _, u := range users {
						p.resetLimit()
						err := goDriverPing(p.addr, u, pw, tlsParam)
						add("go", "tls="+tlsParam+" pw="+pw, u, fmt.Sprint(err))
					}
				}
			}

			if _, err := exec.LookPath("docker"); err != nil {
				t.Log("no docker: the mysql, mariadb and Python clients are not tried")
			} else {
				for _, c := range []struct {
					name, image, bin string
					modes            map[string]string
				}{
					{"mysql 8.0", "mysql:8.0", "mysql", map[string]string{"tls": "--ssl-mode=REQUIRED", "plain": "--ssl-mode=DISABLED"}},
					{"mysql 8.4", "mysql:8.4", "mysql", map[string]string{"tls": "--ssl-mode=REQUIRED", "plain": "--ssl-mode=DISABLED"}},
					{"mariadb 11.4", "mariadb:11.4", "mariadb", map[string]string{"tls": "--ssl --skip-ssl-verify-server-cert", "plain": "--skip-ssl"}},
				} {
					var script strings.Builder
					for mode, flags := range c.modes {
						for _, pw := range []string{"Wr0ng-pw", ""} {
							for _, u := range users {
								fmt.Fprintf(&script, "echo '== %s pw=%s %s'; %s -h127.0.0.1 -P%s -u%s --password='%s' %s -e 'SELECT 1' 2>&1; ",
									mode, pw, u, c.bin, port, u, pw, flags)
							}
						}
					}
					out, _ := exec.Command("docker", "run", "--rm", "--network", "host", c.image, "sh", "-c", script.String()).CombinedOutput()
					for mode, answers := range splitClientRuns(string(out)) {
						for u, a := range answers {
							add(c.name, mode, u, a)
						}
					}
					t.Logf("%s:\n%s", c.name, out)
				}
				if os.Getenv("BINTRAIL_TEST_PY_CLIENTS") == "1" {
					script := fmt.Sprintf(`
import pymysql, ssl
for mode in ("tls", "plain"):
    for pw in ("Wr0ng-pw", ""):
        for u in %s:
            print("== %%s pw=%%s %%s" %% (mode, pw, u))
            kw = {"ssl": {"cert_reqs": ssl.CERT_NONE, "check_hostname": False}} if mode == "tls" else {}
            try:
                pymysql.connect(host="127.0.0.1", port=%s, user=u, password=pw, **kw).close()
                print("connected")
            except pymysql.err.MySQLError as e:
                print(e.args)
`, pyList(users), port)
					p.resetLimit()
					out, _ := exec.Command("docker", "run", "--rm", "--network", "host", "python:3.12-slim", "sh", "-c",
						"pip install -q pymysql cryptography >/dev/null 2>&1 && python -c \"$0\"", script).CombinedOutput()
					for mode, answers := range splitClientRuns(string(out)) {
						for u, a := range answers {
							add("pymysql", mode, u, a)
						}
					}
					t.Logf("PyMySQL:\n%s", out)
				} else {
					t.Log("BINTRAIL_TEST_PY_CLIENTS is not 1: PyMySQL is not tried")
				}
			}

			for client, byKey := range outputs {
				keys := make([]string, 0, len(byKey))
				for k := range byKey {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				// Every user of one mode must read what "nobody" reads.
				for _, k := range keys {
					parts := strings.Split(k, " ")
					u := parts[len(parts)-1]
					mode := strings.Join(parts[:len(parts)-1], " ")
					want := byKey[mode+" nobody"]
					if byKey[k] != want {
						t.Errorf("%s, %s: %s reads %q, an unknown user %q", client, mode, u, byKey[k], want)
					}
					if u == "nobody" && !strings.Contains(byKey[k], "1045") {
						t.Errorf("%s, %s: an unknown user reads %q, want a 1045", client, mode, byKey[k])
					}
				}
			}

			// The right passwords get past the handshake (the indexes here
			// answer nothing, so an error after it is not a login's).
			if !portOn {
				return
			}
			for _, tlsParam := range []string{"skip-verify", "false"} {
				for _, c := range []struct{ user, pw string }{{"app1", "pw1"}, {"monitor", "mon-pw"}, {"shop", greetPortPw}} {
					p.resetLimit()
					if err := goDriverPing(p.addr, c.user, c.pw, tlsParam); isAccessDenied(err) {
						t.Errorf("Go driver, tls=%s: %s with its own password: %v", tlsParam, c.user, err)
					}
				}
			}
			p.resetLimit()
			if err := goDriverPing(p.addr, "admin", "Adm1n-pass", "skip-verify"); err != nil {
				t.Errorf("Go driver: the admin over TLS: %v", err)
			}
			if _, err := exec.LookPath("docker"); err == nil {
				for _, img := range []string{"mysql:8.0", "mysql:8.4"} {
					for _, m := range []string{"REQUIRED", "DISABLED"} {
						for _, c := range []struct{ user, pw string }{{"app1", "pw1"}, {"monitor", "mon-pw"}} {
							p.resetLimit()
							out, _ := exec.Command("docker", "run", "--rm", "--network", "host", img, "mysql", "-h127.0.0.1", "-P"+port,
								"-u"+c.user, "--password="+c.pw, "--ssl-mode="+m, "-e", "SELECT 1").CombinedOutput()
							if strings.Contains(string(out), "1045") {
								t.Errorf("%s --ssl-mode=%s: %s with its own password: %s", img, m, c.user, out)
							}
						}
					}
				}
			}
		})
	}
}

func goDriverPing(addr, user, pass, tlsParam string) error {
	db, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s)/?tls=%s&timeout=5s", user, pass, addr, tlsParam))
	if err != nil {
		return err
	}
	defer db.Close()
	return db.Ping()
}

func isAccessDenied(err error) bool {
	var me *drivermysql.MySQLError
	return errors.As(err, &me) && me.Number == 1045
}

var (
	clientAddrRE = regexp.MustCompile(`@'[^']*'`)
	clientWaitRE = regexp.MustCompile(`try again in \d+s`)
)

// normalizeClientAnswer masks what differs on every connection anyway: the
// username in the message and the client's address and port.
func normalizeClientAnswer(s, user string) string {
	s = strings.ReplaceAll(s, "'"+user+"'", "'U'")
	s = clientAddrRE.ReplaceAllString(s, "@'H'")
	s = clientWaitRE.ReplaceAllString(s, "try again in Ns")
	return strings.TrimSpace(s)
}

// splitClientRuns reads "== mode pw=x user" headers and what follows each.
func splitClientRuns(out string) map[string]map[string]string {
	res := map[string]map[string]string{}
	var mode, user string
	var cur []string
	flush := func() {
		if user == "" {
			return
		}
		if res[mode] == nil {
			res[mode] = map[string]string{}
		}
		res[mode][user] = strings.Join(cur, "\n")
	}
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, "== ") {
			flush()
			f := strings.Fields(line[3:])
			mode, user, cur = f[0]+" "+f[1], f[len(f)-1], nil
			continue
		}
		cur = append(cur, line)
	}
	flush()
	return res
}

func pyList(xs []string) string {
	q := make([]string, len(xs))
	for i, x := range xs {
		q[i] = fmt.Sprintf("%q", x)
	}
	return "[" + strings.Join(q, ", ") + "]"
}
