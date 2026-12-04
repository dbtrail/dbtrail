//go:build integration

package consoleapp

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// TestIntegrationAdminGreetingProxySQL_3257: with the console's login on the
// port, an application login and the monitor login over TLS log in with
// caching_sha2_password. ProxySQL, in front of the port with use_ssl=1 and
// with use_ssl=0, must still log in with both: its monitor's connect and
// ping checks record no error, and a statement sent through it as the
// application login is not refused for its login. Needs docker and
// BINTRAIL_TEST_PROXYSQL_IMAGES (space-separated images, such as
// "proxysql/proxysql:2.7.3 proxysql/proxysql:3.0.3").
func TestIntegrationAdminGreetingProxySQL_3257(t *testing.T) {
	images := strings.Fields(os.Getenv("BINTRAIL_TEST_PROXYSQL_IMAGES"))
	if len(images) == 0 {
		t.Skip("BINTRAIL_TEST_PROXYSQL_IMAGES is not set")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("no docker")
	}
	p := newGreetPort(t, true, "")
	_, port, _ := net.SplitHostPort(p.addr)
	for _, img := range images {
		for _, useSSL := range []int{1, 0} {
			t.Run(fmt.Sprintf("%s use_ssl=%d", img, useSSL), func(t *testing.T) {
				name := fmt.Sprintf("bt-proxysql-%d", time.Now().UnixNano()%1e6)
				out, err := exec.Command("docker", "run", "-d", "--name", name, "--network", "host", img).CombinedOutput()
				if err != nil {
					t.Fatalf("docker run %s: %v\n%s", img, err, out)
				}
				t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
				admin := func(sql string) string {
					t.Helper()
					var out []byte
					for i := 0; i < 30; i++ {
						out, err = exec.Command("docker", "run", "--rm", "--network", "host", "mysql:8.0", "mysql", "-h127.0.0.1", "-P6032",
							"-uadmin", "-padmin", "--ssl-mode=DISABLED", "-N", "-e", sql).CombinedOutput()
						if err == nil {
							return string(out)
						}
						time.Sleep(time.Second)
					}
					t.Fatalf("ProxySQL admin: %v\n%s", err, out)
					return ""
				}
				t.Logf("%s", admin("SELECT @@version"))
				admin(fmt.Sprintf(`UPDATE global_variables SET variable_value='monitor' WHERE variable_name='mysql-monitor_username';
UPDATE global_variables SET variable_value='mon-pw' WHERE variable_name='mysql-monitor_password';
UPDATE global_variables SET variable_value='1000' WHERE variable_name IN ('mysql-monitor_connect_interval','mysql-monitor_ping_interval','mysql-monitor_read_only_interval');
INSERT INTO mysql_servers (hostgroup_id, hostname, port, use_ssl) VALUES (0, '127.0.0.1', %s, %d);
INSERT INTO mysql_users (username, password, default_hostgroup) VALUES ('app1', 'pw1', 0);
LOAD MYSQL VARIABLES TO RUNTIME; LOAD MYSQL SERVERS TO RUNTIME; LOAD MYSQL USERS TO RUNTIME;`, port, useSSL))
				time.Sleep(6 * time.Second)
				connect := admin("SELECT IFNULL(connect_error,'ok') FROM monitor.mysql_server_connect_log ORDER BY time_start_us DESC LIMIT 3")
				ping := admin("SELECT IFNULL(ping_error,'ok') FROM monitor.mysql_server_ping_log ORDER BY time_start_us DESC LIMIT 3")
				t.Logf("monitor connect log:\n%s\nmonitor ping log:\n%s", connect, ping)
				checks := 0
				for _, l := range strings.Split(connect+"\n"+ping, "\n") {
					l = strings.TrimSpace(l)
					if l == "" || strings.Contains(l, "[Warning]") {
						continue // the mysql client's own line about -p
					}
					checks++
					if l != "ok" {
						t.Errorf("ProxySQL's monitor (use_ssl=%d) recorded %q", useSSL, l)
					}
				}
				if checks < 4 {
					t.Errorf("ProxySQL's monitor recorded %d checks, want its connect and ping checks", checks)
				}
				out, _ = exec.Command("docker", "run", "--rm", "--network", "host", "mysql:8.0", "mysql", "-h127.0.0.1", "-P6033",
					"-uapp1", "-ppw1", "--ssl-mode=DISABLED", "-e", "SELECT @@version_comment").CombinedOutput()
				t.Logf("a statement through ProxySQL as app1:\n%s", out)
				if strings.Contains(string(out), "Access denied") || strings.Contains(string(out), "9001") || !strings.Contains(string(out), "DBTrail") {
					t.Errorf("ProxySQL (use_ssl=%d) could not log in to the port as app1: %s", useSSL, out)
				}
			})
		}
	}
}
