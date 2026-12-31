package consoleapp

import (
	"strings"
	"testing"
)

// A group's name is a username on the port (#3925): it opens the group, with
// or without @copy; an application login's password does not; and time
// travel asks every server, naming the one that cannot answer.
func TestFlashbackPort_groupAsUsername(t *testing.T) {
	p := newTwoServerPort(t)
	if _, err := p.f.owner.SetGroup("shards", []string{p.a.ID, p.b.ID}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the router to read the group", func() bool {
		return connectErr(p.addr, "shards", "port-pw") == nil && groupStatus(t, p, "shards") != ""
	})
	for _, user := range []string{"shards", "shards@copy"} {
		if got := groupStatus(t, p, user); got != "server-a, server-b" {
			t.Errorf("%s: servers = %q", user, got)
		}
	}
	c := p.connect(t, "shards", "port-pw")
	if err := c.UseDB("shop"); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"SHOW TABLES FROM _flashback",
		"SELECT * FROM _flashback.orders AS OF '2026-01-01 00:00:00' WHERE id = 1",
	} {
		if _, err := c.Execute(stmt); err == nil || !strings.Contains(err.Error(), "server server-a: ") {
			t.Errorf("%s: %v", stmt, err)
		}
	}
	if _, err := c.Execute("INSERT INTO shop.orders VALUES (1)"); err == nil {
		t.Error("a write was answered")
	}
	if err := connectErr(p.addr, "shards", "pw1"); err == nil {
		t.Error("an application login's password opened a group")
	}
	// Removed while connected: the open connection says so.
	if err := p.f.owner.DeleteGroup("shards"); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the group to be gone", func() bool {
		_, err := c.Execute("SELECT count(*) FROM shop.orders")
		return err != nil && strings.Contains(err.Error(), "was removed")
	})
}

// groupStatus is the servers row of SHOW ROUTER STATUS for user, "" when the
// connection has none.
func groupStatus(t *testing.T, p twoServerPort, user string) string {
	t.Helper()
	res, err := p.connect(t, user, "port-pw").Execute("SHOW ROUTER STATUS")
	if err != nil || res.Resultset == nil {
		return ""
	}
	for i := 0; i < res.RowNumber(); i++ {
		if k, _ := res.GetString(i, 0); k == "servers" {
			v, _ := res.GetString(i, 1)
			return v
		}
	}
	return ""
}
