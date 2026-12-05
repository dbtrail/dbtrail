package console

import "fmt"

// The web console's login on the MySQL port (#3257): the one login that may
// run the replication statements there (CHANGE REPLICATION SOURCE TO, START
// REPLICA, ...). The port does not check its password itself: the console
// keeps it as a bcrypt hash, so the port hands it to the console's own login
// (POST /api/auth/login) and keeps the session that answers.

// AdminLoginKey is the loginServer of a connection opened with the console's
// login, in the slot a server's id takes for an application login (as
// MonitorLoginKey). No server id can be it: ids are hex.
const AdminLoginKey = "\x00admin"

// ConsoleLoginUser is the username of the console's password login, read
// from its file now; "" when there is none (no password set yet, or a file
// that cannot be read, which the console's own login reports).
func (s *Server) ConsoleLoginUser() string {
	if s.authPath == "" {
		return ""
	}
	a, err := LoadAuthFile(s.authPath)
	if err != nil || a == nil {
		return ""
	}
	return a.Username
}

// ConsoleLoginUserErr is ConsoleLoginUser with why there is none: "" and nil
// is no password login yet (no file); an error is a file that is there and
// cannot be read or parsed, by this process.
func (s *Server) ConsoleLoginUserErr() (string, error) {
	if s.authPath == "" {
		return "", nil
	}
	a, err := LoadAuthFile(s.authPath)
	if err != nil || a == nil {
		return "", err
	}
	return a.Username, nil
}

// AdminLoginProblem is why user cannot be the console's login on the MySQL
// port ("" when it can): a username that also selects a server (its id or
// name), is a server's application login, or is the monitor login. Only a
// file edited by hand gets here: the registry refuses such a name, and the
// port refuses the collision rather than choose.
func (s *Server) AdminLoginProblem(user string) string {
	if u := s.monitorUser(); u != "" && u == user {
		return "it is the MySQL port's monitor login"
	}
	if s.cm == nil || s.cm.reg == nil {
		return ""
	}
	for _, e := range s.cm.reg.List() {
		switch {
		case e.ID == user:
			return fmt.Sprintf("it is the id of server %q", e.Name)
		case e.Name == user:
			return fmt.Sprintf("it is the name of server %q", e.Name)
		case e.PortUser == user:
			return fmt.Sprintf("it is the application login of server %q", e.Name)
		}
	}
	return ""
}
