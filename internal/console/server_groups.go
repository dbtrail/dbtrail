package console

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Server groups (#3929).
//
// A group is a named list of servers of the installation that hold the same
// tables (shards). Read through a group, shop.orders is every member's
// shop.orders, one after the other, with one more column, dbtrail_server,
// that names the server each row came from (sql_group.go). A group holds no
// data and captures nothing: it is a name over servers that are already
// here, saved beside them in the registry file.
//
// The name follows a server's rules and cannot be a server's name, id or
// application login when the group is made. Nor can any of them later take a
// group's name (Registry.checkName, groupLoginConflict): on the MySQL port a
// username is a server, a login or a group, and must mean one of them.

// ServerGroup is one group as the registry file holds it.
type ServerGroup struct {
	Name string `yaml:"name" json:"name"`
	// Members are the servers' ids, in the order given. A statement reads
	// them in this order.
	Members []string `yaml:"members" json:"members"`
}

// sqlMaxGroupMembers is how many servers one group holds. Every statement
// over a group opens every member's copy; measured with the same table in
// every member, time grew in step with the members (issue 3929), and the
// statement's memory and time limit are one statement's.
const sqlMaxGroupMembers = 16

var (
	// ErrUnknownGroup: no group has that name.
	ErrUnknownGroup = errors.New("no server group has that name")
	// ErrGroupInvalid wraps what is wrong with a group as given.
	ErrGroupInvalid = errors.New("the server group cannot be saved")
)

// Groups returns the groups, in the order saved.
func (r *Registry) Groups() []ServerGroup {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]ServerGroup, len(r.file.Groups))
	for i, g := range r.file.Groups {
		out[i] = ServerGroup{Name: g.Name, Members: slices.Clone(g.Members)}
	}
	return out
}

// Group returns the group of that name; names compare without regard to
// case, as a username on the MySQL port does.
func (r *Registry) Group(name string) (ServerGroup, bool) {
	for _, g := range r.Groups() {
		if strings.EqualFold(g.Name, name) {
			return g, true
		}
	}
	return ServerGroup{}, false
}

// SetGroup saves a group: a new one, or the members of the one already
// called name. members are servers' ids or names. The saved group is
// returned, with ids.
func (r *Registry) SetGroup(name string, members []string) (ServerGroup, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readOnly {
		return ServerGroup{}, ErrRegistryReadOnly
	}
	name = strings.TrimSpace(name)
	at := slices.IndexFunc(r.file.Groups, func(g ServerGroup) bool { return strings.EqualFold(g.Name, name) })
	if at < 0 {
		if err := r.checkGroupName(name); err != nil {
			return ServerGroup{}, err
		}
	} else {
		name = r.file.Groups[at].Name
	}
	ids, err := r.groupMemberIDs(members)
	if err != nil {
		return ServerGroup{}, err
	}
	g := ServerGroup{Name: name, Members: ids}
	prev := slices.Clone(r.file.Groups)
	if at < 0 {
		r.file.Groups = append(slices.Clone(r.file.Groups), g)
	} else {
		r.file.Groups = slices.Clone(r.file.Groups)
		r.file.Groups[at] = g
	}
	if err := r.save(); err != nil {
		r.file.Groups = prev // roll back
		return ServerGroup{}, err
	}
	return ServerGroup{Name: g.Name, Members: slices.Clone(g.Members)}, nil
}

// DeleteGroup removes a group. Its servers stay as they are.
func (r *Registry) DeleteGroup(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readOnly {
		return ErrRegistryReadOnly
	}
	at := slices.IndexFunc(r.file.Groups, func(g ServerGroup) bool { return strings.EqualFold(g.Name, name) })
	if at < 0 {
		return ErrUnknownGroup
	}
	prev := slices.Clone(r.file.Groups)
	r.file.Groups = slices.Delete(slices.Clone(r.file.Groups), at, at+1)
	if err := r.save(); err != nil {
		r.file.Groups = prev // roll back
		return err
	}
	return nil
}

// checkGroupName is why name cannot be a new group's name, or nil. Called
// under r.mu.
func (r *Registry) checkGroupName(name string) error {
	if name == "" {
		return fmt.Errorf("%w: a group needs a name", ErrGroupInvalid)
	}
	if strings.EqualFold(name, bootServerID) {
		return fmt.Errorf("%w: %q is reserved for the command-line server", ErrGroupInvalid, bootServerID)
	}
	if strings.HasSuffix(name, CopyOnlySuffix) {
		return fmt.Errorf("%w: a name cannot end in %s, which on the MySQL port asks for the copy alone", ErrGroupInvalid, CopyOnlySuffix)
	}
	if err := NameCharRefusal(name); err != nil {
		return fmt.Errorf("%w: %w", ErrGroupInvalid, err)
	}
	for _, e := range r.file.Servers {
		switch {
		case strings.EqualFold(e.Name, name), strings.EqualFold(e.ID, name):
			return fmt.Errorf("%w: %q is a server", ErrGroupInvalid, name)
		case e.PortUser != "" && strings.EqualFold(e.PortUser, name):
			return fmt.Errorf("%w: %q is the application login of server %q", ErrGroupInvalid, name, e.Name)
		}
	}
	for _, reserved := range []func() string{r.reservedUser, r.reservedLogin} {
		if reserved == nil {
			continue
		}
		if u := reserved(); u != "" && strings.EqualFold(u, name) {
			return fmt.Errorf("%w: %q is a login of the MySQL port", ErrGroupInvalid, name)
		}
	}
	return nil
}

// groupMemberIDs turns the servers given, by id or name, into their ids, or
// says what is wrong with the list. Called under r.mu.
func (r *Registry) groupMemberIDs(members []string) ([]string, error) {
	var ids []string
	for _, m := range members {
		m = strings.TrimSpace(m)
		id := ""
		for _, e := range r.file.Servers {
			if e.ID == m || e.Name == m {
				id = e.ID
				break
			}
		}
		switch {
		case id == "":
			return nil, fmt.Errorf("%w: %q is not a server (give a server's name or id)", ErrGroupInvalid, m)
		case slices.Contains(ids, id):
			return nil, fmt.Errorf("%w: server %q is in the list twice", ErrGroupInvalid, m)
		}
		ids = append(ids, id)
	}
	switch {
	case len(ids) < 2:
		return nil, fmt.Errorf("%w: a group holds at least 2 servers", ErrGroupInvalid)
	case len(ids) > sqlMaxGroupMembers:
		return nil, fmt.Errorf("%w: a group holds at most %d servers, and %d were given", ErrGroupInvalid, sqlMaxGroupMembers, len(ids))
	}
	return ids, nil
}

// groupsWithout is groups with server id taken out of every one, and a group
// it leaves with fewer than two servers taken out too: a group of one is that
// server. The input is not changed.
func groupsWithout(groups []ServerGroup, id string) []ServerGroup {
	var out []ServerGroup
	for _, g := range groups {
		if !slices.Contains(g.Members, id) {
			out = append(out, g)
			continue
		}
		left := slices.DeleteFunc(slices.Clone(g.Members), func(m string) bool { return m == id })
		if len(left) >= 2 {
			out = append(out, ServerGroup{Name: g.Name, Members: left})
		}
	}
	return out
}
