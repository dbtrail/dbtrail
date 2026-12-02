package consoleapp

import "testing"

// Every connection to a server shares its memory of heavy shapes; another
// server has its own, and a new generation of the same server (its
// connections dropped) starts an empty one.
func TestHeavyMemoryFor(t *testing.T) {
	a := heavyMemoryFor("heavy-3378-a", 1)
	if heavyMemoryFor("heavy-3378-a", 1) != a {
		t.Error("two connections to one server got two memories")
	}
	if heavyMemoryFor("heavy-3378-b", 1) == a {
		t.Error("two servers share a memory")
	}
	if heavyMemoryFor("heavy-3378-a", 2) == a {
		t.Error("a new generation kept the old memory")
	}
}
