package reconstruct

// ResetPGCutFloors forgets every floor a PostgreSQL fold left (#3553).
func ResetPGCutFloors() { pgCutFloors.reset() }

// PGCutFloorsHeld is how many indexes a PostgreSQL fold left a floor for.
func PGCutFloorsHeld() int {
	pgCutFloors.mu.Lock()
	defer pgCutFloors.mu.Unlock()
	return len(pgCutFloors.m)
}
