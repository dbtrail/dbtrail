package readrouter

import (
	"encoding/binary"
	"encoding/hex"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// The spatial calls the copy answers (#3711). vetoSpatial keeps every spatial
// statement on the source; under CopyOptions.MySQLSpatial the ones below are
// written as the copy's _bintrail_st_* macros instead (sqlsandbox's
// spatialmacros.go), which give MySQL's answer to the byte for a geometry in
// SRID 0, or fail, and then the source answers. ST_Distance_Sphere (#3713) is
// answered in SRID 4326 too, when the source's math library and the copy's
// round alike, which the port asks first (sqlsandbox's spheremath.go). So is
// ST_Distance of two points, under CopyOptions.MySQLDistance4326 (sqlsandbox's
// ellipsoidmath.go).
//
// Two halves decide. The text, here: which functions, over what, and where in
// the statement. The values, there: MySQL stores the SRID in the first four
// bytes of every geometry and the copy holds those bytes, so each macro reads
// the SRID of each value it is given. A column declared SRID 4326, and one
// with no SRID that holds other SRIDs in some rows, are told by their rows,
// with no need of the table's definition.
//
// Measured against MySQL 8.0.46, 8.4.13 and 9.7.4, which agreed with each
// other throughout. What is out, and why:
//   - ST_Distance of anything but two points: over a line and a point the
//     copy's engine gave another last digit in 10,192 of 100,000 pairs.
//   - ST_Distance_Sphere with a radius, and over a MULTIPOINT, which MySQL
//     takes: not compared.
//   - ST_AsText compared or sorted: MySQL does it by the text's collation.
//   - a predicate written = 1: the copy does not make the join of
//     ON ST_Contains(a, b) = 1 as a spatial one, and three million points by
//     200 polygons took over a minute instead of a second and a half.

// spatialFunc is one function the copy answers.
type spatialFunc struct {
	macro string
	args  int
	// predicate: 0 or 1, answered with DuckDB's spatial extension. The others
	// need only the engine.
	predicate bool
	// number: a DOUBLE, which may be sorted by and compared with a number.
	number bool
	// srid4326: takes a point written with SRID 4326.
	srid4326 bool
	// macro4326 is the macro that takes points in SRID 4326 too, under
	// CopyOptions.MySQLDistance4326, for a function whose macro does not.
	macro4326 string
}

var spatialForCopy = map[string]spatialFunc{
	"st_astext":          {macro: "_bintrail_st_astext", args: 1},
	"st_x":               {macro: "_bintrail_st_x", args: 1, number: true},
	"st_y":               {macro: "_bintrail_st_y", args: 1, number: true},
	"st_distance":        {macro: "_bintrail_st_distance", args: 2, number: true, macro4326: "_bintrail_st_distance_4326"},
	"st_distance_sphere": {macro: "_bintrail_st_distance_sphere", args: 2, number: true, srid4326: true},
	"st_contains":        {macro: "_bintrail_st_contains", args: 2, predicate: true},
	"st_within":          {macro: "_bintrail_st_within", args: 2, predicate: true},
	"st_intersects":      {macro: "_bintrail_st_intersects", args: 2, predicate: true},
}

var (
	spatialMacroCall     = regexp.MustCompile(`\b_bintrail_st_\w+\(`)
	spatialPredicateCall = regexp.MustCompile(`\b_bintrail_st_(?:contains|within|intersects)\(`)
	spatialSphereCall    = regexp.MustCompile(`\b_bintrail_st_distance_sphere\(`)
	spatialEllipsoidCall = regexp.MustCompile(`\b_bintrail_st_distance_4326\(`)
)

// CallsSpatialMacro reports whether text, written for the copy, calls one of
// its spatial macros.
func CallsSpatialMacro(text string) bool { return spatialMacroCall.MatchString(text) }

// CallsSpatial reports whether stmt, MySQL's text, calls a function MySQL or
// MariaDB has for geometry (vetoSpatial's list).
func CallsSpatial(stmt string) bool { return spatialCall.MatchString(scan(stmt).blankedCopy) }

// NeedsSpatialExtension reports whether one of them needs DuckDB's spatial
// extension.
func NeedsSpatialExtension(text string) bool { return spatialPredicateCall.MatchString(text) }

// NeedsSameMath reports whether one of them is ST_Distance_Sphere, computed with
// sines, whose last digit is the math library's: the port compares the
// source's first.
func NeedsSameMath(text string) bool { return spatialSphereCall.MatchString(text) }

// MayMeet4326 reports whether one of them is an ST_Distance that takes points in
// SRID 4326: the port compares how the source computes those first, and writes
// the statement without CopyOptions.MySQLDistance4326 when it is another way.
func MayMeet4326(text string) bool { return spatialEllipsoidCall.MatchString(text) }

// VetoSpatialSource and the ones after it keep on the source a statement whose
// text the copy could answer, for what is only known later: what the source
// is, whether the extension is here, how it came out written, and the values.
const (
	VetoSpatialSource    = vetoSpatial + " (the source is not known to be MySQL 8 or later)"
	VetoSpatialExtension = "ST_Contains, ST_Within and ST_Intersects need DuckDB's spatial extension on the copy, and there is no usable file of it on this server (bintrail doctor says where it is looked for): answered by the source"
	VetoSpatialMath      = "the last digit of ST_Distance_Sphere depends on the math library of the machine, and the source's is not known to round as the copy's: answered by the source"
	VetoSpatialEllipsoid = "the last digits of ST_Distance in SRID 4326 depend on the build of MySQL and on the math library of the machine, and the source's are not known to be the copy's: answered by the source"
	VetoSpatialForm      = "spatial function the port did not write for the copy"
	VetoSpatialValue     = "spatial value the copy does not answer as the source does (a SRID the function is not answered in, another shape, a number it prints otherwise or that is out of range, or a point on or beside a side)"
)

const spatialName = "(?:`[^`]+`|[\\pL_$][\\pL\\pN_$]*)"

var (
	// spatialArg is one argument and the comma or parenthesis after it: a
	// column, or ST_GeomFromText of a text written in the statement and, at
	// most, the SRID 4326.
	spatialArg = regexp.MustCompile(`(?i)^[\s\v]*(?:st_geomfromtext` + callOpen + `[\s\v]*('')(?:[\s\v]*,[\s\v]*(4326))?[\s\v]*\)|(` + spatialName + `(?:[\s\v]*\.[\s\v]*` + spatialName + `){0,2}))[\s\v]*([,)])`)
	// spatialCompared is a number's comparison with a number of at most 15
	// digits, which is the same DOUBLE on both sides.
	spatialCompared = regexp.MustCompile(`^[\s\v]*(?:<=|>=|<>|!=|=|<|>)[\s\v]*[+-]?([0-9]+(?:\.[0-9]*)?|\.[0-9]+)`)
	// spatialAlone are the words a statement that prints a spatial value may
	// not hold.
	spatialAlone = regexp.MustCompile(`(?i)\b(?:distinct|distinctrow|group|having|union|intersect|except|over|window)\b`)
	spatialOrder = regexp.MustCompile(`(?i)\border\b`)
	// orderPosition is ORDER BY 2, a column of the answer by its place. An item
	// that only starts with a number (2 + id) reads as one too.
	orderPosition = regexp.MustCompile(`(?i)(?:\bby|,)[\s\v]*[0-9]`)
	// orderPositionWritten is one with any number of parentheses and plus
	// signs before the number. MySQL 8.0.46, 8.4.13 and 9.7.4 drop both and
	// sort by the second column, where the copy reads +2 as a number and sorts
	// by nothing. (-2, 2.0, '2', 0x2 and 2+0 are constants to the three.)
	orderPositionWritten = regexp.MustCompile(`(?i)(?:\bby|,)[\s\v]*[(+][\s\v(+]*[0-9]`)
	andWord              = regexp.MustCompile(`(?i)\band\b`)
	betweenWord          = regexp.MustCompile(`(?i)\bbetween\b`)
)

// wrapSpatial is stmt, MySQL's text, with each spatial call written as the
// copy's macro, and whether every one could be. A statement with no spatial
// call is returned as it is. distance4326 is CopyOptions.MySQLDistance4326.
func wrapSpatial(stmt string, distance4326 bool) (string, bool) {
	sc := scan(stmt)
	if !spatialCall.MatchString(sc.blankedCopy) {
		return stmt, true
	}
	if sc.literalVeto() != "" || sc.hash || strings.Contains(sc.blanked, "?") {
		return stmt, false
	}
	bl, at := sc.blanked, sc.blankedAt
	if o := spatialOrder.FindStringIndex(bl); o != nil && orderPositionWritten.MatchString(bl[o[0]:]) {
		return stmt, false
	}
	alone := !spatialAlone.MatchString(bl)
	var b strings.Builder
	cur := 0
	var inside [][2]int // the calls' spans
	var sorted []string // the bare columns a sorted call reads
	type named struct {
		name string
		at   int
	}
	var aliases []named // the names given to the values in the select list
	for {
		m := spatialCall.FindStringIndex(bl[cur:])
		if m == nil {
			break
		}
		s, i := cur+m[0], cur+m[1]
		if !wordByte(bl[s]) {
			s++
		}
		f, ok := spatialForCopy[strings.ToLower(divWordAt(bl, s))]
		if p := lastNonSpace(bl, s); !ok || p >= 0 && bl[p] == '.' {
			return stmt, false
		}
		takes4326 := f.srid4326 || distance4326 && f.macro4326 != ""
		wrote0, wrote4326 := false, false // a point of the text, by its SRID
		var args, columns []string
		for closed := false; !closed; {
			a := spatialArg.FindStringSubmatchIndex(bl[i:])
			if a == nil {
				return stmt, false
			}
			if a[2] >= 0 {
				lit := stmt[at[i+a[2]]:at[i+a[3]]]
				if strings.Count(lit, "'") != 2 {
					return stmt, false // a quote inside it
				}
				srid := uint32(0)
				if a[4] >= 0 {
					srid = 4326
				}
				wkb, kind, ok := spatialLiteral(lit[1:len(lit)-1], srid)
				if !ok || srid != 0 && !takes4326 || f.number && kind != "point" {
					return stmt, false
				}
				wrote0, wrote4326 = wrote0 || srid == 0, wrote4326 || srid != 0
				args = append(args, "from_hex('"+wkb+"')")
			} else {
				c := bl[i+a[6] : i+a[7]]
				switch strings.ToLower(c) {
				case "null", "true", "false":
					return stmt, false
				}
				args, columns = append(args, c), append(columns, c)
			}
			closed = bl[i+a[8]] == ')'
			i += a[1]
		}
		if len(args) != f.args {
			return stmt, false
		}
		if (f.srid4326 || wrote4326) && len(columns) == 0 {
			// Two points of the text, in two SRIDs or out of range: a
			// condition MySQL fails with an error as it plans it, over no
			// rows too.
			return stmt, false
		}
		macro := f.macro
		if distance4326 && f.macro4326 != "" && !wrote0 {
			// Beside a point of the text in SRID 0, one in SRID 4326 is an
			// error on MySQL, and the other macro refuses it.
			macro = f.macro4326
		}
		call := macro + "(" + strings.Join(args, ", ") + ")"
		alias, aliasAt, selected := "", -1, false
		if alone && divDepth(bl, s) == 0 {
			alias, aliasAt, selected = spatialSelectItem(bl, s, i, !f.predicate && !f.number)
		}
		switch {
		case f.predicate && spatialCondition(bl, s, i):
		case f.number && spatialComparison(bl, s, i):
		case selected:
			if alias != "" {
				aliases = append(aliases, named{sameName(alias), aliasAt})
			}
			if f.predicate {
				// MySQL's 0 or 1, where the copy's is true or false.
				call = "CAST(" + call + " AS INTEGER)"
			}
		case alone && f.number && divDepth(bl, s) == 0 && divWholeOrderItem(bl, s, i):
			for _, c := range columns {
				if !strings.Contains(c, ".") {
					sorted = append(sorted, sameName(strings.Trim(c, "`")))
				}
			}
		default:
			return stmt, false
		}
		b.WriteString(stmt[at[cur]:at[s]])
		if at[s] > 0 && (wordByte(stmt[at[s]-1]) || stmt[at[s]-1] == '/') {
			b.WriteByte(' ')
		}
		b.WriteString(call)
		inside = append(inside, [2]int{s, i})
		cur = i
	}
	// Two places where a name is a column of the table or one of the answer:
	// ORDER BY f(g) beside h AS g, and ORDER BY ABS(x) beside f(g) AS x. In
	// what was run both sides took the table's column, on MySQL 8.0.46, 8.4.13
	// and 9.7.4. Held all the same: nothing here knows which tables have a
	// column of that name. So a sorted call's column is written in spatial
	// calls alone, with no column named by a string, which the blanked text
	// does not show; and a value's name is a whole ORDER BY item wherever else
	// it is written.
	if len(sorted) > 0 && stringAliased(sc.blankedCopy) {
		return stmt, false
	}
	if len(sorted) > 0 || len(aliases) > 0 {
		for _, m := range divNameToken.FindAllStringIndex(bl, -1) {
			if spatialInside(inside, m[0]) || namedByDot(bl, m[0], m[1]-m[0]) {
				continue
			}
			name := sameName(strings.Trim(bl[m[0]:m[1]], "`"))
			if slices.Contains(sorted, name) {
				return stmt, false
			}
			for _, a := range aliases {
				if name == a.name && m[0] != a.at && !divWholeOrderItem(bl, m[0], m[1]) {
					return stmt, false
				}
			}
		}
	}
	b.WriteString(stmt[at[cur]:])
	return b.String(), true
}

func spatialInside(spans [][2]int, i int) bool {
	for _, s := range spans {
		if s[0] <= i && i < s[1] {
			return true
		}
	}
	return false
}

// spatialSelectItem reports whether bl[s:e] is a whole column of the select
// list, and the name it is given there, with where it is. text: an ST_AsText,
// which nothing in the ORDER BY may name, by its alias or by its place: MySQL
// would sort it by its collation.
func spatialSelectItem(bl string, s, e int, text bool) (alias string, aliasAt int, ok bool) {
	if clause, _ := divClauseOf(bl, s); clause != "select" {
		return "", -1, false
	}
	p := lastNonSpace(bl, s)
	if w, _ := divWordBefore(bl, p); bl[p] != ',' && !strings.EqualFold(w, "select") {
		return "", -1, false
	}
	alias, aliasAt, ok = divSelectItemEnd(bl, e)
	if !ok || !text {
		return alias, aliasAt, ok
	}
	o := spatialOrder.FindStringIndex(bl[e:])
	if o == nil {
		return alias, aliasAt, true
	}
	tail := bl[e+o[0]:]
	if orderPosition.MatchString(tail) {
		return "", -1, false
	}
	for _, name := range divNameToken.FindAllString(tail, -1) {
		if alias != "" && sameName(strings.Trim(name, "`")) == sameName(alias) {
			return "", -1, false
		}
	}
	return alias, aliasAt, true
}

// spatialCondition reports whether bl[s:e] is a whole condition of a WHERE or
// an ON, alone or joined to the others with AND, in parentheses or not. Not
// with an OR beside it at any distance: ST_Contains(a, b) AND x OR y is one.
func spatialCondition(bl string, s, e int) bool {
	for {
		p, n := lastNonSpace(bl, s), firstNonSpace(bl, e)
		if p < 0 {
			return false
		}
		if bl[p] == '(' && n < len(bl) && bl[n] == ')' && divGrouping(bl, p) {
			s, e = p, n+1
			continue
		}
		w, k := divWordBefore(bl, p)
		switch strings.ToLower(w) {
		case "where", "on":
		case "and":
			// The AND of a BETWEEN is not one that joins conditions.
			before := bl[:k]
			if ands := andWord.FindAllStringIndex(before, -1); ands != nil {
				before = before[ands[len(ands)-1][0]:]
			}
			if betweenWord.MatchString(before) || strings.HasSuffix(strings.TrimSpace(before), ")") && betweenWord.MatchString(bl[:k]) {
				return false
			}
		default:
			return false
		}
		if clause, k := divClauseOf(bl, s); clause != "where" && clause != "on" || spatialOr(bl, k+len(clause)) {
			return false
		}
		if n >= len(bl) || bl[n] == ')' || bl[n] == ';' {
			return true
		}
		switch strings.ToLower(divWordAt(bl, n)) {
		case "and", "where", "group", "order", "limit", "join", "inner", "left", "right", "cross", "straight_join":
			return true
		}
		return false
	}
}

// spatialOr reports whether the condition that starts at i, after its WHERE or
// ON, has an OR outside parentheses. LEFT and RIGHT do not end it: they are
// functions too, and the JOIN after them does. A || is held by a veto of its
// own.
func spatialOr(bl string, i int) bool {
	for i < len(bl) {
		switch c := bl[i]; {
		case c == '`' || c == '"' || c == '\'':
			i = quoteEnd(bl, i) + 1
		case c == '(':
			end, ok := divCloseParen(bl, i)
			if !ok {
				return true
			}
			i = end
		case c == ')' || c == ';':
			return false
		case wordByte(c):
			w := divWordAt(bl, i)
			if !namedByDot(bl, i, len(w)) {
				switch strings.ToLower(w) {
				case "or", "xor":
					return true
				case "where", "on", "join", "straight_join", "group", "having", "order", "limit", "union", "window":
					return false
				}
			}
			i += len(w)
		default:
			i++
		}
	}
	return false
}

// spatialComparison reports whether bl[s:e], a call that gives a number, is
// compared with a number written in the statement, and the comparison is a
// whole condition (spatialCondition).
func spatialComparison(bl string, s, e int) bool {
	m := spatialCompared.FindStringSubmatchIndex(bl[e:])
	if m == nil {
		return false
	}
	digits := 0
	for _, c := range []byte(bl[e+m[2] : e+m[3]]) {
		if asciiDigit(c) {
			digits++
		}
	}
	return digits <= 15 && spatialCondition(bl, s, e+m[1])
}

// spatialLiteral reads a geometry written as text and gives the bytes MySQL
// stores for it in SRID srid, 0 or 4326, in hexadecimal, and its type in
// lowercase. In SRID 4326 it reads a POINT alone, whose text MySQL takes as
// latitude, longitude, stores the other way around and refuses out of range
// (errors 3616 and 3617; -180 it takes). In SRID 0 it reads
// POINT, POLYGON and MULTIPOLYGON, which is all the predicates and the
// distance take, and only as MySQL does: numbers of up to 17 digits, closed
// rings of four points or more, nothing after the last parenthesis. The
// copy's own reader takes text MySQL refuses (an open ring, POINT EMPTY).
func spatialLiteral(text string, srid uint32) (wkb, kind string, ok bool) {
	r := &spatialReader{rest: text, ok: true}
	kind = r.word()
	var g []byte
	switch kind {
	case "point":
		r.take('(')
		x, y := r.number(), r.number()
		r.take(')')
		if srid == 4326 {
			if math.Abs(x) > 90 || math.Abs(y) > 180 {
				return "", "", false
			}
			x, y = y, x
		}
		g = append(spatialHead(1), spatialPair(x, y)...)
	case "polygon":
		g = r.polygon()
	case "multipolygon":
		n := uint32(0)
		r.take('(')
		for more := true; more && r.ok; more = r.comma() {
			g = append(g, r.polygon()...)
			n++
		}
		r.take(')')
		g = append(binary.LittleEndian.AppendUint32(spatialHead(6), n), g...)
	default:
		return "", "", false
	}
	if r.space(); !r.ok || r.rest != "" || srid != 0 && kind != "point" {
		return "", "", false
	}
	return strings.ToUpper(hex.EncodeToString(append(binary.LittleEndian.AppendUint32(nil, srid), g...))), kind, true
}

func spatialHead(kind byte) []byte { return []byte{1, kind, 0, 0, 0} }

func spatialPair(x, y float64) []byte {
	return binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(nil, math.Float64bits(x)), math.Float64bits(y))
}

type spatialReader struct {
	rest string
	ok   bool
}

func (r *spatialReader) space() { r.rest = strings.TrimLeft(r.rest, " \t\r\n") }

func (r *spatialReader) word() string {
	r.space()
	i := 0
	for i < len(r.rest) && (r.rest[i]|0x20) >= 'a' && (r.rest[i]|0x20) <= 'z' {
		i++
	}
	w := r.rest[:i]
	r.rest = r.rest[i:]
	return strings.ToLower(w)
}

func (r *spatialReader) take(c byte) {
	if r.space(); r.rest == "" || r.rest[0] != c {
		r.ok = false
		return
	}
	r.rest = r.rest[1:]
}

func (r *spatialReader) comma() bool {
	if r.space(); r.rest == "" || r.rest[0] != ',' {
		return false
	}
	r.rest = r.rest[1:]
	return true
}

var spatialNumber = regexp.MustCompile(`^[+-]?([0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]{1,3})?`)

func (r *spatialReader) number() float64 {
	r.space()
	m := spatialNumber.FindStringSubmatch(r.rest)
	if m == nil || len(strings.TrimLeft(strings.Replace(m[1], ".", "", 1), "0")) > 17 {
		r.ok = false
		return 0
	}
	v, err := strconv.ParseFloat(m[0], 64)
	if err != nil {
		r.ok = false
	}
	r.rest = r.rest[len(m[0]):]
	if r.rest != "" && strings.IndexByte(" \t\r\n,)", r.rest[0]) < 0 {
		r.ok = false
	}
	return v
}

func (r *spatialReader) polygon() []byte {
	var rings []byte
	n := uint32(0)
	r.take('(')
	for more := true; more && r.ok; more = r.comma() {
		var pts [][2]float64
		r.take('(')
		for more := true; more && r.ok; more = r.comma() {
			x := r.number()
			pts = append(pts, [2]float64{x, r.number()})
		}
		r.take(')')
		if len(pts) < 4 || pts[0] != pts[len(pts)-1] {
			r.ok = false
			return nil
		}
		rings = binary.LittleEndian.AppendUint32(rings, uint32(len(pts)))
		for _, p := range pts {
			rings = append(rings, spatialPair(p[0], p[1])...)
		}
		n++
	}
	r.take(')')
	return append(binary.LittleEndian.AppendUint32(spatialHead(3), n), rings...)
}
