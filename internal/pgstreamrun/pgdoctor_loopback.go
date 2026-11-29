package pgstreamrun

import (
	"net"
	"strconv"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/doctor"
)

// pgLoopbackFinding turns the failed connection c into the loopback finding
// when cfg asks for the retry and it proves one: the DSN's host is this
// machine's own, nothing answered there, and a PostgreSQL answered at
// cfg.LoopbackRetry(host, port). The words are the MySQL check's
// (doctor.loopbackRemediation), with PostgreSQL's name: the address is
// suggested, never used, since whether DBTrail runs in a container is not
// known.
func pgLoopbackFinding(c *doctor.CheckResult, cfg PGDoctorConfig, err error) {
	if cfg.LoopbackRetry == nil {
		return
	}
	pc, perr := pgconn.ParseConfig(cfg.QueryDSN)
	if perr != nil {
		return
	}
	port := strconv.Itoa(int(pc.Port))
	alt := doctor.PGLoopbackSuggest(pc.Host, port, err, cfg.LoopbackRetry)
	if alt == "" {
		return
	}
	c.Kind = doctor.KindLoopbackInContainer
	c.Detail += "; a PostgreSQL server answered at " + alt + " instead"
	c.Remediation = doctor.PGLoopbackRemediation(net.JoinHostPort(pc.Host, port), alt)
}
