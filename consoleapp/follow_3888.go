package consoleapp

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/statefollow"
)

// A router on another machine, with a copy of its own (#3888).
//
// The MySQL router reads the server list, the port's settings and each
// server's snapshots from local disk. Beside the capture process that disk is
// the capture process's own; on another machine it is a folder that `follow`
// keeps like it, from a listener the capture process serves for that. See
// internal/statefollow for what travels and how.
//
// Both ends are off until they are set. The files that travel hold each
// server's passwords, so:
//
//   - the listener never serves without a token, and beyond this machine
//     never without a certificate;
//   - `follow` asks an https address, or an address of this machine.
//
// The token is read from the environment or a file only, never from a flag,
// which other users of the machine can read in the process list.

const (
	followListenEnv    = "BINTRAIL_CONSOLE_FOLLOW_LISTEN"
	followTokenEnv     = "BINTRAIL_CONSOLE_FOLLOW_TOKEN"
	followTokenFileEnv = "BINTRAIL_CONSOLE_FOLLOW_TOKEN_FILE"
	followTLSCertEnv   = "BINTRAIL_CONSOLE_FOLLOW_TLS_CERT"
	followTLSKeyEnv    = "BINTRAIL_CONSOLE_FOLLOW_TLS_KEY"

	followFromEnv          = "BINTRAIL_FOLLOW_FROM"
	followCAEnv            = "BINTRAIL_FOLLOW_CA"
	followEveryEnv         = "BINTRAIL_FOLLOW_EVERY"
	followClientTokenEnv   = "BINTRAIL_FOLLOW_TOKEN"
	followClientTokenFile  = "BINTRAIL_FOLLOW_TOKEN_FILE"
	defaultFollowEvery     = 15 * time.Second
	followFileServers      = "servers"
	followFilePort         = "port"
	followFilePortCert     = "port-cert"
	followFilePortKey      = "port-key"
	followFileSQLSettings  = "sql-settings"
	followFileStatusToken  = "router-status-token"
	followHeaderTimeout    = 30 * time.Second
	followShutdownGrace    = 5 * time.Second
	followResponseHeaderTO = 60 * time.Second
)

// followFiles is where each saved file a router reads is kept, in the folder
// of the server list. statusToken is the file of the token the router's
// /status asks for, when this process is given one: on the capturing machine
// the file the web interface reads (BINTRAIL_CONSOLE_ROUTER_TOKEN_FILE), on a
// follower the one its router reads (BINTRAIL_ROUTER_STATUS_TOKEN_FILE). It
// is a file of its own name on each side, so it travels by its logical name.
func followFiles(serversFile, statusToken string) map[string]string {
	dir := filepath.Dir(serversFile)
	cert, key := console.PortCertPaths(dir)
	files := map[string]string{
		followFileServers:     serversFile,
		followFilePort:        filepath.Join(dir, console.FlashbackFileName),
		followFilePortCert:    cert,
		followFilePortKey:     key,
		followFileSQLSettings: filepath.Join(dir, console.SQLSettingsFileName),
	}
	if statusToken = strings.TrimSpace(statusToken); statusToken != "" {
		files[followFileStatusToken] = statusToken
	}
	return files
}

// followExportConfig is the listener's settings, or why it is not served.
type followExportConfig struct {
	addr, token, cert, key string
}

// readFollowExportConfig reads the listener's settings. on is false when it
// is not asked for. An error is a listener that was asked for and cannot be
// served safely: the caller says so and serves nothing.
func readFollowExportConfig() (cfg followExportConfig, on bool, err error) {
	cfg.addr = os.Getenv(followListenEnv)
	if cfg.addr == "" {
		return cfg, false, nil
	}
	if _, _, err := net.SplitHostPort(cfg.addr); err != nil {
		return cfg, true, fmt.Errorf("%s %q is not an address: want host:port, e.g. 0.0.0.0:8443", followListenEnv, cfg.addr)
	}
	if cfg.token, err = readStatusToken(followTokenEnv, followTokenFileEnv); err != nil {
		return cfg, true, err
	}
	if cfg.token == "" {
		return cfg, true, fmt.Errorf("no token is set (%s or %s): what it serves holds each server's passwords", followTokenEnv, followTokenFileEnv)
	}
	cfg.cert, cfg.key = os.Getenv(followTLSCertEnv), os.Getenv(followTLSKeyEnv)
	switch {
	case (cfg.cert == "") != (cfg.key == ""):
		return cfg, true, fmt.Errorf("%s and %s go together: one is set and the other is not", followTLSCertEnv, followTLSKeyEnv)
	case cfg.cert == "" && !statusAddrLocal(cfg.addr):
		return cfg, true, fmt.Errorf("%s is reached from other machines and no certificate is set (%s and %s): what it serves holds each server's passwords and would cross the network in clear text", cfg.addr, followTLSCertEnv, followTLSKeyEnv)
	}
	return cfg, true, nil
}

// followServers lists the servers whose snapshot folder followers mirror:
// every saved server that keeps one on this machine.
func followServers(reg *console.Registry) []statefollow.Server {
	var out []statefollow.Server
	for _, e := range reg.List() {
		if e.BaselineDir == "" {
			continue
		}
		out = append(out, statefollow.Server{ID: e.ID, Name: e.Name, Dir: e.BaselineDir})
	}
	return out
}

// startFollowExport serves this process's saved files and snapshots to
// followers, when BINTRAIL_CONSOLE_FOLLOW_LISTEN asks for it. It never stops
// the daemon: capture does not depend on it, so a listener that cannot be
// served is an error in the log and nothing more.
func startFollowExport(ctx context.Context, reg *console.Registry) {
	if standbyOn() && reg != nil {
		releaseStandbyMirrors(reg)
	}
	cfg, on, err := readFollowExportConfig()
	if !on {
		return
	}
	if err == nil && (reg == nil || reg.Path() == "") {
		err = errors.New("this process keeps no server list on disk")
	}
	if err != nil {
		slog.Error("followers: nothing is served to routers on other machines", "reason", err.Error())
		return
	}
	exp := &statefollow.Export{
		Token:   cfg.token,
		Files:   func() map[string]string { return followFiles(reg.Path(), os.Getenv(consoleRouterTokenFileEnv)) },
		Servers: func() []statefollow.Server { return followServers(reg) },
	}
	if standbyOn() {
		// The DBTrail that waits for this one's turn keeps the whole folder.
		exp.Dir = func() string { return filepath.Dir(reg.Path()) }
	}
	srv := &http.Server{Addr: cfg.addr, Handler: exp.Handler(), ReadHeaderTimeout: followHeaderTimeout}
	ln, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		slog.Error("followers: nothing is served to routers on other machines", "reason", err.Error())
		return
	}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), followShutdownGrace)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	go func() {
		var err error
		if cfg.cert != "" {
			err = srv.ServeTLS(ln, cfg.cert, cfg.key)
		} else {
			err = srv.Serve(ln)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("followers: the listener stopped", "addr", cfg.addr, "error", err)
		}
	}()
	slog.Info("followers: serving the saved files and each server's snapshots to routers on other machines",
		"addr", cfg.addr, "tls", cfg.cert != "")
}

var followCmd = &cobra.Command{
	Use:   "follow",
	Short: "Keep this machine's copy of what a router reads, from the DBTrail that captures",
	Long: `Keeps a local folder like the state folder of the DBTrail that captures, for
a MySQL router that runs on another machine ('bintrail-console router'): the
server list, the port's settings and certificate, and each server's newest
snapshots. The router then reads this machine's disk, and keeps answering
from it while the other machine is away.

It asks the listener that 'bintrail-console watch' serves when
BINTRAIL_CONSOLE_FOLLOW_LISTEN is set there, with the token set there. A
snapshot that did not change a table links the file this folder already has,
so a round moves only what changed, and every file is checked against the
snapshot's own manifest.

Each server's snapshots are kept at the path the capturing DBTrail keeps them
at, which must be under the folder of --servers-file here.

The token is read from BINTRAIL_FOLLOW_TOKEN or the file named in
BINTRAIL_FOLLOW_TOKEN_FILE.

Example:
  BINTRAIL_FOLLOW_TOKEN_FILE=/run/secret/follow-token \
    bintrail-console follow --from https://dbtrail:8443 --ca-file /run/secret/follow-ca.pem`,
	Args: cobra.NoArgs,
	RunE: runFollow,
}

func init() {
	f := followCmd.Flags()
	f.String("from", "", "Address of the capturing DBTrail's follower listener, e.g. https://dbtrail:8443. https, or http on an address of this machine. Env BINTRAIL_FOLLOW_FROM.")
	f.String("ca-file", "", "Certificate (PEM) to check the listener's certificate against, when a public authority did not sign it. Env BINTRAIL_FOLLOW_CA.")
	f.String("servers-file", "", "Where the server list is kept on this machine (default ~/.config/bintrail/console-servers.yaml); the other saved files go beside it, and each server's snapshots under its folder. Give the router the same path. Env BINTRAIL_CONSOLE_SERVERS.")
	f.String("every", defaultFollowEvery.String(), "How often to ask for something new, e.g. 15s or 1m. Env BINTRAIL_FOLLOW_EVERY.")
	f.Int("keep", 0, "How many snapshots to keep per server (0: the mirror's default).")
	f.Bool("once", false, "Run one round and stop: exit 0 when it brought everything, 1 otherwise. For a step that must end before the router starts.")
	rootCmd.AddCommand(followCmd)
}

type followSettings struct {
	from, ca, serversFile, token string
	every                        time.Duration
	keep                         int
	once                         bool
}

func followSettingsFrom(cmd *cobra.Command) (followSettings, error) {
	f := cmd.Flags()
	str := func(flag, env string) string {
		v, _ := f.GetString(flag)
		if !f.Changed(flag) {
			if e := os.Getenv(env); e != "" {
				v = e
			}
		}
		return v
	}
	st := followSettings{
		from:        str("from", followFromEnv),
		ca:          str("ca-file", followCAEnv),
		serversFile: str("servers-file", "BINTRAIL_CONSOLE_SERVERS"),
	}
	st.keep, _ = f.GetInt("keep")
	st.once, _ = f.GetBool("once")
	if st.serversFile == "" {
		st.serversFile = console.DefaultRegistryPath()
	}
	if !filepath.IsAbs(st.serversFile) {
		return st, fmt.Errorf("--servers-file %q is not an absolute path", st.serversFile)
	}
	if err := checkFollowFrom(st.from); err != nil {
		return st, err
	}
	every, err := time.ParseDuration(str("every", followEveryEnv))
	if err != nil || every < time.Second {
		return st, fmt.Errorf("--every %q is not a time of a second or more, such as 15s", str("every", followEveryEnv))
	}
	st.every = every
	if st.keep < 0 {
		return st, errors.New("--keep is a count: 0 or more")
	}
	if st.token, err = readStatusToken(followClientTokenEnv, followClientTokenFile); err != nil {
		return st, err
	}
	if st.token == "" {
		return st, fmt.Errorf("no token is set: put the capturing DBTrail's follower token in %s or name its file in %s", followClientTokenEnv, followClientTokenFile)
	}
	return st, nil
}

// checkFollowFrom accepts an https address, and http only for an address of
// this machine: the answers hold passwords.
func checkFollowFrom(from string) error {
	if from == "" {
		return fmt.Errorf("--from is required: the address of the capturing DBTrail's follower listener (%s there), e.g. https://dbtrail:8443", followListenEnv)
	}
	u, err := url.Parse(from)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return fmt.Errorf("--from %q is not an address: want https://host:port", from)
	}
	if u.Scheme == "http" && !statusAddrLocal(net.JoinHostPort(u.Hostname(), "0")) {
		return fmt.Errorf("--from %q is http on another machine: what it answers holds each server's passwords. Use https", from)
	}
	return nil
}

func followHTTPClient(caFile string) (*http.Client, error) {
	tr := &http.Transport{
		Proxy:                 nil, // a neighbour in the same network, never through a proxy
		ResponseHeaderTimeout: followResponseHeaderTO,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
	}
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("--ca-file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("--ca-file %s holds no certificate", caFile)
		}
		tr.TLSClientConfig.RootCAs = pool
	}
	return &http.Client{Transport: tr}, nil
}

func runFollow(cmd *cobra.Command, _ []string) error {
	st, err := followSettingsFrom(cmd)
	if err != nil {
		return err
	}
	hc, err := followHTTPClient(st.ca)
	if err != nil {
		return err
	}
	fl := &statefollow.Follower{
		Client:     &statefollow.Client{Base: st.from, Token: st.token, HTTP: hc},
		Files:      followFiles(st.serversFile, os.Getenv(routerStatusTokenFileEnv)),
		CopyRoot:   filepath.Dir(st.serversFile),
		Keep:       st.keep,
		SourceName: st.from,
		Log:        func(msg string, args ...any) { slog.Info("follow: "+msg, args...) },
	}
	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if st.once {
		_, err := fl.Once(ctx)
		return err
	}
	slog.Info("follow: keeping this machine's copy of what the router reads", "from", st.from, "every", st.every.String(), "folder", fl.CopyRoot)
	followLoop(ctx, fl, st.every)
	return nil
}

// followLoop runs rounds until ctx ends. A round that fails is said once per
// distinct error, then again when it changes or clears: a capture side that
// is away for an hour is one line, not 240.
func followLoop(ctx context.Context, fl *statefollow.Follower, every time.Duration) {
	var last string
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		_, err := fl.Once(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil && err.Error() != last:
			last = err.Error()
			slog.Error("follow: the round did not bring everything; this machine keeps what it has and tries again", "error", err)
		case err == nil && last != "":
			last = ""
			slog.Info("follow: rounds are going through again")
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
