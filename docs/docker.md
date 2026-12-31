# Docker Deployment

DBTrail ships a multi-stage Dockerfile (`build/Dockerfile.bintrail`) that produces a minimal image containing both `bintrail` and `bintrail-mcp` binaries.

## Building the image

```bash
docker build -f build/Dockerfile.bintrail -t bintrail .
```

Inject version metadata at build time:

```bash
docker build -f build/Dockerfile.bintrail \
  --build-arg VERSION=$(git describe --tags --always) \
  --build-arg COMMIT=$(git rev-parse --short HEAD) \
  --build-arg BUILD_DATE=$(date -u +%Y-%m-%dT%H:%M:%SZ) \
  -t bintrail .
```

### Multi-architecture builds

Build for both `amd64` and `arm64` using Docker Buildx:

```bash
docker buildx build -f build/Dockerfile.bintrail \
  --platform linux/amd64,linux/arm64 \
  -t your-registry/bintrail:latest \
  --push .
```

> **Note:** CGO cross-compilation for `arm64` requires the `aarch64-linux-gnu-gcc` toolchain. Docker Buildx handles this automatically with QEMU emulation, though native compilation is faster.

## Pre-built images (GHCR)

Each tagged release publishes a multi-arch image (`linux/amd64` + `linux/arm64`) to GitHub Container Registry, so you don't need a Go toolchain or a local build:

```bash
docker pull ghcr.io/dbtrail/bintrail:latest          # core CLI + MCP server
docker pull ghcr.io/dbtrail/bintrail-console:latest  # web console (serve/watch)
docker pull ghcr.io/dbtrail/bintrail-pg:latest       # PostgreSQL-source capturer
docker pull ghcr.io/dbtrail/bintrail-mongo:latest    # MongoDB-source capturer (experimental)
docker pull ghcr.io/dbtrail/bintrail:v0.7.12         # a specific version
```

`bintrail-console` is its own image (and GHCR package — it needs the same
one-time public-visibility flip described below): a single binary with
entrypoint `bintrail-console`, used by the Compose quickstart to run `watch`.
The cosign verification below applies to it equally
(`cosign verify ghcr.io/dbtrail/bintrail-console:latest …`).

The images and the release checksums are signed with [cosign](https://github.com/sigstore/cosign) (keyless, via GitHub OIDC). Verify an image before running it:

```bash
cosign verify ghcr.io/dbtrail/bintrail:latest \
  --certificate-identity-regexp "https://github.com/dbtrail/dbtrail/.*" \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com"
```

Every image also carries per-architecture SPDX SBOMs, attached as cosign
attestations under the same keyless OIDC identity — the input a CVE scanner
needs to answer "are we affected?" for the statically linked dependencies
(DuckDB, Arrow, the AWS SDK, …). Verify, and optionally extract, them:

```sh
# Verify the SBOM attestations (works against :latest, a version tag, or a digest)
cosign verify-attestation ghcr.io/dbtrail/bintrail:latest \
  --type spdxjson \
  --certificate-identity-regexp "https://github.com/dbtrail/dbtrail/.*" \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com"

# Extract the raw SPDX documents (one per architecture)
cosign download attestation ghcr.io/dbtrail/bintrail:latest \
  | jq -r '.payload | @base64d | fromjson | .predicate'
```

The same applies to `bintrail-console`, `bintrail-pg` and `bintrail-mongo`. (You can also scan
an image directly — `syft ghcr.io/dbtrail/bintrail:latest` or `docker scout
sbom` — without trusting our attestation.) SBOM files for the release
tarballs **and** the `.deb`/`.rpm` packages (`<artifact>.sbom.json`) are
attached to each release on the GitHub Releases page.

The demo image (`bintrail-demo`) embeds its SBOM and provenance as BuildKit
attestations in the image index instead — read them with:

```sh
docker buildx imagetools inspect ghcr.io/dbtrail/bintrail-demo:latest \
  --format '{{ json .SBOM }}'
```

> **Just evaluating?** `ghcr.io/dbtrail/bintrail-demo` is a zero-setup,
> single-container demo (MySQL + DBTrail + ProxySQL + traffic generator,
> evaluation-only) — see [demo.md](demo.md). It is a separate GHCR
> package and needs the same one-time public-visibility flip described below.

> **Maintainer note (one-time):** the first release creates the GHCR package as **private**. Anonymous `docker pull` only works once the package is made public: in the org's *Packages → bintrail → Package settings*, set visibility to **Public** and link it to this repository. Until then the `pull` commands above require `docker login ghcr.io`.

## Running with docker run

### One-off commands

```bash
# Initialize the index database
docker run --rm bintrail init \
  --index-dsn "root:password@tcp(mysql-host:3306)/bintrail_index"

# Take a schema snapshot
docker run --rm bintrail snapshot \
  --source-dsn "bintrail:password@tcp(source-host:3306)/" \
  --index-dsn  "root:password@tcp(mysql-host:3306)/bintrail_index" \
  --schemas    "myapp"

# Query indexed events
docker run --rm bintrail query \
  --index-dsn "root:password@tcp(mysql-host:3306)/bintrail_index" \
  --schema myapp --table users --limit 10
```

### Long-running stream

```bash
docker run -d \
  --name bintrail-stream \
  --restart always \
  bintrail stream \
    --index-dsn  "root:password@tcp(mysql-host:3306)/bintrail_index" \
    --source-dsn "bintrail:password@tcp(source-host:3306)/" \
    --server-id  1234 \
    --schemas    "myapp" \
    --metrics-addr ":9090" \
    --log-format json
```

### Running the MCP server

The image includes `bintrail-mcp` for use with Claude Code or Claude Desktop:

```bash
docker run -d \
  --name bintrail-mcp \
  -p 8080:8080 \
  -e BINTRAIL_INDEX_DSN="root:password@tcp(mysql-host:3306)/bintrail_index" \
  --entrypoint bintrail-mcp \
  bintrail --http :8080
```

## Docker Compose

The `docker-compose.yml` at the repository root is the zero-friction setup:
an index MySQL (persisted in a named volume) plus `bintrail-console watch` —
preflight checks, index tables, automatic schema snapshot, the live binlog
stream, **and the web interface**, in one `up -d`. It pulls the published
`ghcr.io/dbtrail/bintrail-console` image; no Go toolchain or local build
needed.

### Quick start

No clone, no config — the compose file is self-contained and the servers
to watch are added from the web interface afterwards:

```bash
curl -fsSLO https://raw.githubusercontent.com/dbtrail/dbtrail/main/docker-compose.yml
docker compose up -d
```

Open **http://127.0.0.1:8090**. On first run the web interface asks you to **create a
username and password**. Set them once; every later visit is a normal
sign-in.

Optional knobs go in a `.env` next to the file: `SOURCE_DSN` to start
streaming one source immediately at boot, `INDEX_DSN` to bring your own index
MySQL, `INDEX_BUFFER_POOL` for the bundled index MySQL's buffer pool (unset, the
compose file works it out from the machine's memory when the container
starts; see [deployment.md §3](deployment.md#innodb-tuning)), `CONSOLE_TOKEN` for an
opt-in API-automation token (humans use the password). (From a source checkout, `cp .env.example .env` gives you the
annotated template.)

A fresh install for PostgreSQL servers (`install-postgres.sh`) also writes
`DAEMON_GOMEMLIMIT` and `PG_ROUTER_GOMEMLIMIT`: the Go memory limit
(`GOMEMLIMIT`) of the `bintrail` and `pg-router` services, a fifth and a
quarter of the memory Docker reports, at least 512 MiB. Go then collects
sooner as a service's heap nears its limit; it is not a ceiling. Unset, there
is no limit.

Notes:

- `SOURCE_DSN` is the MySQL you want to watch. The user needs
  `REPLICATION SLAVE` and `REPLICATION CLIENT`, and `SELECT` and `SHOW VIEW`
  on each database to record, plus, for baselines (point-consistent by
  default), `RELOAD` (and `BACKUP_ADMIN` on MySQL/Percona 8.0+). On managed
  MySQL (RDS, Aurora, Cloud SQL) the default lock mode is not available:
  grant `LOCK TABLES` instead of `RELOAD`. The console's snapshots then use `lock-all` on their
  own (an Amazon RDS or Aurora host name picks it, and a refused default is
  retried once with it); `BASELINE_LOCK_MODE` in `.env` only overrides that
  choice. A MySQL on the
  same machine is reachable from inside Docker as `host.docker.internal`.
  On Linux the compose maps it with `host-gateway`, which needs Docker Engine
  20.10 or later running as root; with rootless Docker, or Podman before 4.7
  (which refuses to start the stack otherwise), set `HOST_GATEWAY` in `.env`
  to this machine's address. That MySQL must listen on more than `127.0.0.1`
  (`bind-address`) and allow its DBTrail user from other hosts (`'dbtrail'@'%'`).
- The web interface is published on the **host loopback only** (`127.0.0.1:8090`),
  which is why first-run browser setup is allowed (the compose sets
  `BINTRAIL_CONSOLE_ALLOW_SETUP` because the container itself binds `0.0.0.0`).
  The setup screen self-disables the moment a password exists. To reach the
  web interface from another machine, **set the password from the host shell first**
  (`docker compose exec -it bintrail bintrail-console user set-password`) —
  until you do, the compose stack would serve the create-password screen on
  whatever you publish (a loud startup warning fires while it is open). Then
  change the port mapping to `"8090:8090"`, ideally behind TLS
  (`BINTRAIL_CONSOLE_TLS_CERT`/`_TLS_KEY` or a TLS-terminating proxy).
- The credential file lives at `/var/lib/bintrail/console-auth.yaml` in the
  `bintrail-state` volume. **Forgot the password?** Reset it with
  `docker compose exec -it bintrail bintrail-console user set-password`
  (overwrites, no data lost). There is deliberately no password environment
  variable — `docker inspect` must never print a credential.
- `bintrail-console watch` is idempotent: restarts resume the stream from
  its saved checkpoint. The preflight (`doctor`) failing prints
  copy-pasteable remediation in the logs and the container retries.
- The servers saved in the web interface (the Servers menu) persist in the
  `bintrail-state` volume.
- The managed MCP token (**Settings → MCP Server**) lives at
  `/var/lib/bintrail/console-mcp-token.yaml` in the same volume, so an AI
  client you connected keeps working across restarts. An older copy of this
  compose file kept it inside the container, where recreating the container
  wiped it: take the updated file (see
  [Upgrading the stack](#upgrading-the-stack)) and generate the token once
  more, and it survives from then on.
- `BINTRAIL_TAG` in `.env` pins the image version (default `latest`). The
  install script writes the version it installed there (`BINTRAIL_TAG=0.130.0`:
  the release's git tag without the `v`, which is how the images are tagged),
  and takes the compose file from that same release, so the two match;
  building from a source checkout instead is a comment-toggle in the
  compose file (`build:` with `dockerfile: build/Dockerfile.bintrail-console`).

### Upgrading the stack

Your stack is two things: the images, and the compose file that wires them
together. `docker compose pull && docker compose up -d` upgrades the first and
never touches the second. Which images it pulls is the `BINTRAIL_TAG` line of
`.env` (the install script writes it; with none, `latest`). All the steps, for
a move to release `v0.131.0`:

```bash
# 1. the version: BINTRAIL_TAG=0.131.0 in .env (the image tag has no v)

# 2. the compose file of that release, which nothing else updates for you. It
#    downloads NEXT to yours, never over it, so your own edits are still there
#    to carry over
curl -fsSL -o docker-compose.yml.new https://raw.githubusercontent.com/dbtrail/dbtrail/v0.131.0/docker-compose.yml
diff docker-compose.yml docker-compose.yml.new     # carry your edits into the new file
mv docker-compose.yml.new docker-compose.yml

# 3. the images. Name the profiles you use: without them, the images only a
#    profile runs (baseline, iceberg-export) are not refreshed
docker compose pull
docker compose --profile baseline pull     # if you run the baseline profile

# 4. the containers, now running both
docker compose up -d
```

The install script follows the same rule: with `BINTRAIL_TAG` already in
`.env`, it takes the compose file of that version. So `docker compose down`
(the volumes stay), editing the line, moving `docker-compose.yml` aside and
re-running the installer also does all four steps; carry your own edits from
the old file into the new one afterwards.

Step 2 is the one people miss. `docker-compose.yml` is yours: you downloaded it
once. Volumes, mounts, published ports and profiles can only come from that
file, so a newer image cannot add them, and the guarantees you get are the ones
your file wires up. The download lands on `docker-compose.yml.new` on purpose,
so whatever you changed in your own file (a published port, the `build:`
toggle, a service you added) is still in front of you when you carry it across.
Your `.env` and every data volume carry over untouched: taking the new compose
file moves no data.

What a stale compose file costs:

| What your file is missing | What it costs | How it looks |
|---|---|---|
| `BINTRAIL_TELEMETRY_DIR` on the `bintrail`, `router` and `shim` services (file version 5) | the usage telemetry choice lives inside the container, so the next `up -d` that recreates it deletes the choice | **Silent.** Telemetry you turned off in the web interface, or with `telemetry off`, is on again after the upgrade. `BINTRAIL_TELEMETRY=off` and `DO_NOT_TRACK=1` in the file are not affected |
| the S3 variables, `BINTRAIL_TELEMETRY_DIR` and three `.env` settings on the `pg-router` service, and `BINTRAIL_TELEMETRY_DIR` on `iceberg-export-loop` (file version 13) | on the PostgreSQL port, time travel for a moment older than the local snapshots cannot read the server's S3 destination unless the machine has a role; `pg-router` and `iceberg-export-loop` do not follow the usage telemetry choice made in the web interface | **Silent** but for the time-travel query, which fails with an S3 credentials error. `PG_ROUTER_MAX_SOURCE_CONNECTIONS`, `PG_ROUTER_STATUS_STATEMENTS`, `SQL_PORT_MAX_ROWS` and `PG_ROUTER_AWS_*` in `.env` have no effect on `pg-router`. With MySQL or MariaDB servers only, the telemetry part is all that changes |
| `SQL_WORKER_NICE` passed to the `bintrail`, `router` and `pg-router` services (file version 14) | nothing changes while `.env` does not set it: the statements on the copy run 10 nice steps below each service either way | `SQL_WORKER_NICE` in `.env` has no effect, so the step cannot be changed or turned off. Taking the version 14 file lets it through |
| the `pg-router` service on port 5433 (file version 9) | nothing answers on the PostgreSQL port, where PostgreSQL clients read the copy of a PostgreSQL server | PostgreSQL clients that connect to 5433 are refused, with the port turned on or off. Nothing says so. An installation with MySQL or MariaDB servers only loses nothing |
| the `router` service on port 3309 (file version 4) | nothing answers on the MySQL port. This version serves it from the `router` service only; the `bintrail` service no longer opens it | MySQL clients that connected to 3309 are refused. With the port turned on, `bintrail` prints a `WARNING` at startup that says so (below) |
| the state paths on the `bintrail-state` volume | your username and password, the servers you added, and the AI connection token live inside the container, so the next `up -d` that recreates it deletes them | **Silent.** The web interface comes back asking you to create a password, exactly like a fresh install, and reports no loss. Fix this one first |
| the read-only index mount plus `BINTRAIL_INDEX_DATADIR_RO` | free disk space for the index cannot be measured | The preflight and the Retention page report it as not measurable |
| the `baseline-quiet` step of the `baseline` profile | an `ftwrl` dump from that profile asks for its lock while a long query runs, and writes to the tables that query reads stop until it ends | **Silent.** The dump works; the application's writes wait behind it. The step needs a `bintrail` image newer than 0.128.0 (step 1 above) |
| the `iceberg-export` profile and its volume | there is no one-shot Iceberg export to run | `docker compose --profile iceberg-export run ...` says the service does not exist |
| the `host.docker.internal` mapping (`extra_hosts`) | on Linux, a database on this same machine cannot be reached by that name | Adding the server fails with `lookup host.docker.internal: no such host` |
| `cpu_shares` on the `router` service (file version 7) | statements on the copy run with half the machine's cores, about half as fast on an analytical query (a full-table aggregate over 78 M rows: 7 to 10 s against 3 s on 4 cores) | the router's startup line and its card in the web interface say "statements use 2 of this machine's 4 cores". Taking the version 7 file gives them all |
| `cpu_shares` on the `pg-router` service | statements on the PostgreSQL port and capture share the cores on equal terms, so on a machine whose cores are all busy capture can fall behind while they run | **Silent.** Nothing says so; `PG_ROUTER_CPU_SHARES` in `.env` has no effect. An installation with MySQL or MariaDB servers only loses nothing |
| `SQL_FRESH` passed to the `router` service (file version 8) | nothing changes while `.env` does not set it | `SQL_FRESH=on` or `=off` in `.env` has no effect: the router's startup line says each server answers in its own mode and its card in the web interface says the same. Taking the version 8 file lets it through |
| the `index-mysql` entrypoint that sizes the buffer pool when `INDEX_BUFFER_POOL` is unset (file version 6) | without a value in `.env`, the index MySQL keeps InnoDB's 128 MB buffer pool, which caps capture on a busy source and slows every refresh of the copy for SQL | `doctor` warns "Index buffer pool" at 128 MB on a machine with about 4 GB or more; capture lag keeps growing. Taking the version 6 file changes this on the next `up -d`: an index MySQL that ran at 128 MB restarts with a quarter of the machine's memory. To keep it lower, set `INDEX_BUFFER_POOL` in `.env` first |
| `--innodb-buffer-pool-size=${INDEX_BUFFER_POOL:-128M}` on `index-mysql` | `INDEX_BUFFER_POOL` in `.env` does nothing, and the index MySQL keeps the 128 MB buffer pool | as above |
| `BINTRAIL_CONSOLE_SQL_PANEL` (the current file does not set it) | nothing: the SQL page it switched was removed in 0.75.0 | Remove the variable. It is read for one release and warns. SQL in the browser is on the Overview now and this variable does not control it |

**The MySQL port moved to the `router` service (file version 4).** Until
now the `bintrail` service opened the MySQL port on 3309. Now only the
`router` service answers it. If you update the
images and keep an older file, nothing answers on 3309: the old file either
has no `router` service or (a version 3 file, downloaded between releases)
starts it on port 3310. When the port is
turned on, the `bintrail` service says so at startup, in
`docker compose logs bintrail`, with a line that begins `WARNING: the MySQL
port is turned on and NOTHING ANSWERS ON IT (port 3309)` and ends with the
fix, which is step 2 above: download the current file next to yours, merge
your own edits into it, and move it into place. Three more things to know:

- The port's switch and password are kept on the state volume, so they carry
  over: a port that was on stays on, with the same password.
- If you edited the `3309` mapping of the `bintrail` service (widened it to
  `"3309:3309"`, or changed the host port), carry that edit to the `ports:`
  line of the `router` service in the new file. Left on `bintrail`, it
  publishes a port nothing listens on.
- The router is read-only unless `ROUTER_READ_ONLY=0` is set in `.env`.

Two things make this easier to catch:

- **The daemon says it once.** When it can see that it is running in a
  container and that wiring it would use is not there, it prints one line per
  problem at startup, with the fix, in `docker compose logs bintrail`. It says
  nothing when the stack is wired, it never repeats, and it never guesses: a
  check that cannot establish a fact stays quiet rather than sending you after
  a problem you do not have. This is the `watch` daemon, which is what this
  stack runs; a read-only `bintrail-console serve` reports nothing about the
  stack around it. One ordering to know: the settings-folder case needs a file
  to be there to see, so right after the upgrade that deleted one it has
  nothing to report and only speaks up on a later start. The table above is
  what to check before the upgrade, not after.
- **The file carries a version.** `x-bintrail-compose-version` at the top of
  `docker-compose.yml` is passed to the `bintrail` service, so a newer daemon can
  tell you your file is behind and name what is not in effect, instead of
  leaving you to diff two files. A file old enough to have no version number
  gets no such line.

### Metrics and the healthcheck

The `bintrail` service serves the watch daemon's Prometheus endpoint at
**http://127.0.0.1:9090/metrics** by default (host loopback only, same
posture as the web interface): per-source stream metrics (every metric carries a
`source` label) plus the `bintrail_index_*` gauges. The scrape config and
alerting rules in [Deployment §7 Observability](deployment.md#7-observability)
work against this endpoint as-is. A Prometheus running as a *container* on
the same compose network scrapes `bintrail:9090` and needs no published
port. Set `METRICS_ADDR=` (empty) in `.env` to disable the endpoint. It has
no authentication — widen the port mapping beyond loopback only behind a
firewall.

The service also carries a Docker **healthcheck** probing the daemon's
unauthenticated `GET /api/healthz`, so `docker compose ps` shows `(healthy)`
for a live daemon and `(unhealthy)` for one whose HTTP loop has died. Two
honest limits:

- Plain Docker/Compose **does not restart** an unhealthy container —
  `restart: unless-stopped` fires on process *exit* only. Swarm, Kubernetes,
  Podman's `--health-on-failure=restart`, or an autoheal sidecar are the
  pieces that act on health status; whether to run one is your call.
- A wedged capture *stream* behind a live HTTP loop passes this probe.
  Detect that with the stream-lag/error alerting rules on the metrics
  endpoint above, or `bintrail status --fail-on-gap` from cron.

### DuckDB's spatial extension

DuckDB needs its `spatial` extension for map columns (geometry types). The
image does not carry it: the `duckdb-spatial` service downloads it from
DuckDB's own repository, `extensions.duckdb.org` (27 to 29 MB, 73 to 81 MB
once unpacked, depending on the architecture), into the `dbtrail-duckdb`
volume. It downloads the build for the DuckDB version the image links and
keeps it only when its SHA-256 is one the compose file has, the same list
`install-server.sh` uses. `bintrail`, `router` and `pg-router` mount that
volume read-only at `/var/lib/dbtrail-duckdb`, where DBTrail looks for the
file, so there is nothing to configure. The console's SQL page and the MCP
`sql` tool load it for a statement that calls one of its `ST_` functions
([Map functions](console.md#map-functions-on-the-sql-page)).

The service runs on every `docker compose up -d` and then stops. When the
right file is already in the volume it downloads nothing, so a restart needs
no network. When it cannot add the file (no network, a proxy, a DuckDB
version the compose file has no SHA-256 for), it says why in its last line
and stops: nothing waits for it, and DBTrail runs as before. To see how its
last run ended, and to run it again:

```bash
docker compose logs duckdb-spatial
docker compose up duckdb-spatial
```

A few things to know:

- **Upgrades.** A new release can link a newer DuckDB. Its compose file has
  the SHA-256 for it, which is one more reason to take the compose file on
  every upgrade ([Upgrading the stack](#upgrading-the-stack)). The service
  removes the builds for DuckDB versions the image does not link.
- **Proxies.** Containers do not use the proxy of your shell. Docker gives them
  the one set under `proxies` in `~/.docker/config.json` of the user who runs
  `docker compose`.
- **Not wanted.** `DBTRAIL_SKIP_SPATIAL=1` in `.env` and the service downloads
  nothing; `0`, or no line, and it downloads. Any other value downloads nothing
  and says so. `install-postgres.sh` writes `1` there, and `install.sh` writes
  the value you set in its shell. A file an earlier run added stays in the
  volume, and the service's last line gives the command that empties it:
  `docker compose run --rm --no-deps --entrypoint sh duckdb-spatial -c 'rm -rf /var/lib/dbtrail-duckdb/*'`.
- **The volume is the service's.** It runs as root, removes what does not
  belong there (links, leftovers of a run cut short, a file that is not a
  checked build, the builds for other DuckDB versions), and gives what stays
  to root, folders 0755 and files 0644. The services that read it run as user 999 and cannot
  change it.

**With no internet on this machine**, download the file elsewhere and copy it
into the volume. The service's warning names the DuckDB version and the
platform (`v1.5.6` and `linux_amd64` below are examples). On a machine with
internet:

```bash
curl -fsSLO https://extensions.duckdb.org/v1.5.6/linux_amd64/spatial.duckdb_extension.gz
```

Copy the file next to `docker-compose.yml`, then, in that folder:

```bash
docker compose run --rm --no-deps \
  -v "$PWD/spatial.duckdb_extension.gz:/tmp/spatial.gz:ro" \
  --entrypoint sh duckdb-spatial -c \
  'mkdir -p /var/lib/dbtrail-duckdb/v1.5.6/linux_amd64 &&
   gzip -dc /tmp/spatial.gz > /var/lib/dbtrail-duckdb/v1.5.6/linux_amd64/spatial.duckdb_extension'
docker compose up duckdb-spatial
```

The second command checks the file against its SHA-256. It says
`already in place` when the file is the right one, and removes it when it is
not, or when the compose file has no SHA-256 for that DuckDB version. If the
service cannot tell which DuckDB the image links, it checks nothing, and its
last line says that what the volume holds was left unchecked.

### The bundled index MySQL 8.4

The bundled index is **MySQL 8.4 LTS**, pinned to an exact minor tag. The
container holds the binary; the data lives in a separate `bintrail-index-data`
volume — bumping a minor version is "swap the container, keep the volume"
(the PMM pattern). DBTrail **ships** this MySQL but does not **operate** it:
disk, backups, and upgrades are yours (for a managed, operated index, see
[dbtrail.com](https://dbtrail.com)). Support boundary: [SUPPORT.md](./SUPPORT.md).

**Credentials** — no static default password. On the first `up`, the
one-shot `index-init` service generates a random password into the
`bintrail-index-secret` volume (or takes one from `INDEX_MYSQL_ROOT_PASSWORD`
in `.env` if you set it *before* the first boot). Both the index MySQL and
DBTrail read it from there. The password is baked into the datadir at init,
so `bintrail-index-data` and `bintrail-index-secret` are a pair: back them up
together, and changing the password later means resetting both volumes.

`index-init` also makes a random token for the routers' status in a volume
of its own, `bintrail-router-token`: the web interface sends it, and the
`/status` of the router and of the pg-router, served on the compose network,
answers only with it. It is apart from the password so the two routers, which
need the token, never mount the password's volume. Losing it costs nothing: the next `up` makes a
new one, and the two services read it at start.

**Troubleshooting**: if `docker compose up` never gets the web interface listening,
the index MySQL likely isn't healthy yet (the `bintrail` service waits for it
via `depends_on`, so its own log stays empty until then). Check the index
directly: `docker compose logs index-init index-mysql`. A "password" or
"healthcheck" error there usually means the `bintrail-index-secret` volume was
reset out of sync with `bintrail-index-data` — reset both together.

**Disk-capacity monitoring (#948)** — `doctor`'s capacity check ([Capacity
Planning](./capacity.md)) needs an OS-level `statfs` to report the index's
free disk space, but the bundled index runs in its own `index-mysql`
container, reachable from `bintrail` only over `tcp(index-mysql:3306)` — so
the usual loopback/hostname check can never fire there. The compose file
works around this with a **read-only bind mount of the same
`bintrail-index-data` volume** into the `bintrail` service
(`/var/lib/bintrail-index-ro`), plus a `BINTRAIL_INDEX_DATADIR_RO`
environment variable that the entrypoint script sets **only** in the branch
where it also builds the bundled `tcp(index-mysql:3306)` DSN — so the mount
is trusted only when it is actually backing the index in effect, never for a
BYO `INDEX_DSN`. You shouldn't need to touch this; it's mentioned here so the
mount doesn't look mysterious in `docker compose config`. If you bring your
own index (below), the whole mechanism is inert: your `INDEX_DSN` skips the
branch that sets the env var, and `doctor` falls back to the loopback/hostname
check and then to reporting free space as not measurable (a SKIP with
guidance, never a green PASS). That guidance names what is missing: the
read-only mount and `BINTRAIL_INDEX_DATADIR_RO`, when your index answers
somewhere this process can reach locally. For an index at another address it
suggests no mount at all, since one that is not your index's would report the
wrong volume's free space; and when the address is local but the server can't
be confirmed to be this machine (a port-forward or a tunnel looks exactly like
that), it says to point the variable at the index's own data directory and
nothing else, for the same reason.

On **Docker Desktop** (macOS/Windows), named volumes are typically backed by
one shared VM disk, so the free-space number this check reports is that VM
disk's headroom — shared with `bintrail-state` and any other volumes, not
space reserved exclusively for the index datadir. On native Linux Docker,
each named volume is a directory on the host filesystem, so free space is
the host filesystem's, which is the more precise reading. Either way it's
the same number `df` on the volume's backing storage would show you — this
check doesn't invent a more precise figure than the platform actually has.

**Upgrading from a pre-8.4 bundled index** — the old eval index used a
`mysql:8.0` container on the `index-mysql-data` volume. The new compose uses a
**new** `bintrail-index-data` volume on 8.4 and leaves the old one untouched,
so by default DBTrail simply re-indexes into the fresh 8.4 volume from the
source's binlogs (the bundled index was always "volume loss = re-index").

> ⚠️ **The 8.4 datadir is non-downgradable.** A MySQL 8.4 server started on an
> 8.0 datadir runs an in-place upgrade automatically and **irreversibly** —
> you cannot go back to 8.0 afterward. That is exactly why the new volume name
> is used instead of reusing `index-mysql-data`: your old 8.0 data stays
> recoverable. To carry the old data forward deliberately, `mysqldump` from the
> old `index-mysql-data` volume and reload into the new one (a logical
> dump/restore, not an in-place datadir upgrade), or point `INDEX_DSN` at a BYO
> index instead.

**Upgrading a compose stack from before the web interface moved to its own image**: older
`docker-compose.yml` files ran `bintrail up --console` from the
`ghcr.io/dbtrail/bintrail` image. That flag no longer exists (the combined
daemon is now `bintrail-console watch`, in its own image), so a
`docker compose pull && up -d` on the OLD file crash-loops with
`unknown flag: --console`. The fix is to re-download `docker-compose.yml`
(see [Upgrading the stack](#upgrading-the-stack)) — image and command changed,
but your `.env` and all data volumes (`bintrail-index-data`,
`bintrail-index-secret`, `bintrail-state`, including the servers saved in the web interface)
carry over unchanged.

### Backing up / restoring the bundled index

The bundled `index-mysql` container is your forensic system of record
(`binlog_events` with full before/after images). DBTrail **ships** this MySQL
but does not **operate** it — backups are yours ([SUPPORT.md](./SUPPORT.md)).
Two paths:

**Logical dump (online, no downtime).** `mysqldump` runs inside the container,
reading the generated root password from the `bintrail-index-secret` volume:

```bash
docker compose exec index-mysql sh -c \
  'mysqldump -uroot -p"$(cat /run/secret/index_password)" \
     --single-transaction --routines --all-databases' > index-backup.sql
```

Restore the same way (`-T` disables the pseudo-TTY so the redirected file is
read as stdin):

```bash
docker compose exec -T index-mysql sh -c \
  'mysql -uroot -p"$(cat /run/secret/index_password)"' < index-backup.sql
```

**Offline volume snapshot (crash-consistent).** Stop the writers first, then
copy the datadir and its secret in **one** archive. The index password is baked
into the datadir at first init (see the compose file header), so
`bintrail-index-data` and `bintrail-index-secret` must always be backed up and
restored **as a pair** — a datadir paired with a mismatched secret breaks
authentication:

```bash
docker compose stop bintrail index-mysql
docker run --rm --volumes-from "$(docker compose ps -aq index-mysql)" \
  -v "$PWD":/backup alpine \
  tar czf /backup/index-volumes.tgz /var/lib/mysql /run/secret
docker compose start bintrail index-mysql
```

To restore that archive, bring the stack down (`docker compose down` keeps the
named volumes), extract the tarball back into the two volumes while nothing is
writing, then `docker compose up -d` — never reload a datadir without its
matching secret.

**Verify** either restore with `bintrail status`. The core `bintrail` binary
lives in the core image (the `bintrail-console` image omits it), and `index-mysql`
publishes no host port, so run it as a throwaway container that shares
`index-mysql`'s network and secret:

```bash
docker run --rm \
  --network "container:$(docker compose ps -q index-mysql)" \
  --volumes-from "$(docker compose ps -q index-mysql)" \
  --entrypoint sh ghcr.io/dbtrail/bintrail:latest -c \
  'bintrail status --index-dsn "root:$(cat /run/secret/index_password)@tcp(127.0.0.1:3306)/bintrail_index"'
```

A healthy index lists its servers, a recent stream position, and its partitions.

### Connecting to an external index MySQL (bring your own)

To run your own index instead of the bundled 8.4, set `INDEX_DSN` in `.env` to a MySQL 8.0, 8.4 or 9.7 you operate and
remove the bundled index from the compose file: delete the `index-mysql`
service, the `bintrail-index-data` volume, the `bintrail-index-secret` mount, the `bintrail-index-data`
read-only mount (`/var/lib/bintrail-index-ro`, used only by `doctor`'s
disk-capacity check against the *bundled* index — see above; harmless to
leave but pointless once you delete the volume it points at), and the
`depends_on: index-mysql` on the `bintrail` service (the opt-in `flashback`
and `iceberg-export` services carry the same mount and dependency, so do the
same there if you use those profiles).

**Keep `index-init`**, with its two volumes `bintrail-index-secret` and
`bintrail-router-token`: the `router` and `pg-router` services wait for it
(`depends_on`), and Docker Compose refuses a file where a service waits for one
that is not there. It is also what makes the token the routers' `/status` asks
for. With your own index it still writes a random password into
`bintrail-index-secret` on its first run, which nothing reads once the mounts
above are gone. DBTrail installs only its schema on your server;
its sizing, backups, and upgrades are yours — see
[Capacity Planning](./capacity.md), [deployment.md](./deployment.md), and
[SUPPORT.md](./SUPPORT.md). (The BYO contract floor stays MySQL **8.0+** —
only the *bundled* index is 8.4.)

### Baselines and Time-travel (the `baseline` profile)

The web interface's **Time-travel** tab reconstructs complete rows (baseline
snapshot + binlog deltas), so it needs **baseline Parquet snapshots**, and the
`bintrail-console` image deliberately ships without the `dump`/`baseline` commands. The
compose file includes an opt-in one-shot profile that produces them with zero
extra installs: the core `bintrail` CLI image first waits until the source
has no long-running statement (see the notes below), the official `mydumper`
image dumps the source over the network into a transient volume, then the
core image converts the dump to Parquet inside the `bintrail-state` volume.

Run it on demand (or from cron on the host):

```sh
# Single-source stack (SOURCE_DSN set in .env): no extra config needed.
docker compose --profile baseline run --rm baseline

# Any other source (e.g. one you added from the web interface):
BASELINE_SOURCE_DSN="repl:secret@tcp(db.example.com:3306)/" \
BASELINE_SCHEMAS="shop,billing" \
  docker compose --profile baseline run --rm baseline
```

Each run creates a new snapshot under
`/var/lib/bintrail/baselines/<timestamp>/<schema>/<table>.parquet` (in the
`bintrail-state` volume), with the source's binlog coordinates embedded so
reconstruct knows where deltas begin. Then point the daemon at it:

- **Servers added from the UI**: Snapshots (left nav) → **Where and how
  often** → the server's row → **Local folder** = `/var/lib/bintrail/baselines` (a
  *container* path — the `watch` daemon reads it, not your host). The
  server's Time-travel tab lights up, and its row shows a TT chip under
  Manage servers.
- **The boot `SOURCE_DSN` entry**: set `BASELINE_DIR=/var/lib/bintrail/baselines`
  in `.env` and `docker compose up -d` again.

The web interface also has an in-process **Create baseline** button (in the sidebar
on the Snapshots page, for the selected server) that runs the same
dump→convert→upload pipeline without the CLI profile — it's on by default in this compose stack;
set `BASELINE_TRIGGER=0` in `.env` to disable it. The button still needs a
source DSN and a baseline dir/S3 configured on the server before it does
anything.

The **Checks** section of Snapshots carries the verification runner (also on by default;
`VERIFY_TRIGGER=0` in `.env` to disable) that runs `bintrail verify` in-process
for the selected server — trigger a run, watch per-table match/mismatch/
inconclusive results land, and drill into a mismatch — see
[Checks, on the Snapshots page](console.md#the-snapshots-page).

**SQL over your Parquet** runs from the Overview: the **Ask it here** card opens
an editor, and each query runs in a separate process with its own limits, over
the copy on local disk, never inside the process that captures and never on
MySQL (see [SQL in the browser](console.md#sql-in-the-browser)). For no row cap
and no time limit, open **Snapshots → Download**, open **Use it where it
lives**, click **Download views.sql** on the **Download a DuckDB schema** card,
and run the file in your own DuckDB.

Notes:

- The dump is **point-consistent** by default (`--sync-thread-lock-mode FTWRL
  --trx-tables`, available since mydumper 0.18 — the pinned image is recent)
  — same default as `bintrail dump`. FTWRL holds one global read lock only
  long enough for every worker to open its snapshot at the same instant, and
  needs `RELOAD`/`FLUSH_TABLES` (plus `BACKUP_ADMIN` on MySQL/Percona 8.0+).
  On **managed MySQL (RDS/Aurora) `BACKUP_ADMIN` cannot be granted**, so
  `ftwrl` cannot run there: set `BASELINE_LOCK_MODE=lock-all`, which is
  equally point-consistent and needs only `LOCK TABLES`. This one-shot
  profile does not choose on its own, unlike the console's snapshots, which
  pick `lock-all` for an RDS or Aurora host by themselves. Otherwise
  `BASELINE_LOCK_MODE=safe-no-lock` dumps without either privilege (it
  aborts rather than write a torn snapshot, so expect it to refuse on a
  write-active source) or `=no-lock` accepts a torn one. It still reads every row of the selected
  schemas; schedule it off-peak for large sources. On sources with
  non-transactional tables (MyISAM), the binlog coordinates embedded in the
  snapshot may not exactly match those tables' data — the same caveat as
  `bintrail dump`.
- With `ftwrl`, the run first waits until the source has no statement that
  has been running for 1 s or more (step `baseline-quiet`): the lock has to
  wait for every statement already running, and from the moment it is asked
  for, writes to the tables that statement reads stop until it ends. It
  looks every 10 s for up to 10 minutes. If the source was never quiet, the
  run stops with `service "baseline-quiet" didn't complete successfully`
  before anything is locked or read. Run it again at a quieter time, or set
  `BASELINE_LOCK_MODE=lock-all`, which a running query does not hold up. See
  [`ftwrl` waits for a quiet source first](snapshot-lock-measurements.md#ftwrl-waits-for-a-quiet-source-first).
  - **Where it speaks.** `docker compose run` does not show this step's
    output. It is in `docker compose --profile baseline logs baseline-quiet`
    (the lines of every run since the step's container was last
    recreated, which a change of source or lock mode does): after a refusal, which connection
    held the run back (never the statement's text). Read it once after a run
    that worked too, because when the step cannot see the source it says why
    there and lets the dump go ahead without waiting.
  - **When it cannot see.** The source account sees other accounts'
    statements only with the `PROCESS` privilege
    (`GRANT PROCESS ON *.* TO ...`); without it the step waits only for the
    account's own. It also goes ahead when it cannot connect (it connects
    the way capture does, so a source that requires TLS needs it in the DSN
    even where mydumper negotiates it alone) or cannot read the process
    list.
  - **It needs a `bintrail` image newer than 0.128.0.** An older one fails
    at this step with `required flag(s) "output" not set`, and that includes
    a `latest` already on the machine: `docker compose pull` without the
    profile does not refresh the images only this profile uses. Run
    `docker compose --profile baseline pull`.
- **Sources with `explain_format=TREE` or `JSON`** (MySQL 9.x; `TREE` is
  the default of MySQL 9.7 and Percona Server 9.7). mydumper crashes on them with a
  segmentation fault while it sizes tables, unless its own sessions use
  `TRADITIONAL`. Step `baseline-quiet` asks the source for the variable in
  every lock mode and, when it exists, writes `/dump/mydumper-session.cnf`
  (in the `bintrail-dump` volume) with
  `[mydumper_session_variables] explain_format = TRADITIONAL`; the dump step
  passes it to mydumper with `--defaults-extra-file` and removes it when it
  ends. The server's own setting is not changed. MariaDB and MySQL before
  8.0.32 have no such variable and get no file: mydumper exits 1 on a session
  variable the server does not know. That step runs as root so it can write
  in the volume. If it cannot ask the source, it says so in its log and the
  dump goes ahead without the file. It needs a `bintrail` image newer than
  0.130.0; an older one writes nothing, and mydumper then crashes on such a
  source with exit 139, which the dump step's log explains. Check
  `BINTRAIL_TAG` and run `docker compose --profile baseline pull`, or set
  `explain_format=TRADITIONAL` on the source. The file is removed when the
  dump step exits; if that container is killed, the next run's
  `baseline-quiet` removes it.
- If the run fails with `service "baseline-dump" didn't complete
  successfully`, the cause (a mydumper error, a FATAL from the DSN/schema
  guards) is in `docker compose --profile baseline logs baseline-dump`.
- `BASELINE_SCHEMAS` defaults to `SCHEMAS`; empty dumps **all user schemas**
  (the system schemas `mysql`/`sys`/`performance_schema`/`information_schema`
  are always excluded — a least-privilege capture user can't read the `sys`
  views, and they're useless as a baseline). Set it to snapshot only specific
  schemas.
- Take a fresh baseline after `ALTER TABLE` (reconstruct needs the snapshot
  schema to match the deltas), and periodically so the binlog window between
  baseline and "now" stays short. Old snapshots are plain directories — prune
  them by deleting `<timestamp>` dirs in the volume.

### Iceberg tables from your backups (the `iceberg-export` profile)

Once you have baselines, the compose file can turn them into Apache Iceberg
tables that Spark, Trino, Athena, Snowflake and DuckDB read directly. It is
another opt-in one-shot, on the **core** image (the `bintrail-console` image ships
without the export commands):

```bash
docker compose --profile iceberg-export run --rm iceberg-export
```

The first run loads the newest snapshot; every run after that adds only what
changed since, so bringing the tables forward is cheap enough to schedule.
Hourly from the host's crontab:

```
17 * * * * cd /path/to/stack && docker compose --profile iceberg-export run --rm iceberg-export >> /var/log/bintrail-iceberg.log 2>&1
```

Or skip cron and keep it running as a service that exports again
`ICEBERG_EVERY` after each run ends (default `1h`, at least `1m`):

```bash
docker compose --profile iceberg-export-loop up -d iceberg-export-loop
```

The `iceberg-export-loop` service is the same export with the same settings,
behind its own profile so the one-shot's profile never starts it. A run that
fails is logged with the time of the next attempt and the service keeps
going; a mistake in the settings ends it at start, with the reason in
`docker compose logs iceberg-export-loop`. `docker compose stop` is safe even
mid-run: every table keeps its last complete commit. While one of the two runs
on the local warehouse, the other refuses.

Notes:

- It needs a baseline: run the `baseline` profile first, or set `BASELINE_S3`
  to a prefix that already holds snapshots. With neither, the service exits
  with a `FATAL` naming the directory it looked in.
- Tables are written to `<schema>/<table>/` under `WAREHOUSE_DIR` (default
  `/var/lib/bintrail-iceberg`) in the `bintrail-iceberg` volume. That volume
  is an **output**, not a system of record: it is rebuilt from the index and
  the baselines, so losing it costs a re-export and nothing else.
- The index DSN is the bundled one unless you set `INDEX_DSN`, exactly like
  the other services. That is worth knowing next to the web interface's **Keep it
  current with Iceberg** panel: this profile always runs against the stack's
  own index and backups, so if the server you picked there is a different one
  (its own `baseline_s3`, say), set `INDEX_DSN` and `BASELINE_DIR` /
  `BASELINE_S3` here to match, or run the command the panel prints instead.
  Without that, the run succeeds and exports the wrong tables.
- Set `ICEBERG_TABLES` to a comma-separated `schema.table` list to export only
  some tables (default: every table in the newest snapshot).
- To register the tables in AWS Glue or an Iceberg REST catalog instead of
  the local volume, set `ICEBERG_CATALOG` (`glue` or `rest`) and
  `WAREHOUSE_DIR` to the `s3://` location, plus `ICEBERG_CATALOG_URI`,
  `ICEBERG_CATALOG_WAREHOUSE`, `ICEBERG_CATALOG_SIGV4=1` and
  `ICEBERG_CATALOG_SCOPE` (the OAuth scope a credential asks for; Apache
  Polaris wants `PRINCIPAL_ROLE:ALL`) and `ICEBERG_CATALOG_ACCESS_DELEGATION`
  (`none` for a catalog with no storage credentials to vend) as the catalog
  needs. A REST secret goes in `.env` as `BINTRAIL_ICEBERG_CATALOG_TOKEN` or
  `BINTRAIL_ICEBERG_CATALOG_CREDENTIAL`: it reaches the container as a
  variable, never on a command line. See [Iceberg export](iceberg-export.md).
- A run that dies before committing leaves the previous copy in place and
  resumes from it. A run refuses to advance a table whose columns changed, or
  whose history has a gap, and says which; to load such a table again from a
  fresh baseline, remove its directory from the warehouse.
- It never runs inside the capture daemon. The export writes a new copy of the
  data, and keeping it out of `watch` is what makes sure a long export cannot
  slow capture down. See [Iceberg export](iceberg-export.md).

### The router: the service that answers the MySQL port

The stack starts a `router` service beside `bintrail`. MySQL clients and
applications connect to it, on port **3309**. It is the only service that
answers that port: the `bintrail` service captures and serves the web
interface, and opens no MySQL port. It is a service of its own so that
restarting `bintrail` does not drop its connections and a statement that
runs out of memory there cannot take capture with it.

The stack publishes it as `127.0.0.1:3309`. The router listens only while
the MySQL port is turned on in
the web interface (**Settings**, **MySQL clients**, **Connect a SQL client**),
with the password created there. It closes again when the port is turned off
there, and replacing the password closes the connections that were open. With
`CONSOLE_TOKEN` set in `.env`, the token is accepted as a password too while
the port is on; it does not open it.

Until then the container waits and uses next to nothing.

```bash
mysql -h 127.0.0.1 -P 3309 -u <server id or name> -p
mysql> SHOW ROUTER STATUS;   -- the copy's age, who answered, the pool
```

For another machine, open a tunnel, or widen the mapping to `"3309:3309"`
behind a firewall: the port's password reads every server. If 3309 is taken
on this machine, delete the whole `ports:` line of the `router` service
(`install.sh` does that for you and says so).

**Who answers.** As it comes, the copy answers every statement: the history
(`_flashback`, `_snapshot`, `_diff`) and ordinary SQL over the captured
tables. Nothing is sent to your MySQL.

**Engine Routing.** Engine Routing is a saved setting, on from the
moment the port is first turned on (adding the first server does it)
([Engine Routing](time-travel-sql.md#engine-routing-mysql-answers-the-copy-takes-the-heavy-reads)).
With it on, each statement goes to the server's source MySQL, except a
`SELECT` whose plan says it is expensive, which runs on the copy. Statements
are forwarded with that server's **forwarding account**: a
MySQL user of its own that you create and set on the server's page in the web
interface. Give it `SELECT` on what applications should read, and nothing
else:

```sql
CREATE USER 'report_ro'@'%' IDENTIFIED BY <choose a password>;
GRANT SELECT ON shop.* TO 'report_ro'@'%';
```

The account DBTrail captures with never runs a client's statement on the
router (with `SQL_FRESH_WAIT` on, the router uses it only to read the
source's binary log position, `SHOW BINARY LOG STATUS`): it reads
whatever capture needs, which with `SELECT ON *.*` includes the `mysql`
schema and the password hashes of every account. So a server with no
forwarding account is not forwarded for: the copy answers every statement
for it, the light reads too. Nothing the
client sends reaches the source until the server has that account.

**It is read-only unless you say otherwise.** A statement that is not a read
is refused with an error and never reaches the source.
`ROUTER_READ_ONLY=0` in `.env` makes it forward writes too, with each
server's forwarding account. Give that account the grants you mean before
setting it.

It reads the servers the web interface manages and the copies on the state
volume, which it mounts read-only. A server needs a copy on that volume for
ordinary SQL and, with Engine Routing on, a source address the container can
reach (as for `bintrail`). A server whose snapshots `bintrail` writes keeps
that copy in its local snapshot folder on the volume. For a server it only
reads from S3, the copy is the local mirror `bintrail` keeps on the same volume
([SQL on a server whose snapshots are only on S3](console.md#sql-on-a-server-whose-snapshots-are-only-on-s3));
the router reads it and brings nothing from the bucket itself.

**How much of the machine it takes.** How many statements run on the copy at
once is worked out from the cores and the memory the service may use. By
default it has no ceiling of its own. Its statements use every core, at a
lower CPU priority than capture (`cpu_shares: 256` in the file,
`ROUTER_CPU_SHARES` in `.env`; `CPUWeight=25` in the packaged systemd unit):
while capture and the snapshot refresh are quiet the statements have the
whole machine, and the kernel hands capture its cores back the moment it
needs them. The router reads its own weight at start (`cpu.weight`, whose
value for a given `cpu_shares` depends on the container runtime: 35 for 256
on runc 1.3, 10 on older ones; on cgroup v1 the share itself, where 512 or
less counts). Above half the default weight, when the weight cannot be read,
or on Kubernetes, it keeps half the cores for capture all the time,
and its log and the web interface's router card say so and what they read.
Inside the service, each statement runs in a process of its own 10 nice steps
below the router's (`SQL_WORKER_NICE`), so the router's own work, which
includes passing statements on to your MySQL, is served first.
Two setups this does not protect: capture's service lowered as well (leave
the other services at the default priority), and Kubernetes, where a
container's weight competes only inside its pod, so the router ignores it
there and keeps half; set a CPU limit on the router there. For memory it plans with half of the
machine for its statements, since capture uses the machine too, and in the
fresh mode a fifth for its tails (the newest changes laid over the copy),
while at least one server is fresh (the default; each server's choice is on
its Snapshots page, and `SQL_FRESH=off` makes every server fast). Each service can instead plan
with a share of the machine's memory (`BINTRAIL_MEMORY_SHARE`: `ROUTER_MEMORY_SHARE`
and `DAEMON_MEMORY_SHARE` in `.env`, empty by default): 0.3 for the router and
0.4 for the `bintrail` service beside the index MySQL's quarter add up to the
machine instead of each taking its own cut of all of it, which is the setting
for a host where the kernel stops DBTrail's processes for memory. Inside the
router's share, its statements and, in the fresh mode, its tails come out
of the same number.
Set `ROUTER_MEMORY` and `ROUTER_CPUS` in `.env` to give it hard ceilings: a
share then applies to that ceiling, and a statement that outgrows its memory
is stopped inside the router's own. To set the number of statements yourself,
set `ROUTER_CONCURRENCY`. Each statement
may reach `SQL_MEMORY` (2 GB unless set) plus a quarter, and the router keeps
half a gigabyte for itself. That number counts every statement at the most it
may take, and most take far less. So with no ceiling and no share of its own
the router may run up to as many again, within what the cores allow: one more
starts only while the machine has memory available for every running statement
at its full `SQL_MEMORY` plus 256 MB, itself included, with 1 GB left over.
Without that it waits its turn like any other. A number set in
`ROUTER_CONCURRENCY` is kept as it is. `docker compose logs router` shows the numbers it
worked out and why, as the budget less the tails in the fresh mode.

Two things to know before setting shares. A smaller share means less for
everything the process sizes from it: with 0.4 on an 8 GB host the `bintrail`
service's snapshot sessions drop to their 512 MiB floor, so the copy is
refreshed with less memory, and in the fresh mode the router's tails freeze
earlier on busy tables; a `SQL_MEMORY` or `ROUTER_CONCURRENCY` that
fitted the whole machine may not fit the share (the SQL card's 2 statements at
2 GB each are more than 3.2 GB), and the startup log says so naming the share;
and the router runs fewer statements at once on a mid-size host (16 GB: 3 with
half the machine, 1 with 0.3 of it less the tails). Set `ROUTER_CONCURRENCY`
to the number you want; a tail budget set past the share
(`BINTRAIL_SQL_TAIL_MAX_BYTES`) is warned at startup, not silently ignored.
The trade is being killed by the kernel against planning with less; the
startup lines of each service say what they planned with, so the choice can
be read back.

Without this service nothing serves the MySQL port: the web interface can
turn it on and nothing listens. The router itself is described in
[The router](time-travel-sql.md#the-router-the-process-that-serves-the-port).
What an application connected to the port sees while this service is down,
and a proxy in front that falls back to MySQL, are in
[When the router stops](time-travel-sql.md#when-the-router-stops).
### The PostgreSQL router: the service that answers the PostgreSQL port

The stack starts a `pg-router` service too. PostgreSQL clients and
applications connect to it, on port **5433**, to read the copy of a
PostgreSQL server. An installation serves one database family, so with MySQL
or MariaDB servers this service has nothing to answer for: it waits and uses
next to nothing.

The stack publishes it as `127.0.0.1:5433`. Like the MySQL port, it listens
only while the port for SQL clients is turned on in the web interface
(**Settings**, **Connect a SQL client**), with the password created there,
and closes with every connection when the port is turned off. With
`CONSOLE_TOKEN` set in `.env`, the token is accepted as a password too while
the port is on; it does not open it.

```bash
psql "host=127.0.0.1 port=5433 dbname=<server id or name> user=dbtrail_connect sslmode=require"
```

On the machine Docker runs on, `./dbtrail port connect <server>` opens that
machine's `psql` there, logged in, with no password to type.

The database name is the server's id or name; the username can be
anything, except that a server's application login opens that server alone,
and the monitor login opens none.
The copy answers reads, by PostgreSQL's rules. When the server has a
forwarding user (`bintrail-console server forward-user`; see
[docs/postgres.md](postgres.md#transactions-on-the-source-the-forwarding-user)),
your PostgreSQL answers the rest as that user, read-only: a statement the copy
answers differently or not at all, a transaction block a client opens, a
catalog statement the copy does not answer, and a statement that is cheap on
the source by its plan
([which side answers](postgres.md#which-side-answers-a-statement-on-the-postgresql-port)).
The role DBTrail captures with is used there only when you allow it for the
server, and then only for a plain `SELECT` on tables the copy holds
([forwarding with the capture account](postgres.md#forwarding-with-the-capture-account)).
A server with neither is not served: a client that connects gets an error that
says why and how to serve it. For a served server that hides tables or columns
nothing is sent to your PostgreSQL, and the copy answers alone. A statement that is not a read is refused and never
reaches the source.
To see which side answered a statement and why, send `SHOW
dbtrail.router_status` on the same connection
([docs/postgres.md](postgres.md#which-side-answered-a-statement-show-dbtrailrouter_status)).

For another machine, open a tunnel, or widen the mapping to `"5433:5433"`
behind a firewall: the port's password reads every server. If 5433 is taken
on this machine, delete the whole `ports:` line of the `pg-router` service
(`install.sh` does that for you and says so).

**Encryption.** The login is SCRAM-SHA-256, so the password never crosses the
network. A client that asks for TLS gets it. Out of the box the certificate is
made up when the service starts: `sslmode=require` works, and `verify-ca` and
`verify-full` refuse it. The port cannot turn away a client that asks for no
TLS, so set `sslmode=require` or stricter in every client that connects from
another machine.

To serve a certificate clients can verify, mount it into the service and name
the two paths in `.env`:

```yaml
  pg-router:
    volumes:
      - bintrail-state:/var/lib/bintrail:ro
      - /etc/dbtrail/tls:/tls:ro
```

```bash
# .env
PG_ROUTER_TLS_CERT=/tls/server.crt
PG_ROUTER_TLS_KEY=/tls/server.key
```

The key must be readable by the container's user and not encrypted. The
certificate is read when the service starts: restart `pg-router` to serve a
renewed one.

**Size.** The service is sized to fit beside capture without asking: four
statements at once and 256 clients. Each statement's threads are worked out
from the vCPUs the service may use (the container's CPU limit included): the
vCPUs over `PG_ROUTER_WORKERS`, rounded up, and the one kept for short
statements gets as many. That is 2 threads on 8 vCPUs and 4 on 16 with the
default 4 workers, and 4 on 8 vCPUs with 2 workers. The kept worker is not
counted because it is almost never busy; when it is, the vCPUs are
over-subscribed for a moment (by a quarter with 4 workers), which cost nothing
measurable in a test of 12 threads on 8 vCPUs, while idle vCPUs did. A number in
`PG_ROUTER_THREADS` is used exactly as it is. Each statement may take the
SQL memory (2GB unless set), so four at once can take 8GB, plus the recent
changes fresh mode holds for each server in fresh mode: on a machine with
16GB, set `PG_ROUTER_WORKERS=2` or `PG_ROUTER_MEMORY` (with fewer workers
each statement gets more threads unless `PG_ROUTER_THREADS` is set, and more
threads let it use more of its SQL memory, never past it). The service adds its
statements, those recent changes and the bundled index MySQL's buffer pool up
when it starts and once a minute after, and warns in its log when they may
need more memory than the machine has, with the number of workers or the SQL
memory that fits (`docker compose logs pg-router`; the PostgreSQL guide,
"Whether its memory fits the machine").

**CPU priority.** Like the MySQL router, the service runs at a lower CPU
priority than capture (`cpu_shares: 256` in the file, `PG_ROUTER_CPU_SHARES`
in `.env`; `CPUWeight=25` in the packaged systemd unit). While the machine has
idle cores nothing changes. When statements on the copy, capture and the
snapshot update want the same cores, the kernel serves capture and the update
first, and the statements take longer. Unlike the MySQL router, this service
does not read its priority: how many statements run at once and their threads
stay what `PG_ROUTER_WORKERS` and `PG_ROUTER_THREADS` say (the threads worked
out from the vCPUs when unset). Inside the service
the same holds one level down: each statement on the copy runs in a process of
its own, 10 nice steps below the router's (`SQL_WORKER_NICE` in `.env`, the
same in every service that runs SQL on the copy), so the short statements the
router passes to your PostgreSQL do not wait for a core behind a report. Two setups this
does not protect: capture's service lowered as well (leave the other services
at the default priority), and Kubernetes, where a container's weight competes
only inside its pod; set a CPU limit on the container there. A compose file
from before this line keeps running the service at the default priority, as
it did: take the current file to get it (the installer never replaces a file
that is already there).

| `.env` | What it sets | Unset |
|---|---|---|
| `PG_ROUTER_WORKERS` | statements that run on the copy at once (1 to 16) | 4 |
| `PG_ROUTER_THREADS` | threads each statement may use (1 to 16), or `auto` | `auto`: the vCPUs over `PG_ROUTER_WORKERS`, rounded up |
| `PG_ROUTER_MAX_CONNECTIONS` | clients connected at once; one more is refused | 256 |
| `PG_ROUTER_MAX_SOURCE_CONNECTIONS` | connections to the servers' own PostgreSQL held at once, every server together (1 to 1024); past it a statement that needs one waits up to 30 seconds and is then refused | 16 |
| `PG_ROUTER_MAX_WAIT` | how long a statement waits for its turn, e.g. `30s` | no limit of its own |
| `PG_ROUTER_STATUS_STATEMENTS` | `true` keeps a row per statement shape and side in the service's status (values blanked). It names your tables and columns: whoever holds the status token reads them | off |
| `PG_ROUTER_MEMORY`, `PG_ROUTER_CPUS` | ceilings for the whole service, e.g. `8g` and `4` | none |
| `PG_ROUTER_CPU_SHARES` | CPU priority of the service against the others (`cpu_shares`); `1024` is the default priority, the same as capture's | 256, below capture |
| `SQL_WORKER_NICE` | how many nice steps below the router's own process each statement on the copy runs (0 to 19); `off` runs them at its priority (shared with the other services) | 10 |
| `SQL_MEMORY` | memory each statement may use (shared with the other services) | 2GB |
| `SQL_PORT_MAX_ROWS` | most rows one statement returns; a result with more is refused, not cut (shared with the other services: set, it is the MySQL port's cap too). The PostgreSQL port also cuts a result past 1,000,000 cells, never under 10,000 rows | 200,000 (the MySQL port's is 10,000) |
| `PG_ROUTER_AWS_ACCESS_KEY_ID`, `PG_ROUTER_AWS_SECRET_ACCESS_KEY`, `PG_ROUTER_AWS_SESSION_TOKEN` | S3 keys for this service alone, which only reads S3 ([below](#read-only-keys-for-the-router)) | the shared `AWS_*` keys |

**S3.** The service is given the same S3 variables as `bintrail` (`AWS_*`,
`BINTRAIL_S3_ENDPOINT`, `BINTRAIL_S3_PATH_STYLE`): time travel on this port
for a moment older than the snapshots in the local folder reads the server's
S3 destination from this process. Without credentials that query fails; the
rest of the port does not need them.

### Time-travel SQL (`AS OF`) and the compose stack

The web interface's Time-travel tab and time-travel **SQL** (`SELECT … AS OF`) are
different surfaces. `AS OF` SQL is answered by `bintrail shim`, an in-process
MySQL-protocol server (a subcommand of the **core** `bintrail` binary; the
`bintrail-console` image deliberately omits it).

**The `flashback` profile — a dedicated time-travel terminal (no ProxySQL).**
The compose file ships an opt-in `shim` service: point a plain `mysql` client at
it and read historical row state. It uses the core image against the bundled
index. It serves the **boot `SOURCE_DSN` source** — the one the `bintrail`
service streams into `bintrail_index` — so it needs `SOURCE_DSN` set in `.env`
**and** the main stack running (the `bintrail` service creates the index tables
and streams; the shim only reads — it never provisions). Bring it up *with* the
full stack — note `up -d`, not `up -d shim`, so `bintrail` comes along:

```sh
# in .env: SOURCE_DSN=user:pass@tcp(your-db:3306)/yourdb
SHIM_USER=analyst SHIM_PASSWORD='pick-a-strong-one' \
  docker compose --profile flashback up -d

mysql -h 127.0.0.1 -P 3308 -u analyst -p
mysql> USE yourdb;
mysql> SELECT * FROM _flashback.orders AS OF '2026-05-02 10:00:00' WHERE id = 12345;
mysql> SELECT * FROM _snapshot.orders  AS OF '2026-05-02 10:00:00';   -- full table (needs a baseline)
mysql> SELECT * FROM _diff.orders BETWEEN '2026-05-01' AND '2026-05-02' WHERE id = 12345;
```

This is a **dedicated** terminal for time-travel: a normal `SELECT * FROM orders`
on this connection returns `ER_NOT_SUPPORTED_YET` (1235). The shim reads the
index only (it never touches your source). The shim process binds `0.0.0.0`
inside the container — and logs a non-loopback warning, which is expected — while
the `127.0.0.1:3308:3308` port mapping restricts host exposure to loopback. Notes:

- **`_snapshot.*` (the full table as it was) needs a baseline.** Run the
  `baseline` profile (above), add `BASELINE_DIR=/var/lib/bintrail/baselines` to
  `.env`, and re-run `docker compose --profile flashback up -d`. Without it,
  `_flashback.*` returns only rows with binlog activity in the retained window
  (a *partial* table), and full-table `_snapshot` degrades to that behaviour.
- **Sources added from the web interface are not served by this shim.** They stream
  into their own per-source index database (`bintrail_idx_<id>`), not
  `bintrail_index`. To time-travel one of those, point `INDEX_DSN` at that
  database (one shim per source — see [time-travel-sql.md](./time-travel-sql.md)
  "Single source MySQL per shim").
- **Use a throwaway credential.** `SHIM_PASSWORD` is passed via the environment
  (visible to `docker inspect`, like `AWS_SECRET_ACCESS_KEY` here) and written to
  `/tmp/shim.yaml` in the container — make it a dedicated analyst login, not a
  reused production password.
- **MySQL 8.4 / driver clients**: the default auth plugin
  (`mysql_native_password`) works for the `mysql` CLI; set
  `SHIM_AUTH_METHOD=caching_sha2_password` for a driver that requires it.
- **Bring-your-own index**: like the `bintrail` service, the `shim` service
  mounts `bintrail-index-secret` and depends on `index-mysql` — adjust both if
  you set `INDEX_DSN` and remove the bundled index.

**Transparent routing (ProxySQL).** To let an application's *normal* connection
mix live queries and `AS OF` queries on the same endpoint, put ProxySQL in front
— it routes virtual-schema queries to the shim and everything else to your real
MySQL. That is the full walkthrough in
[time-travel-sql.md](./time-travel-sql.md); for a zero-setup taste of the SQL
surface, use the demo image ([demo.md](./demo.md)).

## Environment variables

| Variable | Used by | Description |
|----------|---------|-------------|
| `SOURCE_DSN` | compose (optional) | DSN for a source MySQL to start watching at boot (empty = add servers from the web interface) |
| `INDEX_DSN` | compose (optional) | Bring-your-own index MySQL (default: the bundled container) |
| `SCHEMAS` | compose (optional) | Comma-separated schemas to track (empty = all user schemas) |
| `CONSOLE_TOKEN` | compose (optional) | Opt-in static API-automation token (default: none; humans sign in with a username and password) |
| `METRICS_ADDR` | compose (optional) | Container-side bind for the watch daemon's Prometheus `/metrics` (default `:9090`, published on the host loopback as `127.0.0.1:9090`; set empty to disable) |
| `ROUTER_MEMORY` | compose `router` service (optional) | Memory ceiling of the router (e.g. `8g`). Unset = none: the router plans with its share of the machine |
| `ROUTER_MEMORY_SHARE` | compose `router` service (optional) | Fraction of the machine's memory (or of `ROUTER_MEMORY`) the router plans with: its statements and, in the fresh mode, its tails together. Unset = the whole machine (half for statements, and a fifth for tails in the fresh mode); `0.3` beside `DAEMON_MEMORY_SHARE=0.4` and the index's quarter adds up to the machine |
| `DAEMON_MEMORY_SHARE` | compose `bintrail` service (optional) | Fraction of the machine's memory the watch daemon plans with: its snapshot work and its SQL card. Unset = the whole machine; a share also shrinks the snapshot work |
| `KEY_INDEX` | compose `bintrail` service (optional) | Whether a snapshot refresh resolves the keys a window changed through the key index beside each table's file instead of scanning the file. Unset = on; a file with no index gets one built at its next refresh. `0` turns it off |
| `ROUTER_CPUS` | compose `router` service (optional) | CPU ceiling of the router (e.g. `4`). Unset = none |
| `ROUTER_CPU_SHARES` | compose `router` service (optional) | CPU priority of the router against the other services (`cpu_shares`). Unset = 256, well below the default, so statements use every core and capture takes them back when it needs them. The weight it becomes depends on the runtime; the router's log says what it read |
| `SQL_WORKER_NICE` | compose `bintrail`, `router` and `pg-router` services (optional) | How many nice steps below its service's own process each SQL statement on the copy runs, 0 to 19 (Linux only). Unset = 10: while cores are idle nothing changes, and when the statements fill them the service's own work comes first (capture in `bintrail`, the statements a router passes to your database). `off` runs them at the service's priority. Lowering a priority needs no privilege, so it works in an unprivileged container |
| `SQL_FRESH` | compose `router` service (optional) | Unset = each server's own choice on its Snapshots page, fresh by default: the newest captured changes laid over each table's snapshot, answers about as far behind as capture, for a fifth of the router's memory and an update every second. `off` = the fast mode for every server: each table's last snapshot, as old as its last refresh. `on` = the fresh mode for every server. The Snapshots page shows each server's choice locked while it is `on` or `off` |
| `ROUTER_CONCURRENCY` | compose `router` service (optional) | How many statements run on the copy at once, 1 to 64. Unset = the router works it out: one per two of its cores, as many as its memory holds, and a few more while the machine has memory free for them (not with `ROUTER_MEMORY` or a share set). The rest wait their turn. Needs the current `docker-compose.yml` |
| `ROUTER_MAX_WAIT` | compose `router` service (optional) | How long a statement waits for its turn on the copy when every worker is busy (e.g. `30s`); past it the client gets an error. Unset = no limit: it waits for as long as its client stays connected |
| `ROUTER_READ_ONLY` | compose `router` service (optional) | The router refuses every statement that is not a read, and never sends it to the source (default `1`). `0` forwards writes too |
| `ROUTER_METRICS_ADDR` | compose `router` service (optional) | Container-side bind for the router's Prometheus `/metrics` and its `/status` document (default `:9091`, reachable as `router:9091` on the compose network and not published on the host; set empty to disable). `/status` asks for the token in `bintrail-router-token` |
| `ROUTER_STATUS_TOKEN_FILE` | compose `router` and `bintrail` services (optional) | Path, inside both containers, of the file that holds the router's status token (default `/run/router-token/router_status_token`, made by `index-init`) |
| `ROUTER_URL` | compose (optional) | Where the web interface reads the router's numbers to show them on its MySQL clients page (default `http://router:9091`, the `router` service; set empty to show nothing about a router) |
| `INDEX_MYSQL_ROOT_PASSWORD` | compose (optional) | Pin the bundled index root password (set *before* first boot; default: randomly generated into the `bintrail-index-secret` volume) |
| `DBTRAIL_SKIP_SPATIAL` | compose `duckdb-spatial` service (optional) | `1`: DuckDB's spatial extension is not downloaded; `0` or unset: it is ([DuckDB's spatial extension](#duckdbs-spatial-extension)) |
| `BINTRAIL_TAG` | compose (optional) | Image tag to run (default `latest`): the release version without the `v` (`0.130.0`). The install script writes the version it installed |
| `BASELINE_SOURCE_DSN` | compose `baseline` profile | Source MySQL to snapshot (default: `SOURCE_DSN`) |
| `BASELINE_SCHEMAS` | compose `baseline` profile | Comma-separated schemas to snapshot (default: `SCHEMAS`; empty = all user schemas, system schemas excluded) |
| `BASELINE_DIR` | compose (optional) | Baseline dir for the boot `SOURCE_DSN` entry — set `/var/lib/bintrail/baselines` after the first `baseline` profile run to enable Time-travel on it. Also enables full-table `_snapshot.*` on the `flashback` profile shim |
| `BASELINE_TRIGGER` | compose (optional) | Enables the web interface's in-process **Create baseline** button (dump→convert→upload) for a monitored server; **on by default**; set `BASELINE_TRIGGER=0` to disable |
| `VERIFY_TRIGGER` | compose (optional) | Enables the web interface's Storage **Verification** panel (runs `bintrail verify` in-process) for a monitored server; **on by default**; set `VERIFY_TRIGGER=0` to disable |
| `BINTRAIL_CONSOLE_SQL_PANEL` | retired | It switched the web interface's first SQL page, removed in 0.75.0. Read for one release, and warns that it does nothing. It does not control SQL in the browser |
| `WAREHOUSE_DIR` | compose `iceberg-export` profiles (optional) | Directory the Iceberg tables are written under (default `/var/lib/bintrail-iceberg`, in the `bintrail-iceberg` volume), or the `s3://` location with Glue or REST |
| `BASELINE_S3` | compose `iceberg-export` profile (optional) | S3 prefix holding the baseline snapshots to export from; wins over `BASELINE_DIR` |
| `ICEBERG_TABLES` | compose `iceberg-export` profile (optional) | Comma-separated `schema.table` list to export (default: every table in the newest snapshot) |
| `ICEBERG_EVERY` | compose `iceberg-export-loop` profile (optional) | How long the loop service waits after each run ends before the next (default `1h`, at least `1m`) |
| `ICEBERG_CATALOG` | compose `iceberg-export` profiles (optional) | `glue` or `rest` to register the tables in that catalog (default: the local volume); set `WAREHOUSE_DIR` to the `s3://` location |
| `ICEBERG_CATALOG_URI`, `ICEBERG_CATALOG_WAREHOUSE`, `ICEBERG_CATALOG_SIGV4` | compose `iceberg-export` profiles (optional) | The REST catalog's URL, warehouse identifier, and `1` to sign requests with AWS credentials |
| `ICEBERG_CATALOG_ACCESS_DELEGATION` | compose `iceberg-export` profiles (optional) | `none` to write the files with the container's own AWS credentials when the REST catalog has none to vend (default `vended-credentials`) |
| `ICEBERG_CATALOG_SCOPE` | compose `iceberg-export` profiles (optional) | OAuth scope for `BINTRAIL_ICEBERG_CATALOG_CREDENTIAL` (default `catalog`; Apache Polaris wants `PRINCIPAL_ROLE:ALL`) |
| `BINTRAIL_ICEBERG_CATALOG_TOKEN`, `BINTRAIL_ICEBERG_CATALOG_CREDENTIAL` | compose `iceberg-export` profiles (optional) | REST catalog bearer token or OAuth client credential, passed to the container as a variable |
| `SHIM_USER` | compose `flashback` profile | Login the time-travel `mysql` terminal authenticates with (required to start the `shim` service) |
| `SHIM_PASSWORD` | compose `flashback` profile | Cleartext password for `SHIM_USER` (required) |
| `SHIM_AUTH_METHOD` | compose `flashback` profile (optional) | Client auth plugin for the shim (default `mysql_native_password`; set `caching_sha2_password` for drivers that require it) |
| `BINTRAIL_INDEX_DSN` | bintrail-mcp | Index DSN for the MCP server |
| `AWS_ACCESS_KEY_ID` | compose (optional) | Static AWS credential for S3 (Archive to S3, baselines, and reading either back). Leave empty to rely on a mounted `~/.aws` or an EC2/ECS/EKS instance role instead — see below |
| `AWS_SECRET_ACCESS_KEY` | compose (optional) | Paired with `AWS_ACCESS_KEY_ID` above |
| `AWS_SESSION_TOKEN` | compose (optional) | Only needed for temporary/STS credentials |
| `AWS_REGION` | compose (optional) | Region for the S3 bucket(s) used by Archive to S3 / baselines |
| `ROUTER_AWS_ACCESS_KEY_ID`, `ROUTER_AWS_SECRET_ACCESS_KEY` | compose `router` service (optional) | S3 keys for the router alone, which only reads S3: give it read-only keys ([the policy](s3-iam-policy.md#read-only-access-for-the-router)) while `bintrail` keeps the keys that write. Unset = the shared `AWS_*` keys, as before. Both or neither: half a pair is refused at start |
| `ROUTER_AWS_SESSION_TOKEN` | compose `router` service (optional) | The token of temporary router keys. Without it the router's own keys carry no token, never the shared `AWS_SESSION_TOKEN` |
| `PG_ROUTER_AWS_ACCESS_KEY_ID`, `PG_ROUTER_AWS_SECRET_ACCESS_KEY`, `PG_ROUTER_AWS_SESSION_TOKEN` | compose `pg-router` service (optional) | The same three for the PostgreSQL router, with the same rules: read-only keys of its own, both or neither, and its own pair never carries the shared token |

(`SERVER_ID` is no longer needed — `bintrail-console watch` derives a stable
one from the source DSN.)

### S3 credentials (Archive to S3 / baselines)

Both **Archive to S3** (per-source, set from the web interface) and reading
**baseline** snapshots back from `s3://` go through the `bintrail` service's
ambient AWS credential chain — there's no per-source credential field. Set
`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN` /
`AWS_REGION` in `.env`, then `docker compose up -d` to recreate the container
with them (setting them in your host shell after the container is already
running does nothing — env vars only apply at container creation). Skip this
entirely if the host already provides credentials another way (a mounted
`~/.aws`, or an EC2/ECS/EKS instance role reachable from inside the
container) — the chain tries those too.

Missing/invalid credentials show up as:

- In `docker compose logs -f bintrail`: `duckdb: AWS credential chain
  resolved no usable credentials for S3 reads` (DuckDB, the daemon's Parquet
  query engine, couldn't resolve anything from the chain).
- In the web interface: `Could not list baselines: ... HTTP 403 Forbidden ...
  No credentials are provided`, or an equivalent 403 on Archive to S3 uploads.

Both point at the same root cause — no usable AWS credentials reached the
container — not an IAM permissions problem. Once credentials resolve, the IAM
principal still needs S3 permissions on the bucket: see [S3 IAM
Policy](s3-iam-policy.md) for a copy-paste policy covering Archive to S3,
baselines, and reading either back.

#### Read-only keys for the router

The `router` service gets the same AWS variables as `bintrail`, because a
`_snapshot` or `_flashback` query on the MySQL port that reaches back past the
local snapshots reads S3 from the router process. The router only reads; the
shared keys can also write and delete. To give it keys of its own, create
read-only keys ([the policy](s3-iam-policy.md#read-only-access-for-the-router))
and set in `.env`:

```bash
ROUTER_AWS_ACCESS_KEY_ID=AKIA...
ROUTER_AWS_SECRET_ACCESS_KEY=...
# only for temporary keys:
# ROUTER_AWS_SESSION_TOKEN=...
```

then `docker compose up -d router`. The rules:

- **Unset, nothing changes**: the router reads with `AWS_ACCESS_KEY_ID`,
  `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`, as before, and with none of
  them set, with the instance role or mounted `~/.aws`.
- **The router's own pair never carries the shared token.** Without
  `ROUTER_AWS_SESSION_TOKEN` the router runs with no session token: a token
  belongs to the keys it was issued with.
- **Half a pair is refused at start**, and so is a router token without a
  router pair: `docker compose logs router` names the variable that is
  missing, never a value.
- **The startup log says which keys it reads with**: `Router: S3 is read with
  the router's own keys (...)`, or `Router: S3 is read with the keys in
  AWS_ACCESS_KEY_ID. In the compose stack those are the capture service's
  ...`.
- **Region and endpoint stay shared** (`AWS_REGION`, `BINTRAIL_S3_ENDPOINT`):
  it is the same bucket.
- **A server whose S3 store has keys of its own** (an S3-compatible store set
  up in the web interface with an access key) is read with those keys by both
  services; `ROUTER_AWS_*` does not replace them.

**The PostgreSQL router has the same, under its own names.** The `pg-router`
service reads S3 for time travel on the PostgreSQL port, and only reads. Set
`PG_ROUTER_AWS_ACCESS_KEY_ID` and `PG_ROUTER_AWS_SECRET_ACCESS_KEY` (and
`PG_ROUTER_AWS_SESSION_TOKEN` for temporary keys) in `.env`, then `docker
compose up -d pg-router`. Every rule above holds with those names: unset, it
reads with the shared keys; its own pair never carries the shared token; half
a pair is refused at start (`docker compose logs pg-router` names the missing
variable); and its startup log says which keys it reads with, in a line that
starts with `PostgreSQL router: S3 is read with`. The same read-only policy
serves both routers, and the two do not share their own keys: `ROUTER_AWS_*`
is not read by `pg-router`, nor `PG_ROUTER_AWS_*` by `router`.

With the packaged systemd units, the three services read
`/etc/bintrail/bintrail-console.env`. Put the router's keys in a file of its
own and add it with `systemctl edit bintrail-router` (`systemctl edit
bintrail-pg-router` for the PostgreSQL router):

```ini
[Service]
EnvironmentFile=/etc/bintrail/router-aws.env
```

A later `EnvironmentFile` wins, so that file's `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` replace the shared ones for the router alone. If the
shared file sets `AWS_SESSION_TOKEN`, put `AWS_SESSION_TOKEN=` (empty) in the
router's file for long-term keys: the router drops an empty token at start,
and so does the PostgreSQL router.

## Image details

- **Base**: `debian:bookworm-slim` (glibc required by DuckDB)
- **Binaries**: `/usr/local/bin/bintrail`, `/usr/local/bin/bintrail-mcp`
- **Entrypoint**: `bintrail` (pass subcommands as arguments)
- **No shell scripts or init systems** — the container runs a single binary

The `ghcr.io/dbtrail/bintrail-console` image follows the same contract with
one binary: entrypoint `bintrail-console`, uid 999 pinned (the compose secret
volume is chowned to it), `/var/lib/bintrail` pre-created for the server
registry. Build it from source with
`docker build -f build/Dockerfile.bintrail-console -t bintrail-console .`

### The base image, `bintrail-console-base`

`ghcr.io/dbtrail/bintrail-console-base` holds everything the `bintrail-console` image
needs besides the binary: Debian, the pinned mydumper with the client library
it needs to log in, the `bintrail` user (uid 999) and its directories. You do
not run it yourself. It exists so that mydumper is installed in one place and
tested there: before a tag is published, `build/smoke-console-base.sh` runs the
image's mydumper against MySQL 8.0 and 8.4 on both architectures, as a user
created with the server's default login plugin.

Both `bintrail-console` image recipes are built `FROM` this image, so the image
you run carries exactly the mydumper that was tested.

To change it, edit `build/Dockerfile.console-base` and bump the tag in
`build/console-base.tag` in the same change. A published tag is never
overwritten. Every published image carries the SHA-256 of its Dockerfile as the
label `com.dbtrail.console-base.recipe-sha256`, and the workflow compares it
with the file in the tree: a changed Dockerfile behind a tag that is already
published fails the run, on the pull request and on main. Run the test locally
with `build/smoke-console-base.sh` (it needs only Docker).

The image is signed by its own workflow, so the identity to verify is narrower
than for the release images:

```bash
cosign verify ghcr.io/dbtrail/bintrail-console-base:<tag> \
  --certificate-identity "https://github.com/dbtrail/dbtrail/.github/workflows/console-base-image.yml@refs/heads/main" \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com"
```

### Why not Alpine?

DBTrail depends on DuckDB (`duckdb-go`) for querying Parquet archives. DuckDB's Go bindings include pre-compiled C libraries linked against glibc. Alpine uses musl libc, which is binary-incompatible and would cause runtime failures.

## Full demo

For a complete demo stack with traffic generation, Prometheus, and Grafana dashboards, see `demo/compose.yml` and `demo/README.md`.

## Usage telemetry

Official release images report metadata-only usage statistics (command name,
version, OS/arch, error class — never your data). Disable it for a stack in
`docker-compose.yml`:

```yaml
services:
  bintrail:
    environment:
      BINTRAIL_TELEMETRY: "off"     # or DO_NOT_TRACK=1
```

That example covers the `bintrail` service only. To turn it off for every
service at once, use the web interface (**Status → Usage telemetry**): the
bundled file keeps that choice on the `bintrail-state` volume
(`BINTRAIL_TELEMETRY_DIR`), where `router` and `shim` read it too, and it
survives upgrades.

A file older than version 5 does neither: the choice is deleted with the
container on the next upgrade, and `router` and `shim` never saw it. Take the
current file (see "Upgrading the stack"). **If you had turned telemetry off
before, turn it off once more after that upgrade**: the earlier choice was
inside the container the upgrade replaces. The one-shot `baseline` and
`iceberg-export` services follow only the environment settings above.

The **demo image** (`ghcr.io/dbtrail/bintrail-demo`) never reports, regardless
of configuration — it is hard-disabled in the image and asserted by its smoke
test. See [TELEMETRY.md](./TELEMETRY.md).
