# Installing DBTrail

Every way to install and first-run DBTrail, from the zero-friction Docker
Compose stack to building from source. If you just want the fastest path,
it's the first section — the same four lines as the README.

> **Naming note:** the project is **DBTrail**; the binaries, packages, and
> images keep the original engine name **`bintrail`** (`bintrail`,
> `bintrail-console`, `ghcr.io/dbtrail/bintrail`, `BINTRAIL_*` env vars).
> Existing installs, scripts, and services stay valid as-is.

## Which one to pick

Every path below runs the same program. What differs is how much comes with
it, and that is what matters once it runs unattended.

| Path | For production? | What it brings | What is left to you |
|---|---|---|---|
| [Docker Compose](#docker-compose-the-bundled-default) | Yes | Capture, the web interface, an index MySQL, mydumper for full reads, restart after a crash, a health check | Back up the index volumes and watch their disk. Re-download the compose file on every upgrade |
| [Linux server, without Docker](#install-on-a-linux-server-without-docker) | Yes | Capture, the web interface, the history store (a MySQL 8.4 of its own), mydumper, systemd services that start at boot and restart after a crash | Back up the history store's folder and watch its disk. Ubuntu 22.04/24.04, Debian 12, Amazon Linux 2023, and RHEL, Rocky Linux and AlmaLinux 9 only |
| [Kubernetes, with Helm](./kubernetes.md) | Tested on k3s, and briefly on EKS; MySQL and MariaDB sources | Capture, the web interface, the MySQL port, the history store (a MySQL 8.4 of its own), mydumper, restart after a crash, a health check | Back up the two volumes and watch their disk |
| [Amazon ECS](./ecs.md) | Yes | The `bintrail-console` image as one Fargate task: capture, the web interface, mydumper, a health check | An index MySQL (RDS), EFS for the saved state, a load balancer |
| [Docker image](#docker-image-without-compose) | Yes | The binaries. The `bintrail-console` image also carries mydumper; the `bintrail` image does not | An index MySQL, a volume for the state, a restart policy |
| [Linux packages](#linux-packages) | Yes | The binaries and their license texts. The `bintrail-console` package also brings a systemd service that starts at boot and restarts after a crash | An index MySQL, mydumper ([how to get it](./dump-and-baseline.md#getting-mydumper)). On releases up to 0.102.0, the service unit too ([deployment.md](./deployment.md#5-deployment-options) has one) |
| [Go install](#go-install), [source build](#build-from-source) | No | A binary built on your machine | Everything above, plus the build itself |

Why the last row is not for production: a binary you build is not the release
artifact that was signed, it needs Go and a C compiler on the host, and
`go install` reports its version as `dev`, so nobody can later tell which code
is running. Those two paths are for development and for running the CLI from
a workstation.

The three production paths differ in one way that is easy to miss. DBTrail
only captures while it is running, so a process that stops and is not
restarted leaves a gap in the history. The Compose stack restarts it for you,
and so does the service in the `bintrail-console` package once you enable it.
With a bare `docker run`, that restart is yours to set up.

## Requirements

- A **source MySQL 8.0, 8.4 or 9.7** with `binlog_format = ROW` and
  `binlog_row_image = FULL`. Don't guess: `bintrail doctor` checks everything
  and prints copy-pasteable remediation for whatever is missing.
- A MySQL user on the source with `REPLICATION SLAVE` and `REPLICATION CLIENT`,
  and `SELECT` and `SHOW VIEW` on each database to record, for capture and the
  first copy of your tables (the baseline), plus `RELOAD` (and `BACKUP_ADMIN` on
  MySQL/Percona 8.0+) for that copy and every later full read. On managed MySQL (RDS, Aurora, Cloud
  SQL) grant `LOCK TABLES` instead of `RELOAD` and `BACKUP_ADMIN`. See
  [streaming.md](./streaming.md#the-baseline-needs-a-lock-privilege-and-show-view).
- An **index MySQL 8.0, 8.4 or 9.7** database for DBTrail's data (the Compose stack
  bundles one).
- **Other sources:** besides MySQL, DBTrail can also capture from **MariaDB**
  ([10.11+](./mariadb.md), with 10.11, 11.4, 11.8 and 12.3 tested in CI) and
  **PostgreSQL** ([14+](./postgres.md)). Each is added in the web
  interface (**+ Add server** → pick the source type); PostgreSQL also ships a
  standalone `bintrail-pg` binary for headless/CLI deployments. Each has its
  own prerequisites; see the linked guide. An installation serves one family:
  MySQL and MariaDB together, or PostgreSQL. See
  [One database family per installation](#one-database-family-per-installation).
- Go 1.25+ (the module targets `go 1.25.11`) — only when building from source. The default `GOTOOLCHAIN=auto` fetches the right toolchain for you.

## Docker Compose (the bundled default)

One file, zero config — an index MySQL (persisted in a volume) and
`bintrail-console watch` in source-less daemon mode: the web interface plus the
control plane, waiting for you to add servers from the UI.

The shortest path is the install script — it does the two commands below
*and* waits for the web interface to actually answer before telling you where to
go next (and opens it in your browser when it can):

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install.sh | sh
```

It installs the newest release, and stays on it: the compose file comes from
that release's tag, and the version goes into `.env` as `BINTRAIL_TAG`
(`BINTRAIL_TAG=0.130.0`), so neither a re-run nor `docker compose pull` moves
it. Upgrading is changing that line ([Upgrading DBTrail](./upgrade.md#3-docker-compose-the-bundled-default)).
A `BINTRAIL_TAG` already in `.env` is never changed, and the installer then
takes the compose file of that version. To install a given release, run it
with `DBTRAIL_REF=v0.130.0 sh`; `DBTRAIL_REF` set to a branch (`main`) takes
that branch's files and writes no version, so the images follow `latest`. The
newest release is looked up on GitHub's API, which answers 60 lookups an hour
per address without a token; when it does not answer, the installer stops
before creating anything and says how to name the version yourself.

Docker's own messages from `docker compose pull` and `docker compose up -d`
go to `install.log` in the stack's folder, not to the screen. When one of the
two fails, the installer says where that log is; what went wrong is at its end.

It drops the stack in `./dbtrail` (override with `DBTRAIL_DIR`). If port 8090
is already taken, it stops before touching anything and prints the command to
run instead, on a port it found free:

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install.sh | DBTRAIL_PORT=8091 sh
```

The variables go on `sh`, after the pipe: that is the side that runs the
installer. `DBTRAIL_PORT` also points the startup banner (in
`docker compose logs`) at that port. If you change the `ports:` line of
`docker-compose.yml` yourself, change `BINTRAIL_CONSOLE_URL` beside it too. The stack also publishes Prometheus metrics on 9090, which is
Prometheus's own default port; when 9090 is taken the installer moves the
metrics to the next free port and says so. Choose one yourself with
`DBTRAIL_METRICS_PORT`. The stack also publishes the MySQL port on 3309 (it
answers nothing until the port is on: adding the first server turns it on,
or turn it on in the web interface). When 3309 is
taken, the installer leaves that port unpublished and says so; add a `ports:`
line to the `router` service of `docker-compose.yml` to use it. The PostgreSQL
port, 5433 (the `pg-router` service), is handled the same way. Prefer to drive Compose yourself?

Take the compose file of one release and write its version down, so a later
`docker compose pull` stays on it. Set `V` to the newest version on the
[releases page](https://github.com/dbtrail/dbtrail/releases), without the `v`:

```sh
V=0.130.0
curl -fsSLO https://raw.githubusercontent.com/dbtrail/dbtrail/v$V/docker-compose.yml
echo "BINTRAIL_TAG=$V" >> .env
docker compose up -d
docker compose logs -f bintrail
```

The logs print the address of the web interface:

```
The DBTrail web interface is running: open it and add the servers to watch:

    http://127.0.0.1:8090/

First run: open the URL and create your username and password.
```

Open it and use **+ Add server** (the Servers screen opens itself on a
fresh install). Connecting a MySQL or MariaDB server takes three steps:

1. **Where is it?** Type the host and port and press **Find it**. DBTrail reads
   the greeting the server sends before any login and says what answered
   (for example "MariaDB 10.11 on Amazon RDS"), or why nothing did: a name that
   does not exist, a firewall that drops the connection (with the address to
   allow), a closed port, something that is not MySQL, or a server that
   blocked DBTrail's address.
2. **Let DBTrail in.** Run the SQL block it shows, made for that server, with a
   generated password, and press **I ran it**. DBTrail never runs it itself.
3. **Checking.** The startup checks turn into a list of lights. A failing one
   shows its fix, and DBTrail checks again every 10 seconds until everything
   passes, then provisions a dedicated index for that server and starts
   streaming.

For PostgreSQL, S3 or an index of your own, the link at the foot of the form
opens the full form (see [postgres.md](./postgres.md)).

A database on this same machine is `host.docker.internal` from inside Docker.
On Linux the compose maps that name with `host-gateway`, which needs Docker
Engine 20.10 or later running as root; with rootless Docker, or Podman before
4.7, set `HOST_GATEWAY` in `.env` to this machine's address. That database
must also listen on more than `127.0.0.1`, and the user in the grant the
add-server form shows (`'dbtrail'@'%'`) must be allowed from other hosts. Repeat per server; everything you add resumes automatically when
the container restarts.

Prefer to start streaming one source immediately at boot? Set `SOURCE_DSN`
in a `.env` next to the compose file — that's optional now, not required.

**The bundled index is a pinned MySQL 8.4** with a generated password — it
holds the forensic record, so **it is your system of record, not a throwaway:
back up its volumes** (`bintrail-index-data` + `bintrail-index-secret`
together; volume loss means re-indexing). DBTrail **ships** that MySQL but
does not **operate** it — disk, backups, and upgrades are yours, as is sizing
(see [Capacity Planning](./capacity.md)). The ship-vs-operate boundary triage
cites is [SUPPORT.md](./SUPPORT.md). See [docker.md](./docker.md) for the
credential mechanism and the `8.0→8.4` upgrade note.

**Bring your own index MySQL** (co-equal path, not an afterthought): set
`INDEX_DSN` in `.env` to a MySQL 8.0, 8.4 or 9.7 you operate, and remove the bundled
`index-init` + `index-mysql` services. Same split — DBTrail installs and
migrates only its schema on whatever server you point it at; the contract
floor stays MySQL 8.0+ (only the *bundled* index is 8.4). Want it operated for
you? That's the managed service at [dbtrail.com](https://dbtrail.com).

All the optional knobs (pinned access token, schema filter, image tag)
live in
[`.env.example`](https://github.com/dbtrail/dbtrail/blob/main/.env.example);
the full walkthrough is in [docker.md](./docker.md).

**Upgrading later takes three commands, not two.** `docker compose pull` and
`docker compose up -d` bring new images and run them against the compose file
you already have, which nothing updates for you. Volumes, mounts, ports and
profiles can only come from that file, so the binaries move forward and the
stack around them does not. Re-download it, from the release you move to, as
part of every upgrade (here `v0.131.0`, after setting `BINTRAIL_TAG=0.131.0`
in `.env`):

```sh
curl -fsSL -o docker-compose.yml.new https://raw.githubusercontent.com/dbtrail/dbtrail/v0.131.0/docker-compose.yml
diff docker-compose.yml docker-compose.yml.new   # carry your edits into the new file
mv docker-compose.yml.new docker-compose.yml
docker compose pull
docker compose up -d
```

The download lands beside your file, not on top of it, so any edits of your own
(a published port, an extra service) are still there to carry across.
Your `.env` and every data volume carry over untouched. The one to know
about: without the current file's state paths, your username
and password, the servers you added, and the AI connection token live inside
the container and are deleted the next time it is recreated, with nothing
saying so. [Upgrading the stack](./docker.md#upgrading-the-stack) lists what
else a stale file costs.

## Install on a Linux server, without Docker

For a machine that does not run Docker. One command leaves DBTrail running as
systemd services of the machine, and sets up the store that keeps its change
history by itself. There is nothing to prepare and no database to install
first.

Use a different machine from your database server. The first snapshot reads
every table, and on the database's own machine it takes processors from your
application while it reads.

For MySQL and MariaDB servers:

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sudo sh
```

For PostgreSQL servers:

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sudo DBTRAIL_FOR=postgres sh
```

It runs on **Ubuntu 22.04 and 24.04, Debian 12, Amazon Linux 2023, and Red Hat
Enterprise Linux, Rocky Linux and AlmaLinux 9**, amd64
and arm64, with systemd. The variables go after `sudo`: it drops the ones
written before it. On Ubuntu 22.04 arm64 the MySQL installation is refused,
because there is no mydumper build for it (the first copy of a MySQL needs
one); the PostgreSQL installation works there.

What it does, in order, and what it prints for each step:

1. Checks the machine: root, systemd, the system and the architecture.
2. Installs from apt (dnf on Amazon Linux, RHEL, Rocky and Alma) the few system libraries the
   services need (and, for MySQL servers, the ones mydumper needs), and only
   the ones missing: a library already on the machine keeps its version. On
   the dnf systems it reads dnf's plan first, and installs nothing if dnf would
   upgrade or remove a package already there, or bring in a MySQL or MariaDB
   package. The output of apt, dnf and the packages goes to
   `/var/log/dbtrail-install.log`, not to the screen.
3. Downloads the `bintrail-console` package of the newest release (or the one
   `DBTRAIL_REF=v0.154.1` names), the `.deb` or the `.rpm`, checks it against
   the release's `checksums.txt`, and installs it. For MySQL servers it does
   the same with the `bintrail` package of that release, which holds the
   program `sudo dbtrail export iceberg <server>` runs
   ([Iceberg export](./iceberg-export.md#on-a-server-installed-without-docker)).
   A `bintrail` package newer than the release, installed by hand, is left as
   it is: the installer says so and goes on.
4. Sets up the **history store** (below) and writes its address in
   `/etc/bintrail/bintrail-console.env`.
5. For MySQL servers, installs mydumper 1.0.3-1 (the build the Docker image
   carries; on the dnf systems, mydumper's build for RHEL 9, which also runs on
   Amazon Linux),
   unless a mydumper 0.18.1 or newer is already on the machine.
6. For MySQL servers, downloads DuckDB's `spatial` extension from
   `extensions.duckdb.org` (27 to 29 MB, 73 to 81 MB once unpacked, depending
   on the architecture) into `/var/lib/dbtrail-duckdb`, where DBTrail looks
   for it, and checks it against the SHA-256 the installer has for that
   DuckDB version. `DBTRAIL_SKIP_SPATIAL=1` skips it.
7. Starts `bintrail-console` and waits until the web interface answers. Then it
   prints the five next steps, as commands to paste (`sudo dbtrail server add`,
   `sudo dbtrail snapshot run`, `sudo dbtrail port status`), with the browser
   as the other way.

Everything it starts answers on this machine only: the web interface on
`127.0.0.1:8090`, the MySQL port on `127.0.0.1:3309` (or, for PostgreSQL
servers, the PostgreSQL port on `127.0.0.1:5433`, and the MySQL port's service
is stopped), and the history store on `127.0.0.1:3316`.

### The history store

The history store is a MySQL 8.4 LTS (8.4.9, the same version as the bundled
`index-mysql` container, with the same tuning) that the installer puts in
place and systemd runs. DBTrail's programs never start, stop or manage it:
they connect to it as to any MySQL. It is kept apart from anything else on the
machine:

| | |
|---|---|
| Programs | `/opt/dbtrail-history/<version>`, and `current` pointing at the one that runs. Oracle's generic Linux build, downloaded and checked against the SHA-256 the installer pins. Nothing comes from apt or dnf, so a `mysql-server` package or a MySQL you run is never upgraded or replaced |
| Data | `/var/lib/dbtrail-history`, a folder of its own. The installer only ever initialises it empty; a folder there it has no record of is refused, never written over. To keep it on a disk of its own, mount the disk there before the first run and delete the empty `lost+found` the disk comes with, which would count as a file there |
| Options | `/etc/dbtrail-history/my.cnf`, passed with `--defaults-file` as the first option of every call, so `/etc/mysql/my.cnf`, `/etc/my.cnf` and `~/.my.cnf` are never read |
| Network | `127.0.0.1` only, on the first free port from 3316, with no X protocol port (MySQL 8.4 otherwise opens 33060 on every interface) |
| Account | `dbtrail-history`, a system account that cannot log in |
| Service | `dbtrail-history.service`. `bintrail-console` starts after it (a drop-in, `/etc/systemd/system/bintrail-console.service.d/history-store.conf`) |
| Passwords | Generated (48 hex characters) at the first start: the administrator's in `/etc/dbtrail-history/client.cnf`, DBTrail's in `/etc/bintrail/bintrail-console.env`. Both `0600` root, from the moment they are created |
| SELinux | Left as it is, enforcing or not. Where it is on, the installer runs `restorecon` on the history store's own folders, so they carry the labels the system's policy gives them, and systemd runs it like any other service started from `/opt`. It changes no policy, no port label and no setting. `firewalld` is not touched either: nothing listens beyond `127.0.0.1` |
| Memory | The buffer pool is a quarter of the machine's memory, at most 32G, and the 128 MB default under about 1 GB (the rule `bintrail doctor` uses). Under 4 GB the server's statistics tables (`performance_schema`) are off, which leaves a few hundred MB more to DBTrail |

```sh
systemctl status dbtrail-history
journalctl -u dbtrail-history -n 50
sudo /opt/dbtrail-history/current/bin/mysql --defaults-file=/etc/dbtrail-history/client.cnf   # its administrator, if you need it
```

To change its memory, set it in a drop-in rather than in `my.cnf`, which a
re-run writes again: `sudo systemctl edit dbtrail-history`, then under
`[Service]` an `ExecStart=` line that clears the packaged one and a new one
with `--innodb-buffer-pool-size=2G` after the `--defaults-file` option.

For PostgreSQL servers (`DBTRAIL_FOR=postgres`), the installer also gives
`bintrail-console` and `bintrail-pg-router` a Go memory limit each
(`GOMEMLIMIT`): a fifth and a quarter of the machine's memory, at least
512 MiB, in `/etc/systemd/system/<service>.service.d/go-memory.conf`. Go then
collects sooner as a service's heap nears its limit, instead of letting it
grow to twice what it holds. It is not a ceiling: a service past it keeps
running. A re-run writes the two files again from the machine's memory; a
`GOMEMLIMIT=` line in `/etc/bintrail/bintrail-console.env` overrides both. A
MySQL installation gets none.

**What to back up**: `/var/lib/dbtrail-history` together with
`/etc/dbtrail-history` and `/etc/bintrail/bintrail-console.env` (the data and
the passwords that open it), and `/var/lib/bintrail` (the servers you added,
the login). Stop `dbtrail-history` first for a copy of the folder, or take a
logical copy with its `mysqldump` and the `client.cnf` login.

### Run it again, upgrade

The installer can be run again at any time, as is. A re-run:

- installs the newest release of `bintrail-console` (`apt` or `rpm` upgrades
  it, and the package restarts the services that were running);
- keeps DuckDB's spatial extension when the file in place is the right build,
  downloads it otherwise, and removes builds for DuckDB versions no installed
  program uses;
- keeps the history store, its data, its port and both passwords. If the
  settings file lost its `BINTRAIL_INDEX_DSN` line (a purge of the package),
  DBTrail's account on the history store gets a new password and the line is
  written again;
- restarts nothing that did not change.

**Upgrading the history store.** When a newer installer pins a newer 8.4
(8.4.9 to 8.4.10, say), a re-run downloads it beside the running one, moves
`current` to it and restarts `dbtrail-history`. MySQL upgrades the data in
place on that start, which takes seconds to a few minutes; capture waits and
resumes from its saved position. The previous version's programs are then
removed. Within 8.4 LTS this is MySQL's supported in-place upgrade. The
installer never moves the history store back to an older version, and never
to 9.x. Copy the data folder before a re-run that upgrades it, if you want a
way back.

### Keep the history on a MySQL of your own

Bringing your own MySQL 8.0, 8.4 or 9.7 is an option, never a step. Put its
address in a file only root can read, give the file to the installer, and the
history store is not set up:

```sh
sudo install -m 0600 /dev/null /root/dbtrail-dsn
sudoedit /root/dbtrail-dsn      # one line: user:password@tcp(db.example.com:3306)/bintrail_index
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sudo INDEX_DSN_FILE=/root/dbtrail-dsn sh
```

`INDEX_DSN=<the DSN>` works too, but on the command line the password shows
in `ps` and in sudo's log.

A `BINTRAIL_INDEX_DSN` already in `/etc/bintrail/bintrail-console.env` is kept
the same way. Moving a history already in the history store to another server
is not something a re-run does: the installer refuses `INDEX_DSN` there.

### Removing it

To remove DBTrail and keep its history, so that running the installer again
later finds it (the history, the servers you added, the login):

```sh
sudo systemctl disable --now bintrail-console bintrail-router bintrail-pg-router dbtrail-history
sudo apt-get remove bintrail-console      # with dnf: sudo rpm -e bintrail-console
sudo apt-get remove bintrail              # with dnf: sudo rpm -e bintrail
sudo rm -rf /opt/dbtrail-history
sudo rm -f /etc/systemd/system/dbtrail-history.service /etc/systemd/system/bintrail-console.service.d/history-store.conf
sudo systemctl daemon-reload
```

This keeps `/var/lib/dbtrail-history` (the history) together with
`/etc/dbtrail-history` (its record and its administrator's password, without
which the installer will not touch that folder again) and `/var/lib/bintrail`.
A later run of the installer downloads the programs again and starts on the
same history.

To remove everything, the history too, run the commands above, then:

```sh
sudo apt-get purge bintrail-console
sudo apt-get purge bintrail
sudo rm -rf /var/lib/dbtrail-history /etc/dbtrail-history /var/lib/bintrail /var/lib/dbtrail-duckdb
sudo userdel dbtrail-history
```

On the dnf systems, `rpm -e` keeps the settings files, so the first line there is
`sudo rm -rf /etc/bintrail /etc/dbtrail` instead.

`bintrail` is the Iceberg export program, a package of its own. An
installation for PostgreSQL servers, or one made before the installer brought
it, does not have it: its line then answers that the package is not there,
and the other lines are not affected.

mydumper, if the installer put it there, stays: `sudo apt-get purge mydumper`
(with dnf, `sudo rpm -e mydumper`) removes it.

### What it does not do yet

- Red Hat Enterprise Linux, Rocky Linux and AlmaLinux 8: the installer refuses
  them before installing anything and points at the Docker installation.
  DBTrail's programs need glibc 2.34, and version 8 has 2.28, so they would
  not start there. (They carry their own C++ library, so the older one of
  version 9 is not a problem.)
- Other systems: the installer says so and points at the Docker installation.
- Disk: the history store's programs take about 380 MB on amd64 and about
  970 MB on arm64 (Oracle publishes no smaller build for arm64; its download
  is about 820 MB, against about 80 MB on amd64). Its data folder starts at
  about 2.2 GB, 2 GB of which is the redo log the tuning sets, before any
  history. Measured on fresh Ubuntu 24.04 amd64 and Debian 12 arm64 machines.
  Leave a few GB free beyond that: the default 8 GB disk of a cloud machine is
  tight.

## One database family per installation

An installation serves MySQL and MariaDB servers, or PostgreSQL servers, not
both. The first server you add decides which, and a server of the other family
is refused with a message that says so. Nothing is changed by the refusal.

MySQL and MariaDB support and PostgreSQL support are tested and released apart,
and the two are never run together in one process, so the combination is not
offered. This is about the databases DBTrail captures from. Where DBTrail keeps
its own data (the index) is MySQL for every family.

To use DBTrail with both, run a second installation beside the first, in a
folder with another name and on a port of its own:

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install.sh | DBTRAIL_DIR=./dbtrail-2 DBTRAIL_PORT=8091 sh
```

The second installation has its own containers, its own index and its own web
interface on that port, with its own login. The folder's name is what keeps
the two apart, not its place: two folders that end in the same name
(`/opt/dbtrail` and `/srv/dbtrail`) would share their data.

The ports the first installation holds are found taken: metrics move to a free
port by themselves, and the MySQL port (3309) is left unpublished, with the
installer saying so, and so is the PostgreSQL port (5433). An installation
uses the port of its own family and has no use for the other. A second
PostgreSQL installation adds a `ports:` line to its `pg-router` service (such
as `127.0.0.1:5434:5433`) and connects to that number. A second
MySQL or MariaDB installation does the same with the `router` service: the installer prints the `ports:` line to
add to its `docker-compose.yml` (such as `127.0.0.1:3310:3309`), and that
number is the one to use after `-P`, whatever the web interface prints.

If the servers file already holds both families (it was edited by hand, or
comes from a version before this rule), nothing stops: every server is still
captured and served, an error in the log names the servers, and a server can
still be edited, which is how a changed password is put right. No server can
be added until one family is left. Remove the servers of one family to get
there.

## Try it without installing anything (30 seconds)

Want to *feel* time-travel SQL before wiring anything up? The demo image
bundles MySQL, bintrail, ProxySQL, and a traffic generator in one
evaluation-only container:

```sh
docker run --rm -p 6033:6033 ghcr.io/dbtrail/bintrail-demo
```

Wait for the banner, give the traffic a minute to build history, then query a
row "as of" a minute ago over port 6033. The full walkthrough, credentials,
and more queries are in [demo.md](./demo.md). (Stateless, evaluation-only,
multi-arch — runs natively on amd64 and arm64, including Apple Silicon and
Graviton.)

## Docker image (without Compose)

```sh
docker pull ghcr.io/dbtrail/bintrail:latest
docker run --rm ghcr.io/dbtrail/bintrail:latest --version
```

Multi-arch (`linux/amd64` + `linux/arm64`), signed with cosign, with
per-architecture SPDX SBOMs attached to the image as cosign attestations. The image bundles both `bintrail` and `bintrail-mcp`; the
web interface ships as its own image, `ghcr.io/dbtrail/bintrail-console`
(`serve` = read-only web interface, `watch` = capture plus web interface in one daemon, which is what the
Compose stack runs). The PostgreSQL-source binary ships as its own image,
`ghcr.io/dbtrail/bintrail-pg`, and the experimental MongoDB one as
`ghcr.io/dbtrail/bintrail-mongo` ([mongodb.md](./mongodb.md)). See [docker.md](./docker.md) for signature verification,
`docker run` recipes, and the long-running stream container.

## Linux packages

`.deb` and `.rpm` for amd64 and arm64 are attached to every
[release](https://github.com/dbtrail/dbtrail/releases):

```sh
# Debian/Ubuntu
curl -fsSLO https://github.com/dbtrail/dbtrail/releases/latest/download/bintrail_VERSION_linux_amd64.deb
sudo dpkg -i bintrail_*_linux_amd64.deb

# RHEL/Fedora
sudo rpm -i bintrail_VERSION_linux_amd64.rpm
```

(Replace `VERSION` with the release version; `checksums.txt` is cosign-signed.
Each `.deb`/`.rpm`, like each tarball, has a syft SPDX SBOM sidecar —
`<artifact>.sbom.json` — attached to the release.)

### Verify a download

`checksums.txt` is signed keylessly with cosign; the signature is attached to
the release as a Sigstore **bundle** — `checksums.txt.sigstore.json`
(certificate, signature and transparency-log entry in one file). Verifying it
needs **cosign v3.0 or newer** (`cosign version`; on older cosign, `--bundle`
names a different legacy format and verification fails on a genuinely valid
artifact). With the bundle, `checksums.txt`, and your downloaded artifacts in
one directory:

```sh
cosign verify-blob \
  --bundle checksums.txt.sigstore.json \
  --certificate-identity-regexp '^https://github\.com/dbtrail/dbtrail/\.github/workflows/release\.yaml@refs/tags/' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  checksums.txt
sha256sum --check --ignore-missing checksums.txt   # macOS: shasum -a 256 --check
```

The first command proves `checksums.txt` was produced by this repository's
release workflow on a tag; the second proves your downloads match what the
release shipped. (Releases up to v0.53.0 attached the older
`checksums.txt.sig` + `checksums.txt.pem` pair instead — verify those with
`--signature`/`--certificate` in place of `--bundle`.) Container images are
signed separately — see [docker.md](./docker.md).

The `bintrail` package carries the core CLI + `bintrail-mcp`; the web interface
is a separate `bintrail-console` package — install it only where an operator
wants the UI. PostgreSQL-source capture is a separate `bintrail-pg`
package — install it only on hosts that capture from PostgreSQL.

### The `bintrail-console` service

From the release after 0.102.0 the `bintrail-console` package installs a
systemd service for `bintrail-console watch`, the daemon that captures and
serves the web interface. Installing the package does not start it: it cannot
run until it knows where the index MySQL is. (The package's second service,
the router, is started by the install: see below.)

```sh
sudoedit /etc/bintrail/bintrail-console.env     # set BINTRAIL_INDEX_DSN
sudo systemctl enable --now bintrail-console
journalctl -u bintrail-console -f
```

What the package puts on the machine:

| Path | What it is |
|---|---|
| `/usr/lib/systemd/system/bintrail-router.service` | The router's unit: the service that answers the MySQL port (3309). The package enables and starts it (below) |
| `/usr/lib/systemd/system/bintrail-pg-router.service` | The PostgreSQL router's unit: the service that answers the PostgreSQL port (5433). The package enables and starts it (below) |
| `/usr/lib/systemd/system/bintrail-console.service` | The unit: restarts whenever the process ends without being asked to stop, and gives capture 60 seconds to save its position on a stop |
| `/etc/bintrail/bintrail-console.env` | The settings, mode `0600` because the index DSN holds a password. Created on install when there is none; no upgrade overwrites it or asks about it |
| `/var/lib/bintrail` | What DBTrail saves: the servers you add, the login, Claude's token, the work folders of full reads |
| a `bintrail` system account | The account the service runs as. An account of that name that already exists is left as it is |

- **To change a setting**, edit the settings file and restart the service.
  To change the unit itself use `sudo systemctl edit bintrail-console`: that
  survives upgrades, an edit of the installed file does not.
- **An upgrade** restarts the service if it was running, so the new binary is
  the one capturing. Capture resumes from its saved position. If the service
  does not come back, the upgrade says so and names the log to read.
- **A removal** stops and disables the service. The settings file,
  `/var/lib/bintrail` and the account stay, so reinstalling finds the index,
  the servers and the login again; enable the service again after it. On
  Debian and Ubuntu `apt purge` also deletes the settings file.
- **A setting added by a later version** is not added to your settings file.
  The current text, with every setting and its comment, is always at
  `/usr/share/bintrail-console/bintrail-console.env`.
- **A unit you wrote yourself** at `/etc/systemd/system/bintrail-console.service`
  keeps winning over the packaged one. Delete it, then run
  `sudo systemctl daemon-reload`, to move to the packaged unit.
- The unit sets `Delegate=yes`, which lets the service manage its own control
  groups: each statement on the copy then runs under a memory ceiling of its
  own. That needs a systemd that marks the group it hands over. systemd 255
  (Ubuntu 24.04) does and 249 (Ubuntu 22.04) does not; the service says which
  at start.

#### The router, a second service of the same package

The package also installs `bintrail-router.service`, which runs
`bintrail-console router`: the service that answers the MySQL port, 3309
([The router](./time-travel-sql.md#the-router-the-process-that-serves-the-port)).
It is the only thing that answers that port: the capture service does not
open it.

The package enables and starts it, on a first install and on the first
upgrade that brings it. It needs no settings to start, and it accepts no
connection until the MySQL port is on: adding the first server turns it on,
or turn it on in the web interface.

```sh
systemctl status bintrail-router
journalctl -u bintrail-router -f
```

- It is started **once**. The package leaves a marker,
  `/etc/bintrail/.router-started`, so a later upgrade does not start a router
  you stopped. To stop it for good:
  `sudo systemctl disable --now bintrail-router`.
- It reads **the same settings file** as the capture service, so it serves the
  servers that one manages. Its own settings are at the end of that file,
  commented out: `BINTRAIL_ROUTER_LISTEN` (`127.0.0.1:3309` unless set),
  `BINTRAIL_ROUTER_TLS_CERT` and `BINTRAIL_ROUTER_TLS_KEY` (a certificate of
  your own for the port's TLS, see
  [TLS on the port](./time-travel-sql.md#tls-on-the-port)),
  `BINTRAIL_CONSOLE_ROUTE_READ_ONLY`, `BINTRAIL_ROUTER_METRICS_ADDR` and
  `BINTRAIL_CONSOLE_ROUTER_URL`.
- **Its numbers are on by default.** The router's unit sets
  `BINTRAIL_ROUTER_METRICS_ADDR=127.0.0.1:9091` and the capture unit sets
  `BINTRAIL_CONSOLE_ROUTER_URL=http://127.0.0.1:9091`, so the MySQL clients
  page shows who answered, the age of the copy, and the router's workers. A
  line in the settings file wins over either. Change both together, then
  restart both services.
- It **listens only while the MySQL port is turned on** in the web interface
  (**Settings**, **MySQL clients**, **Connect a SQL client**), with the password
  created there. `BINTRAIL_CONSOLE_TOKEN` in the settings file is accepted
  as a password too while the port is on; it does not open it.
- As it comes, **the copy answers every statement**. With Engine Routing on (a saved setting, on from the moment the port is
  first turned on, see
  [Engine Routing](./time-travel-sql.md#engine-routing-mysql-answers-the-copy-takes-the-heavy-reads)),
  statements are forwarded to **the source itself, live**, with each server's
  forwarding account: a MySQL user of its own, set on the server's page in
  the web interface, with `SELECT` on what applications should read. The
  account DBTrail captures with never runs a client's statement, so a server with no
  forwarding account is answered from the copy alone, the light reads too.
- It is **read-only** unless the settings file says
  `BINTRAIL_CONSOLE_ROUTE_READ_ONLY=0`: a statement that is not a read is
  refused and never reaches the source.
- It is **a service of its own**: restarting `bintrail-console` does not
  restart it or drop its connections, and it may run where capture is
  stopped. An upgrade restarts it if it was
  running, and says so if it does not come back. A removal stops and
  disables it.
- It has **no memory or CPU ceiling by default** and sizes itself from half of
  the machine, since capture uses the machine too. To give it ceilings of its
  own, `sudo systemctl edit bintrail-router` and set, under `[Service]`,
  `MemoryMax=8G` and `CPUQuota=400%` for example: it then uses all of what it
  was given.

**Upgrading from an earlier package.** In earlier packages the capture
service opened the MySQL port itself (turned on in the web interface, or with
`BINTRAIL_CONSOLE_FLASHBACK_LISTEN` in the settings file). After the upgrade:

- The package starts `bintrail-router`, and the MySQL port answers on
  **`127.0.0.1:3309`**: this machine only.
- **If the port answered other machines before** (`0.0.0.0:3309`, a LAN
  address) or used another port number, that address no longer decides. Set
  `BINTRAIL_ROUTER_LISTEN` to it in `/etc/bintrail/bintrail-console.env`,
  then `sudo systemctl restart bintrail-router`. Until then those clients
  are refused.
- `BINTRAIL_CONSOLE_FLASHBACK_LISTEN` no longer opens a port. If it is still
  in the settings file, the port is saved as on once (when it has no saved
  setting yet), and the capture service prints a `WARNING` in its log asking
  you to remove the line. Point clients at the router's address.
- `BINTRAIL_CONSOLE_ROUTE_MAX_COPY_AGE` no longer turns Engine Routing on. It
  only prints a `WARNING`. Remove it.
- The details are in
  [Upgrading](./time-travel-sql.md#upgrading-from-a-version-with-the-port-inside-watch).
The package still does not bring mydumper or an index MySQL. Full reads from
the web interface run the `mydumper` found on the `PATH` of the service, so
install it on that host
([Getting mydumper](./dump-and-baseline.md#getting-mydumper)). The `bintrail`
and `bintrail-pg` packages install binaries only.

## Go install

```sh
go install github.com/dbtrail/dbtrail/cmd/bintrail@latest
```

Requires CGO (DBTrail embeds DuckDB for Parquet archive queries).

## Build from source

```sh
git clone https://github.com/dbtrail/dbtrail
cd dbtrail
go build ./cmd/bintrail
```

`make build` builds both `bintrail` and `bintrail-mcp` with version metadata;
`make build-console` builds `bintrail-console`, the web interface binary;
`make build-pg` builds the `bintrail-pg` PostgreSQL-source binary.

> **On macOS** there are no prebuilt binaries and no Homebrew tap: releases
> ship Linux packages and container images. The supported paths on macOS are
> Docker (works great on Apple Silicon) and `go install`/source builds.

## First run with the binary

Two commands from zero to streaming:

```sh
# 1. Verify prerequisites and get copy-pasteable remediation for anything missing
bintrail doctor \
  --source-dsn "user:pass@tcp(source:3306)/" \
  --index-dsn  "user:pass@tcp(127.0.0.1:3306)/binlog_index"

# 2. Initialize and start streaming (idempotent — safe to re-run)
bintrail up \
  --source-dsn "user:pass@tcp(source:3306)/" \
  --index-dsn  "user:pass@tcp(127.0.0.1:3306)/binlog_index"
```

`bintrail up` runs preflight + creates index tables + auto-snapshots + starts
streaming, all in one. It resumes from the last checkpoint on restart and
auto-derives a `server-id` from your source DSN and this installation's index,
so a second installation capturing the same database gets its own. Want the web UI in
the same process? Run `bintrail-console watch` (same flags) instead — it is
`up` plus the web interface and the multi-server control plane.

Once it's running, the [Quickstart](quickstart.md) covers querying the index
and generating reversal SQL (`bintrail query` / `bintrail recover`) with worked
examples.

> **Managed MySQL (RDS, Aurora, Cloud SQL)?** `bintrail up` connects over the
> replication protocol — no disk access to binlogs required. See
> [streaming.md](./streaming.md).

#### The PostgreSQL router, a third service of the same package

The package also installs `bintrail-pg-router.service`, which runs
`bintrail-console pg-router`: the service that answers the PostgreSQL port,
5433, where PostgreSQL clients read the copy of a PostgreSQL server.

The package enables and starts it, as it does the router, and it is started
**once**: its marker is `/etc/bintrail/.pg-router-started`, so a later upgrade
does not start one you stopped. It needs no settings to start and accepts no
connection until the port for SQL clients is on. An installation serves one
database family, so with MySQL or MariaDB servers it has nothing to answer
for: it waits and uses next to nothing. To stop it for good:
`sudo systemctl disable --now bintrail-pg-router`. Its unit runs it at a
lower CPU priority than the service that captures (`CPUWeight=25`, as the
router's unit), so capture is served first when every core is busy.

```sh
systemctl status bintrail-pg-router
journalctl -u bintrail-pg-router -f
psql "host=127.0.0.1 port=5433 dbname=<server id or name> user=dbtrail_connect sslmode=require"
```

On this machine, `sudo dbtrail port connect <server>` opens `psql` there,
logged in, with no password to type.

It reads the same settings file. Its own settings are at the end of that file,
commented out: `BINTRAIL_PG_ROUTER_LISTEN` (`127.0.0.1:5433` unless set; on a
machine that runs a second PostgreSQL cluster, 5433 is often that cluster's,
so choose another), `BINTRAIL_PG_ROUTER_TLS_CERT` and
`BINTRAIL_PG_ROUTER_TLS_KEY` (a certificate clients can verify; unset,
`sslmode=require` works and `verify-ca` and `verify-full` do not), and
`BINTRAIL_PG_ROUTER_WORKERS`, `BINTRAIL_PG_ROUTER_THREADS` and
`BINTRAIL_PG_ROUTER_MAX_CONNECTIONS` (4, `auto` and 256 unless set; `auto` shares the machine's vCPUs among the
workers, rounded up), and
`BINTRAIL_PG_ROUTER_MAX_SOURCE_CONNECTIONS` (16), the connections it holds to
the servers' own PostgreSQL for the transaction blocks it sends there. The login is
SCRAM-SHA-256, so the password never crosses the network; the port cannot turn
away a client that asks for no TLS, so set `sslmode=require` in clients on
other machines.

### Step-by-step setup

Prefer running each phase explicitly (e.g. to deploy init and stream on
separate hosts)? The underlying commands remain available:

```sh
# 1. Verify prereqs (same as `bintrail up` Phase 1)
bintrail doctor --source-dsn "$SRC" --index-dsn "$IDX"

# 2. Create index tables
bintrail init --index-dsn "$IDX"

# 3. Snapshot schema metadata
bintrail snapshot --source-dsn "$SRC" --index-dsn "$IDX"

# 4. Either: stream live (recommended)
bintrail stream --source-dsn "$SRC" --index-dsn "$IDX" --server-id 12345

# Or: index from binlog files on disk
bintrail index --binlog-dir /var/lib/mysql --source-dsn "$SRC" --index-dsn "$IDX" --all
```

For cron, systemd units, and Ansible recipes, see [deployment.md](./deployment.md).

## Every command

| Command | Description |
|---|---|
| `doctor` | Diagnose source MySQL prerequisites and emit copy-pasteable remediation |
| `up` | One command: preflight + init + stream (the friction-free quickstart) |
| `init` | Create index tables in the target MySQL database |
| `snapshot` | Capture table and column metadata from the source server |
| `index` | Parse binlog files from disk and write row events to the index |
| `stream` | Connect as a replica and index row events in real-time |
| `query` | Search the index with flexible filters (schema, table, PK, time range, GTID) |
| `recover` | Generate reversal SQL for matching events |
| `recover-cascade` | Generate reversal SQL for rows hit by a foreign-key ON DELETE / ON UPDATE CASCADE / SET NULL |
| `reconstruct` | Rebuild row state at a point in time from baselines + binlog events |
| `verify` | Verify that a recovery would reproduce the source |
| `rotate` | Drop old partitions, add new ones, optionally archive to Parquet |
| `archive reconcile` | Re-sync archive_state with the Parquet files actually on disk / in S3 |
| `status` | Show indexed files, partition sizes, and event counts |
| `dump` | Invoke mydumper to create a logical dump of the source server |
| `baseline` | Convert mydumper output to Parquet snapshots |
| `upload` | Upload local Parquet files to S3 |
| `config init` | Generate a `.bintrail.env` configuration file |
| `init-shim` | Generate a `shim.yaml` for the time-travel SQL shim |
| `proxysql-config` | Generate ProxySQL setup SQL for time-travel SQL routing |
| `shim` | Run the in-process MySQL-protocol server for `_flashback`/`_diff`/`_snapshot` queries |
| `generate-key` | Generate an AES-256 encryption key for dump encryption |

All commands accept `--log-level` (default `info`) and `--log-format`
(default `text`). See each command's `--help` for flags and usage.

The web interface lives in the separate `bintrail-console` binary:
`serve` (read-only UI over an index) and `watch` (stream + web interface +
control plane in one daemon). See [console.md](./console.md).
