#!/bin/sh
# Runs after the files are unpacked (deb postinst, rpm %post).
#
# The settings file is created here, from the copy the package ships, and only
# when there is none: it is not a file the package owns, so no later version
# can overwrite it, prompt about it, or leave a second copy beside it.
#
# A first install neither enables nor starts the service: it cannot run until
# the settings file names the index MySQL. An upgrade restarts the service only
# if it was running, so the new binary is the one capturing.
set -e

settings=/etc/bintrail/bintrail-console.env
if [ ! -e "$settings" ]; then
    install -d -m 0755 /etc/bintrail
    install -m 0600 /usr/share/bintrail-console/bintrail-console.env "$settings"
fi

# The option file (#2671), read by every DBTrail program when it starts:
# installed the same way, from the copy the package ships, every option
# commented out. Readable by everyone, as it holds nothing yet: every user's
# dbtrail and bintrail commands read it too, and one they could not read
# would warn on each. Its header says to close it once it holds a password.
options=/etc/dbtrail/dbtrail.cnf
if [ ! -e "$options" ] && [ ! -L "$options" ]; then
    install -d -m 0755 /etc/dbtrail
    install -m 0644 /usr/share/bintrail-console/dbtrail.cnf "$options"
fi

# The web interface's address for the router (#3507): with it, the web
# console's login may log in to the MySQL port to run replication statements.
# A new settings file has the line; one from before 0.163.1 does not, so it is
# added here, to a file where nothing names it. A line the operator wrote,
# emptied (which turns it off) or commented out, in any case, or the option
# file setting it, is their choice and is left alone. The router sends the
# console's password to that address, so it is added only while the web
# interface is where the line says (127.0.0.1:8090, plain http); elsewhere one
# line says what to set. Appended, so the file keeps its owner and mode. The
# router's restart below, done only when it runs, is the one that reads it.
# The two paths change only for the tests.
console_url_line='BINTRAIL_ROUTER_CONSOLE_URL=http://127.0.0.1:8090'
url_settings=${BINTRAIL_PKG_SETTINGS:-$settings}
url_options=${BINTRAIL_PKG_OPTIONS:-$options}
# env_value NAME FILE: the value the last line that sets NAME gives it.
env_value() {
    sed -n "s/^[[:space:]]*$1[[:space:]]*=[[:space:]]*//p" "$2" | tail -n 1 | sed 's/[[:space:]]*$//' | tr -d "\"'"
}
if [ -f "$url_settings" ] \
    && ! grep -Eiq '^[[:space:]]*([#;][#;[:space:]]*)?(export[[:space:]]+)?BINTRAIL_ROUTER_CONSOLE_URL[[:space:]]*=' "$url_settings" \
    && ! { [ -f "$url_options" ] && grep -Eiq '^[[:space:]]*(loose[-_])?router[-_]console[-_]url[[:space:]]*=' "$url_options"; }; then
    at_default=yes
    case "$(env_value BINTRAIL_CONSOLE_LISTEN "$url_settings")" in
        ''|127.0.0.1:8090|localhost:8090|0.0.0.0:8090|:8090) ;;
        *) at_default=no ;;
    esac
    if [ -n "$(env_value BINTRAIL_CONSOLE_TLS_CERT "$url_settings")" ]; then
        at_default=no
    fi
    if [ -f "$url_options" ] && grep -Eiq '^[[:space:]]*(loose[-_])?console[-_](listen|tls[-_]cert)[[:space:]]*=' "$url_options"; then
        at_default=no
    fi
    lead=''
    if [ -s "$url_settings" ] && [ -n "$(tail -c 1 "$url_settings")" ]; then
        lead='
'
    fi
    if [ "$at_default" = no ]; then
        echo "BINTRAIL_ROUTER_CONSOLE_URL was not added to $url_settings: the web interface is not at http://127.0.0.1:8090 here. To let the web console's login run replication statements on the MySQL port (3309), set it to the web interface's address, then run: sudo systemctl restart bintrail-router"
    elif printf '%s%s\n' "$lead" "$console_url_line" 2>/dev/null >> "$url_settings"; then
        echo "Added $console_url_line to $url_settings: the web console's login may run replication statements on the MySQL port (3309)."
    else
        echo "WARNING: could not add $console_url_line to $url_settings. Add it by hand, then run: sudo systemctl restart bintrail-router"
    fi
fi

# No systemd running (a container build, a chroot): nothing to tell.
[ -d /run/systemd/system ] || exit 0

systemctl daemon-reload || true

upgrade=no
case "$1" in
    configure) [ -n "$2" ] && upgrade=yes ;;  # deb: $2 is the version replaced
    2) upgrade=yes ;;                         # rpm: 1 = install, 2 = upgrade
esac

if [ "$upgrade" = yes ] && systemctl is-active --quiet bintrail-console.service; then
    systemctl try-restart bintrail-console.service || true
    # The restart returns as soon as the process exists. Look once more, so an
    # upgrade that left nothing capturing does not end in silence.
    sleep 2
    if ! systemctl is-active --quiet bintrail-console.service; then
        echo "WARNING: bintrail-console did not come back after the upgrade."
        echo "Nothing is capturing. To see why:"
        echo "  journalctl -u bintrail-console -n 50"
    fi
elif ! systemctl is-enabled --quiet bintrail-console.service 2>/dev/null; then
    echo "DBTrail is installed but not started. Set BINTRAIL_INDEX_DSN in"
    echo "$settings, then run:"
    echo "  sudo systemctl enable --now bintrail-console"
fi

# The MySQL port (3309) is answered by a second service of this package,
# bintrail-router, and by nothing else: the capture service does not open it.
# So this one is enabled and started here, on a first install and on the first
# upgrade that brings it. It needs no settings to start, and it accepts no
# connection until the port is turned on in the web interface. The marker says
# it was enabled once, so a later upgrade leaves a router its operator stopped
# alone; it is written only when enabling worked, so one that did not is tried
# again by the next upgrade, and removing the package removes it. One that runs is restarted on its own account: it does not depend on
# the capture service, and may run where capture is stopped.
marker=${BINTRAIL_ROUTER_MARKER:-/etc/bintrail/.router-started}
router_check=no
if [ "$upgrade" = yes ] && systemctl is-active --quiet bintrail-router.service; then
    systemctl try-restart bintrail-router.service || true
    router_check=yes
    touch "$marker" 2>/dev/null || true
elif [ ! -e "$marker" ]; then
    # The folder both services work in. The capture unit creates it too, but
    # the router may be the first of the two to start.
    [ -d /var/lib/bintrail ] || install -d -o bintrail -g bintrail -m 0750 /var/lib/bintrail
    if systemctl enable --now bintrail-router.service; then
        router_check=yes
        touch "$marker" 2>/dev/null || true
        echo "The MySQL port (3309) is answered by the bintrail-router service,"
        echo "started now. Until the port is on (adding the first server turns it"
        echo "on: sudo dbtrail server add ...), it takes only the web console's"
        echo "login, over TLS, for replication statements."
    else
        echo "WARNING: the bintrail-router service could not be enabled."
        echo "Nothing answers on the MySQL port (3309) until it runs:"
        echo "  sudo systemctl enable --now bintrail-router"
    fi
fi
if [ "$router_check" = yes ]; then
    sleep 2
    if ! systemctl is-active --quiet bintrail-router.service; then
        echo "WARNING: bintrail-router is not running."
        echo "Nothing answers on the MySQL port (3309). To see why:"
        echo "  journalctl -u bintrail-router -n 50"
    fi
fi

# The PostgreSQL port (5433) is answered by a third service of this package,
# bintrail-pg-router, handled as the router is above: enabled and started
# once (its own marker), left alone after that if its operator stopped it,
# restarted on an upgrade when it runs. It needs no settings to start, accepts
# no connection until the port for SQL clients is turned on in the web
# interface, and with MySQL or MariaDB servers it waits.
pg_marker=${BINTRAIL_PG_ROUTER_MARKER:-/etc/bintrail/.pg-router-started}
pg_check=no
if [ "$upgrade" = yes ] && systemctl is-active --quiet bintrail-pg-router.service; then
    systemctl try-restart bintrail-pg-router.service || true
    pg_check=yes
    touch "$pg_marker" 2>/dev/null || true
elif [ ! -e "$pg_marker" ]; then
    [ -d /var/lib/bintrail ] || install -d -o bintrail -g bintrail -m 0750 /var/lib/bintrail
    if systemctl enable --now bintrail-pg-router.service; then
        pg_check=yes
        touch "$pg_marker" 2>/dev/null || true
        echo "The PostgreSQL port (5433) is answered by the bintrail-pg-router"
        echo "service, which runs from now on. It accepts no connection until the"
        echo "port for SQL clients is on."
    else
        echo "WARNING: the bintrail-pg-router service did not enable."
        echo "Nothing answers on the PostgreSQL port (5433) until it runs:"
        echo "  sudo systemctl enable --now bintrail-pg-router"
    fi
fi
if [ "$pg_check" = yes ]; then
    sleep 2
    if ! systemctl is-active --quiet bintrail-pg-router.service; then
        echo "WARNING: bintrail-pg-router is not running."
        echo "Nothing answers on the PostgreSQL port (5433). To see why:"
        echo "  journalctl -u bintrail-pg-router -n 50"
    fi
fi
