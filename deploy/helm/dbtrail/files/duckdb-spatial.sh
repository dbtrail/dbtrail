# DuckDB's spatial extension, put in the state volume by dbtrail-0's
# duckdb-spatial step (dbtrail.spatialInit in templates/_helpers.tpl). The
# same steps and the same SPATIAL_SHA_ lines as docker-compose.yml's
# duckdb-spatial service, but run by user 999. test/installer runs this file
# and holds its lines equal to install-server.sh's.
# The pod starts whatever happens here: every way out exits 0 and says one last
# line, the only one that starts with "spatial extension: ". The step makes
# the pod wait only while the file is missing, never past the limit below.
# Kubernetes turns two dollar signs in a row into one: write none here.
top=/var/lib/dbtrail-duckdb
prog=/usr/local/bin/bintrail-console
base=https://extensions.duckdb.org
max=268435456
# The most the download may take, in seconds.
limit=120
SPATIAL_SHA_v1_5_6_linux_amd64=bcaa2dd6b967b20985bf34aef3f9f1c04621d81546580cf6ee897c388bdd67c0
SPATIAL_SHA_v1_5_6_linux_arm64=96b8d4b5d735e9ebe91da7badee4328dfbd07068ce4885d1d9b6de8c22370b14
again="It is tried again each time this pod starts. By hand, or with no internet: docs/kubernetes.md, DuckDB's spatial extension."
image="Run the image this chart comes with (image.repository and image.tag in your values change it)."
empty="To empty that folder: kubectl exec ${HOSTNAME:-dbtrail-0} -- sh -c 'rm -rf /var/lib/bintrail/dbtrail-duckdb/v*' (add -n and the namespace), then delete the pod so that it starts again."
ok() { echo "spatial extension: $1"; exit 0; }
# held: the folder holds an extension file DuckDB may load: one for this
# image's DuckDB, or any while that version is not known.
v=
held() {
  for h in "$top"/${v:-*}/*/spatial.duckdb_extension; do [ -f "$h" ] && return 0; done
  return 1
}
# A warning says what is left: nothing, or a file that is not known to be right.
kept="What $top already holds was left there unchecked, and the web interface could load it."
no() {
  if held; then
    echo "spatial extension: warning: $1 $kept${2:+ $2} $empty"
  else
    echo "spatial extension: warning: $1 DBTrail runs without it.${2:+ $2}"
  fi
  exit 0
}
# sh is the container's first process, which a stop signal does not end by
# itself: without this, a pod deleted during the download would stay for its
# whole grace period.
stopped() {
  rm -f "${gz:-}" "${flag:-}" "${tmp:-}"
  echo "spatial extension: warning: this pod was stopped before the step was done. $again"
  exit 0
}
trap stopped TERM
sum_of() { sha256sum < "$1" | cut -d ' ' -f 1; }
is_sum() { case "$1" in *[!0-9a-f]*) return 1 ;; esac; [ "${#1}" -eq 64 ]; }
# The DuckDB version a duckdb-go-bindings version stands for, as
# install-server.sh reads it.
duckdb_of() {
  m=${1#v0.}; m=${m%%.*}
  case "$m" in ''|0*|*[!0-9]*) return 1 ;; esac
  [ "${#m}" -ge 5 ] && [ "${#m}" -le 6 ] || return 1
  printf 'v%s.%s.%s' "$((m / 10000))" "$((m / 100 % 100))" "$((m % 100))"
}
umask 022
for c in wget timeout sha256sum gzip od find mktemp; do
  command -v "$c" > /dev/null || no "this image has no $c, so DuckDB's spatial extension was not downloaded." "$image"
done
arch=$(uname -m)
case "$arch" in
  x86_64|amd64) plat=linux_amd64 ;;
  aarch64|arm64) plat=linux_arm64 ;;
  *) no "DuckDB publishes no build of DuckDB's spatial extension for this machine ($arch), so it was not added." ;;
esac
# Links and what a run cut short left go. Not the folder itself: Kubernetes
# makes it, and it is not this user's.
find "$top" -mindepth 1 \( -type l -o \( ! -type d ! -type f \) -o \( -type f -name '.spatial.*' \) \) -exec rm -f {} + ||
  no "could not put $top in order (the words are above), so DuckDB's spatial extension was not added." "$again"
tab=$(printf '\t')
b=$(LC_ALL=C grep -a -o -m 1 "github.com/duckdb/duckdb-go-bindings${tab}v0\.[0-9]*\.[0-9]*" "$prog" | head -n 1 | cut -f 2)
v=$(duckdb_of "$b") || no "could not tell which DuckDB this image's DBTrail links (read: \"$b\"), so DuckDB's spatial extension was not added." "$image"
for d in "$top"/v*; do
  [ -e "$d" ] || continue
  [ "${d##*/}" = "$v" ] && continue
  if rm -rf "${d:?}"; then
    echo "removed DuckDB's spatial extension ${d##*/}: this image's DBTrail links DuckDB $v"
  else
    echo "could not remove DuckDB's spatial extension ${d##*/}, which this image's DBTrail does not use (the words are above)"
  fi
done
key=$(printf '%s_%s' "$v" "$plat" | tr . _)
eval "want=\${SPATIAL_SHA_$key:-}"
# No SHA-256 for this version: nothing of it can be checked, so whatever is
# there for it goes.
if [ -z "$want" ]; then
  gonev=
  if [ -e "$top/$v" ] && rm -rf "${top:?}/${v:?}"; then
    gonev=" What was there for $v was removed, since it could not be checked."
  fi
  no "this image's DBTrail links DuckDB $v, and this chart has no SHA-256 of DuckDB's spatial extension for it, so it was not added. The chart of the release you run has it.$gonev"
fi
dir=$top/$v/$plat
file=$dir/spatial.duckdb_extension
for d in "$top/$v" "$dir"; do
  [ -d "$d" ] || { rm -f "${d:?}" && mkdir "$d"; } || {
    [ -w "${d%/*}" ] ||
      no "user 999, which this step runs as, cannot write in the folder ${d%/*} (the words are above), so DuckDB's spatial extension was not added." "Every start ends the same way until it can: on the state volume that is the folder dbtrail-duckdb; give it to user 999 (chown -R 999), then delete the pod."
    no "could not make the folder $d (the words are above), so DuckDB's spatial extension was not added." "$again"
  }
done
# A file whose SHA-256 cannot be computed is not known to be wrong: it is set
# aside under a name nothing loads, and is the first one checked at the next
# start.
aside=$file.unchecked
if [ ! -e "$file" ] && [ -f "$aside" ]; then mv -fT "$aside" "$file"; fi
if [ -f "$file" ]; then
  got=$(sum_of "$file")
  if ! is_sum "$got"; then
    mv -fT "$file" "$aside" ||
      no "could not compute the SHA-256 of the file in $dir, nor set that file aside (the words are above)."
    no "could not compute the SHA-256 of the file in $dir (the words are above), so it was set aside there as ${aside##*/}, a name nothing loads." "It is checked again each time this pod starts: delete the pod to try now."
  fi
  if [ "$got" = "$want" ]; then
    rm -f "$aside"
    ok "DuckDB $v's build for $plat is already in place, checked against its SHA-256; not downloaded again."
  fi
fi
# Only a file checked against its SHA-256 stays under the name that is loaded:
# another one goes now, so a download that fails below leaves nothing unchecked.
if [ -e "$file" ]; then
  rm -rf "${file:?}" || {
    kept="It is still there, and the web interface could load it."
    no "could not remove the file in $dir, which is not the build this chart has the SHA-256 of (the words are above)."
  }
  echo "removed the file in $dir, which is not the build this chart has the SHA-256 of"
fi
url=$base/$v/$plat/spatial.duckdb_extension.gz
gone() { rm -f "${gz:-}" "${flag:-}" "${tmp:-}"; no "$@"; }
gz=$(mktemp "$dir/.spatial.download.XXXXXX") && flag=$(mktemp "$dir/.spatial.flag.XXXXXX") ||
  gone "could not write in $dir (is the state volume full?), so DuckDB's spatial extension was not added." "$again"
# The exit code goes through a file: sh has no pipefail. head stops at max + 1
# bytes, so anything larger is caught below. In the background and waited for,
# so that a stop signal is heard during the download; the status is head's.
{ timeout "$limit" wget -nv --dns-timeout=5 --connect-timeout=5 --read-timeout=20 --tries=2 -O - "$url" || echo "$?" > "$flag"; } | head -c "$((max + 1))" > "$gz" &
wait "$!" ||
  gone "could not write the download to $dir (is the state volume full?), so DuckDB's spatial extension was not added." "$again"
size=$(wc -c < "$gz" | tr -d ' ')
case "$size" in ''|*[!0-9]*) gone "could not read back the download in $dir (the words are above), so DuckDB's spatial extension was not added." "$again" ;; esac
[ "$size" -le "$max" ] ||
  gone "the file at $url is larger than $((max / 1048576)) MB, which is not DuckDB's spatial extension, so it was not added."
case "$(cat "$flag")" in
  '') ;;
  124) gone "the download of $url was not done in $limit seconds, so DuckDB's spatial extension was not added." "$again" ;;
  8) gone "DuckDB's extension repository answered $url with an error (wget's words are above), so DuckDB's spatial extension was not added." "$again" ;;
  3) gone "could not write the download to $dir (is the state volume full?), so DuckDB's spatial extension was not added." "$again" ;;
  *) gone "could not download $url (wget's words are above; no way out of the cluster, or a connection cut short), so DuckDB's spatial extension was not added." "$again" ;;
esac
[ "$(head -c 2 "$gz" | od -An -tx1 | tr -d ' \n')" = 1f8b ] ||
  gone "the answer from $url is not a gzip file (a proxy's page, most likely), so DuckDB's spatial extension was not added." "$again"
tmp=$(mktemp "$dir/.spatial.duckdb_extension.XXXXXX") ||
  gone "could not write in $dir (is the state volume full?), so DuckDB's spatial extension was not added." "$again"
{ gzip -dc < "$gz" || echo bad > "$flag"; } | head -c "$((max + 1))" > "$tmp" ||
  gone "could not write DuckDB's spatial extension to $dir (is the state volume full?), so it was not added." "$again"
size=$(wc -c < "$tmp" | tr -d ' ')
case "$size" in ''|*[!0-9]*) gone "could not read back what was unpacked in $dir (the words are above), so DuckDB's spatial extension was not added." "$again" ;; esac
[ "$size" -le "$max" ] ||
  gone "$url unpacks to more than $((max / 1048576)) MB, which is not DuckDB's spatial extension, so it was not added."
[ ! -s "$flag" ] ||
  gone "$url is not a whole gzip file (cut short, or damaged), so DuckDB's spatial extension was not added." "$again"
got=$(sum_of "$tmp")
is_sum "$got" ||
  gone "could not compute the SHA-256 of what was unpacked in $dir (the words are above), so DuckDB's spatial extension was not added." "$again"
[ "$got" = "$want" ] ||
  gone "the file at $url is not the build of DuckDB's spatial extension this chart has the SHA-256 of (its SHA-256, unpacked, is $got; that one is $want), so it was not added. DuckDB may have published a new build for $v; the chart of a newer release may know it."
# From here a stop signal waits: the last line says what the folder holds.
trap '' TERM
chmod 0644 "$tmp" && mv -fT "$tmp" "$file" ||
  gone "could not move DuckDB's spatial extension into $dir (the words are above), so it was not added." "$again"
rm -f "$gz" "$flag" "$aside"
ok "DuckDB $v's build for $plat added, from $base, checked against its SHA-256."
