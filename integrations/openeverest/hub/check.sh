#!/usr/bin/env bash
# Checks that the names the release publishes and the hub entry points at
# agree everywhere they are written, and that the entry's directory is what
# the hub accepts:
#   - the image: the workflow's IMAGE, package.sh, values.yaml;
#   - the chart's name: Chart.yaml's, the entry's directory, the formula's
#     metadata.name and its spec.install.helm.releaseName;
#   - the chart: the workflow's CHART_REPO plus Chart.yaml's name, the
#     formula's chart ref, every oci:// reference of the entry's README, of
#     the plugin's README and of hub/SUBMITTING.md;
#   - the version: the formula's, and every --version of the entry's README;
#   - the entry's directory holds only formula.yaml, README.md and images,
#     and the formula's icon is one of them.
# Usage: hub/check.sh [repository-root]. Needs yq (mikefarah, v4).
set -euo pipefail

root="${1:-$(cd "$(dirname "$0")/../../.." && pwd)}"
wf="$root/.github/workflows/openeverest-plugin-publish.yml"
oe="$root/integrations/openeverest"
plugins="$oe/hub/extensions/plugins"
bad=0
fail() { echo "check: $*" >&2; bad=1; }

# The entry: the one directory under hub/extensions/plugins/.
entries=()
for d in "$plugins"/*/; do [ -d "$d" ] && entries+=("${d%/}"); done
if [ "${#entries[@]}" != 1 ]; then
  echo "check: expected one entry directory in $plugins, found ${#entries[@]}" >&2
  exit 1
fi
entry=${entries[0]}

# The image.
image=$(yq '.env.IMAGE' "$wf")
if [ -z "$image" ] || [ "$image" = null ]; then fail "the workflow sets no IMAGE"; fi
pkg_image=$(sed -nE 's/^image=(.*)$/\1/p' "$oe/chart/package.sh")
values_image=$(yq '.image.repository' "$oe/chart/plugin-dbtrail/values.yaml")
[ "$pkg_image" = "$image" ] || fail "package.sh checks image \"$pkg_image\", the workflow pushes \"$image\""
[ "$values_image" = "$image" ] || fail "values.yaml installs \"$values_image\", the workflow pushes \"$image\""

# The chart's name.
name=$(yq '.name' "$oe/chart/plugin-dbtrail/Chart.yaml")
[ "$(basename "$entry")" = "$name" ] || fail "the entry's directory is \"$(basename "$entry")\", the chart is \"$name\""
meta_name=$(yq '.metadata.name' "$entry/formula.yaml")
[ "$meta_name" = "$name" ] || fail "formula.yaml's metadata.name is \"$meta_name\", the chart is \"$name\""
release=$(yq '.spec.install.helm.releaseName' "$entry/formula.yaml")
[ "$release" = "$name" ] || fail "formula.yaml's releaseName is \"$release\", the chart is \"$name\""

# The chart.
chart="$(yq '.env.CHART_REPO' "$wf")/$name"
formula_ref=$(yq '.spec.artifacts.chart.channels.stable.ref' "$entry/formula.yaml")
[ "$formula_ref" = "$chart" ] || fail "formula.yaml points at \"$formula_ref\", the workflow pushes \"$chart\""
for doc in "$entry/README.md" "$oe/README.md" "$oe/hub/SUBMITTING.md"; do
  rel=${doc#"$root"/}
  # grep exits 1 when nothing matches; the check below reports that.
  refs=$(grep -oE 'oci://[^ `"]+' "$doc" | sort -u || true)
  if [ -z "$refs" ]; then
    fail "$rel names no oci:// chart"
    continue
  fi
  while IFS= read -r r; do
    [ "$r" = "$chart" ] || fail "$rel names \"$r\", the workflow pushes \"$chart\""
  done <<<"$refs"
done

# The version.
version=$(yq '.spec.artifacts.chart.channels.stable.version' "$entry/formula.yaml")
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "formula.yaml's version \"$version\" is not X.Y.Z"
n=0
while IFS= read -r v; do
  n=$((n + 1))
  [ "$v" = "$version" ] || fail "the entry's README installs --version $v, formula.yaml says $version"
done < <(sed -nE 's/.*--version ([^ ]+).*/\1/p' "$entry/README.md")
[ "$n" -ge 1 ] || fail "the entry's README has no --version line"

# The directory.
icon=$(yq '.metadata.icon' "$entry/formula.yaml")
icon=${icon#./}
[ -f "$entry/$icon" ] || fail "formula.yaml's icon \"$icon\" is not in the entry's directory"
for f in "$entry"/* "$entry"/.[!.]*; do
  [ -e "$f" ] || continue
  b=$(basename "$f")
  case "$b" in
    formula.yaml | README.md) ;;
    *.svg | *.png | *.jpg | *.jpeg | *.webp | *.gif) [ -f "$f" ] || fail "$b in the entry is not a file" ;;
    *) fail "$b is in the entry's directory; the hub allows only formula.yaml, README.md and images" ;;
  esac
done

[ "$bad" = 0 ] && echo "check: image $image, chart $chart $version, entry OK"
exit "$bad"
