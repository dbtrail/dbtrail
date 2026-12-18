#!/usr/bin/env bash
# Tests hub/check.sh: on a copy of the files it reads, each case breaks one
# thing, and the check must exit 1 and say what. The unbroken copy passes.
# Needs yq (mikefarah, v4).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../../.." && pwd)"
bad=0
fail() { echo "FAIL: $*" >&2; bad=1; }
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

files=(
  .github/workflows/openeverest-plugin-publish.yml
  integrations/openeverest/README.md
  integrations/openeverest/chart/package.sh
  integrations/openeverest/chart/plugin-dbtrail/Chart.yaml
  integrations/openeverest/chart/plugin-dbtrail/values.yaml
  integrations/openeverest/hub/SUBMITTING.md
  integrations/openeverest/hub/extensions/plugins/plugin-dbtrail/formula.yaml
  integrations/openeverest/hub/extensions/plugins/plugin-dbtrail/README.md
  integrations/openeverest/hub/extensions/plugins/plugin-dbtrail/dbtrail-icon.svg
)
# fresh: a new copy of the files in a directory of its own; prints its root.
# (It runs in $(...), so it cannot keep a counter: mktemp names the copy.)
fresh() {
  local r f
  r=$(mktemp -d "$tmp/case.XXXXXX")
  for f in "${files[@]}"; do
    mkdir -p "$r/$(dirname "$f")"
    cp "$repo/$f" "$r/$f"
  done
  echo "$r"
}
E=integrations/openeverest/hub/extensions/plugins/plugin-dbtrail
OE=integrations/openeverest

# refused <case> <words> <root>
refused() {
  local out
  if out=$(bash "$here/check.sh" "$3" 2>&1); then
    fail "$1: the check passed"
  elif ! grep -qF -- "$2" <<<"$out"; then
    fail "$1: the check failed without saying \"$2\": $out"
  fi
}

r=$(fresh)
if ! out=$(bash "$here/check.sh" "$r" 2>&1); then fail "the unbroken copy fails: $out"; fi

r=$(fresh); yq -i '.env.IMAGE = "ghcr.io/dbtrail/other"' "$r/.github/workflows/openeverest-plugin-publish.yml"
refused "workflow IMAGE" 'package.sh checks image "ghcr.io/dbtrail/openeverest-plugin", the workflow pushes "ghcr.io/dbtrail/other"' "$r"

r=$(fresh); yq -i '.spec.artifacts.chart.channels.stable.ref = "oci://ghcr.io/dbtrail/plugin-dbtrail"' "$r/$E/formula.yaml"
refused "formula ref" 'formula.yaml points at "oci://ghcr.io/dbtrail/plugin-dbtrail"' "$r"

r=$(fresh); sed -i '0,/--version [0-9.]*/s//--version 0.17.0/' "$r/$E/README.md"
refused "README --version" "the entry's README installs --version 0.17.0" "$r"

r=$(fresh); sed -i '/--version/d' "$r/$E/README.md"
refused "README without --version" "the entry's README has no --version line" "$r"

r=$(fresh); sed -i 's#oci://#https://#g' "$r/$E/README.md"
refused "README without oci://" "$E/README.md names no oci:// chart" "$r"

r=$(fresh); sed -i 's#oci://ghcr.io/dbtrail/charts/plugin-dbtrail#oci://ghcr.io/dbtrail/charts/plugin-dbtrai#' "$r/$OE/README.md"
refused "plugin README oci://" "$OE/README.md names \"oci://ghcr.io/dbtrail/charts/plugin-dbtrai\"" "$r"

r=$(fresh); sed -i '0,/oci:\/\/ghcr.io\/dbtrail\/charts\/plugin-dbtrail/s##oci://ghcr.io/other/charts/plugin-dbtrail#' "$r/$OE/hub/SUBMITTING.md"
refused "SUBMITTING oci://" "$OE/hub/SUBMITTING.md names \"oci://ghcr.io/other/charts/plugin-dbtrail\"" "$r"

r=$(fresh); echo notes >"$r/$E/notes.txt"
refused "extra file" "notes.txt is in the entry's directory" "$r"

r=$(fresh); rm "$r/$E/dbtrail-icon.svg"
refused "missing icon" "formula.yaml's icon \"dbtrail-icon.svg\" is not in the entry's directory" "$r"

r=$(fresh); yq -i '.metadata.name = "dbtrail"' "$r/$E/formula.yaml"
refused "metadata.name" "formula.yaml's metadata.name is \"dbtrail\", the chart is \"plugin-dbtrail\"" "$r"

r=$(fresh); yq -i '.spec.install.helm.releaseName = "dbtrail"' "$r/$E/formula.yaml"
refused "releaseName" "formula.yaml's releaseName is \"dbtrail\", the chart is \"plugin-dbtrail\"" "$r"

r=$(fresh); mv "$r/$E" "$r/$(dirname "$E")/dbtrail"
refused "entry directory name" "the entry's directory is \"dbtrail\", the chart is \"plugin-dbtrail\"" "$r"

r=$(fresh); mkdir -p "$r/$(dirname "$E")/second"
refused "two entries" "expected one entry directory" "$r"

[ "$bad" = 0 ] && echo "check_test OK"
exit "$bad"
