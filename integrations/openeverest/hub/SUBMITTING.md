# Listing the plugin in the OpenEverest hub

`extensions/plugins/plugin-dbtrail/` here is the entry for
[openeverest/hub](https://github.com/openeverest/hub), in the path it takes
there. The hub allows only `formula.yaml`, `README.md` and image files in an
entry's directory, which is why this file sits outside it.

The hub's pull request checks pull the chart from its registry, so the steps
below start after a DBTrail release has published it.

## 1. Publish the chart and the image

A `v*` tag of this repository runs
[`openeverest-plugin-publish.yml`](../../../.github/workflows/openeverest-plugin-publish.yml),
which pushes:

- the image `ghcr.io/dbtrail/openeverest-plugin:<X.Y.Z>` (amd64 and arm64),
- the chart `oci://ghcr.io/dbtrail/charts/plugin-dbtrail`, version `<X.Y.Z>`,

both signed with cosign. The first tag that contains the plugin is the one
after v0.172.0. For an existing tag, run the workflow by hand with that tag.
Pre-release tags (`v*-*`) publish nothing.

Submit to the hub only after a run where every job is green. The image is
signed before it gets its `<X.Y.Z>` tag, so a failed signature leaves no
`<X.Y.Z>` image. The chart is different: in OCI it must be pushed before it
can be signed, so if the `chart` job fails at the signature, version
`<X.Y.Z>` is already in the registry, unsigned. Re-run the failed jobs: the
`chart` job packages, pushes the same version again and signs what it
pushed.

Pushing the same chart version again replaces it on a plain OCI registry
(checked with `registry:2`: the push succeeds, and the version then reads
back at the new digest). This was not tried on ghcr.io, where nothing is
published before a release.

## 2. Make both packages public (once)

GitHub creates a package private on its first push. In the dbtrail
organization's packages, open `openeverest-plugin` and `charts/plugin-dbtrail`,
and under Package settings change the visibility to public. Until then the
hub's checks cannot read the chart and no one can pull the image.

## 3. Check the chart from outside

From a machine with no login to ghcr.io:

```bash
helm show chart oci://ghcr.io/dbtrail/charts/plugin-dbtrail --version <X.Y.Z>
```

It must print the chart, with `version: <X.Y.Z>` and `appVersion: <X.Y.Z>`.

## 4. Set the version in the entry

The entry names `0.180.0`, the first version that installs on OpenEverest
2.0.0: that release serves the `Plugin` kind at `v1` only, and earlier
charts write `v1alpha1`. Since `0.176.0` DBTrail's port answers
after Turn on DBTrail with no command run for it, and
the tab says which password the connection line asks for; `0.177.0` is the
first that
also works on OpenEverest 2.0.0-alpha.2. If the
published version is another one, change it in `formula.yaml`
(`spec.artifacts.chart.channels.stable.version`) and in every `--version`
line of `README.md`. It must be a version that exists in the registry: the
hub's `verify-charts` check runs `helm show chart` on it.

The charts at `0.175.0` and `0.176.0` work on OpenEverest 2.0.0-alpha.1
only: on 2.0.0-alpha.2 their tab cannot read a database. The release
after them, `0.177.0`, works on both.

The entry names no namespace: the hub's publishing guide asks for none in
the formula (`spec.install.helm.namespace`) or the README, since OpenEverest
runs in `openeverest-system` on a new 2.0.0 install and in `everest-system`
on one migrated from OpenEverest 1 and on 2.0.0-alpha.1 and 2.0.0-alpha.2. The README sets `OPENEVEREST_NAMESPACE` once and
its commands use it. `0.177.0` works in either namespace on 2.0.0-alpha.1
and 2.0.0-alpha.2, whose API Service is named `everest`.

## 5. Open the pull request

```bash
gh repo fork openeverest/hub --clone
cd hub
git checkout -b add-plugin-dbtrail
cp -R <this repository>/integrations/openeverest/hub/extensions/plugins/plugin-dbtrail extensions/plugins/
git add extensions/plugins/plugin-dbtrail
git commit -s -m "Add plugin-dbtrail"
git push -u origin add-plugin-dbtrail
gh pr create -R openeverest/hub --title "Add plugin-dbtrail" --body "Adds the DBTrail plugin. Chart: oci://ghcr.io/dbtrail/charts/plugin-dbtrail <X.Y.Z>. Source: https://github.com/dbtrail/dbtrail/tree/main/integrations/openeverest"
```

The hub's `validate` workflow checks the formula against
`schemas/formula-v1.json`, the directory layout and the icon, and builds the
index against the registry (it fails when the version is not SemVer).
`verify-charts` checks that the chart exists at that version. A hub
maintainer then reviews the metadata and merges.

## Later releases

A new release only needs a pull request to the hub that changes
`spec.artifacts.chart.channels.stable.version`. The hub lists the older
published versions of the chart on its own.
