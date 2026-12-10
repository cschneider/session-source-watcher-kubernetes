#!/usr/bin/env bash
# Publish ssw-release.json for a GitHub release on the release branch, which Session Source
# Watcher's `ssw plugin sync` reads. Run after the GitHub release and its asset exist.
# Usage: scripts/publish-ssw-release.sh v1.2.3
set -euo pipefail

tag="${1:?usage: scripts/publish-ssw-release.sh <tag>}"
root_dir="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root_dir"

# Repository layout.
manifest_path="${SSW_MANIFEST_PATH:-plugin.json}"
asset_pattern="${SSW_ASSET_PATTERN:-*.tgz}"
archive_root="${SSW_ARCHIVE_ROOT:-package}"
branch="${SSW_RELEASE_BRANCH:-release}"

git fetch --quiet origin "refs/tags/$tag:refs/tags/$tag"
read -r name version < <(git show "$tag:$manifest_path" | node -e 'const m=JSON.parse(require("fs").readFileSync(0,"utf8"));console.log(m.name,m.version)')
[ "v$version" = "$tag" ] || { echo "Tag $tag does not match $manifest_path version $version" >&2; exit 1; }

work="$(mktemp -d)"
trap 'git worktree remove --force "$work/branch" >/dev/null 2>&1 || true; rm -rf "$work"' EXIT
gh release download "$tag" --pattern "$asset_pattern" --dir "$work/asset"
assets=("$work"/asset/*)
[ "${#assets[@]}" -eq 1 ] || { echo "Expected one asset matching $asset_pattern in $tag" >&2; exit 1; }
asset="$(basename "${assets[0]}")"
sha256="$(shasum -a 256 "${assets[0]}" | cut -d' ' -f1)"
tar -tzf "${assets[0]}" | grep -qx "$archive_root/plugin.json" || { echo "$asset has no $archive_root/plugin.json" >&2; exit 1; }

git worktree add --quiet --detach "$work/branch" "$tag"
NAME="$name" VERSION="$version" TAG="$tag" ASSET="$asset" ROOT="$archive_root" SHA="$sha256" node -e '
const e = process.env, release = { name: e.NAME, version: e.VERSION, tag: e.TAG, asset: e.ASSET };
if (e.ROOT !== "package") release.root = e.ROOT;
release.sha256 = e.SHA;
process.stdout.write(JSON.stringify(release, null, 2) + "\n");' > "$work/branch/ssw-release.json"
git -C "$work/branch" add ssw-release.json
git -C "$work/branch" commit --quiet -m "release: publish $tag for ssw plugin sync"
expected="$(git ls-remote --heads origin "$branch" | cut -f1)"
git -C "$work/branch" push --quiet ${expected:+--force-with-lease=$branch:$expected} origin HEAD:refs/heads/$branch
echo "Published $name $version ($asset, $sha256) on origin/$branch."
