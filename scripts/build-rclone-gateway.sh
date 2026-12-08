#!/usr/bin/env bash
# Build the Drive/S3 gateway without installing it or changing the running service.
set -euo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo_dir=$(cd -- "$script_dir/.." && pwd)
output=${1:-"$PWD/rclone-drive-s3-candidate"}
case "$output" in /*) ;; *) output="$PWD/$output" ;; esac
build_dir=$(mktemp -d "${TMPDIR:-/tmp}/simultafs-rclone-build.XXXXXXXX")
trap 'rm -rf -- "$build_dir"' EXIT
base=e982ff36668f5130d94b4f70409babb3d964df42
git clone --quiet --depth 1 --branch v1.76.0 https://github.com/rclone/rclone.git "$build_dir/src"
if [[ $(git -C "$build_dir/src" rev-parse HEAD) != "$base" ]]; then
  echo 'Unexpected rclone source revision; refusing to build.' >&2
  exit 1
fi
git -C "$build_dir/src" apply --check "$repo_dir/patches/rclone-v1.76.0-writeback.patch"
git -C "$build_dir/src" apply "$repo_dir/patches/rclone-v1.76.0-writeback.patch"
git -C "$build_dir/src" apply --check "$repo_dir/patches/rclone-v1.76.0-max-dirty-age.patch"
git -C "$build_dir/src" apply "$repo_dir/patches/rclone-v1.76.0-max-dirty-age.patch"
cp -- "$script_dir/rclone-gateway/main.go" "$build_dir/src/simultafs-gateway-main.go"
mkdir -p -- "$(dirname -- "$output")"
(
  cd -- "$build_dir/src"
  go build -p 2 -trimpath \
    -ldflags '-X github.com/rclone/rclone/fs.Version=v1.76.0-simultafs-writeback-max-age' \
    -o "$build_dir/gateway" ./simultafs-gateway-main.go
)
install -m 0755 -- "$build_dir/gateway" "$output"
"$output" version
