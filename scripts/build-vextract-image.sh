#!/usr/bin/env bash
# Builds the deployable Vextract image (binary + Poppler) from a minimal
# staged context and prints the image ID. Usage: build-vextract-image.sh [tag]
set -euo pipefail
repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
flatfoot_dir=$(cd "$repo_dir/.." && pwd)
image_name=${1:-localhost/vextract:local}
builder=${CONTAINER_BUILDER:-podman}
context_dir=$(mktemp -d)
trap 'rm -rf "$context_dir"' EXIT
mkdir -p "$context_dir/sact/crates" "$context_dir/sact/services/rust" "$context_dir/valle/crates"
cp "$repo_dir/Cargo.toml" "$repo_dir/Cargo.lock" "$context_dir/sact/"
rsync -a --exclude target "$repo_dir/crates/sact-runtime/" "$context_dir/sact/crates/sact-runtime/"
rsync -a --exclude target "$repo_dir/services/rust/vextract/" "$context_dir/sact/services/rust/vextract/"
rsync -a --exclude target "$flatfoot_dir/valle/crates/core/" "$context_dir/valle/crates/core/"
"$builder" build -f "$context_dir/sact/services/rust/vextract/Containerfile" -t "$image_name" "$context_dir"
