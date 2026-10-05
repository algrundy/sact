#!/usr/bin/env bash
set -euo pipefail
repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
flatfoot_dir=$(cd "$repo_dir/.." && pwd)
image_name=${1:-localhost/vner:local}
builder=${CONTAINER_BUILDER:-podman}
"$repo_dir/scripts/fetch-vner-model.sh"
context_dir=$(mktemp -d)
trap 'rm -rf "$context_dir"' EXIT
mkdir -p "$context_dir/sact/crates" "$context_dir/sact/services/rust" "$context_dir/sact/models/distilbert-ner" "$context_dir/valle/crates"
cp "$repo_dir/Cargo.toml" "$repo_dir/Cargo.lock" "$context_dir/sact/"
rsync -a "$repo_dir/crates/sact-runtime/" "$context_dir/sact/crates/sact-runtime/"
rsync -a "$repo_dir/services/rust/vner/" "$context_dir/sact/services/rust/vner/"
rsync -a "$repo_dir/models/distilbert-ner/v1/" "$context_dir/sact/models/distilbert-ner/v1/"
rsync -a "$flatfoot_dir/valle/crates/core/" "$context_dir/valle/crates/core/"
"$builder" build -f "$context_dir/sact/services/rust/vner/Containerfile" -t "$image_name" "$context_dir"
