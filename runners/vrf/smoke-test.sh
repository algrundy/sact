#!/usr/bin/env bash
set -euo pipefail
if [[ $# -ne 4 ]]; then
    echo "Usage: $0 CONFIG BINDING REQUEST NEW_OUTPUT_DIRECTORY" >&2
    exit 2
fi
sact_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
cargo run --locked --manifest-path "$sact_root/Cargo.toml" -p vrf -- capture --config "$1" --binding "$2" --request "$3" --output "$4"
