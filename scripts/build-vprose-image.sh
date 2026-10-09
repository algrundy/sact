#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
builder="${CONTAINER_BUILDER:-podman}"
"$builder" build -f services/python/vprose/Dockerfile -t localhost/vprose:local .
