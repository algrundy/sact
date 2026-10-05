#!/usr/bin/env bash
set -euo pipefail
repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
model_dir="$repo_dir/models/distilbert-ner/v1"
revision=dfa2838a127384aabb82ed7719e16dab84c42a2a
base="https://huggingface.co/dslim/distilbert-NER/resolve/$revision/onnx"
mkdir -p "$model_dir"
for asset in model.onnx tokenizer.json config.json; do
  if [[ ! -f "$model_dir/$asset" ]]; then
    curl --fail --location --retry 3 --silent --show-error "$base/$asset" --output "$model_dir/$asset.part"
    mv "$model_dir/$asset.part" "$model_dir/$asset"
  fi
done
(
  cd "$model_dir"
  printf '%s\n' \
    '4440f9fc64cd28ac75d83a38d89716f25947799640cd0e5f1f9f6e57b9c14160  model.onnx' \
    'cb26b43c98e8266ae3e99c2a583cf8315d73b33a17e6b20b4df7ff1f22392d34  tokenizer.json' \
    '8f9f01d47f61087197f9fa85185d4a7a6248333c15af1b221aa5e8b9b76462b5  config.json' | sha256sum --check --status
)
printf 'Model assets verified at %s\n' "$model_dir"
