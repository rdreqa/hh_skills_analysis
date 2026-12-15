#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
"${HW7_PYTHON:-python3.12}" -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pip check
mkdir -p .runtime/models
model=.runtime/models/qwen2.5-1.5b-instruct-q4_k_m.gguf
if [[ ! -f "$model" ]]; then
  curl -4 -fLsS --retry 2 -o "$model.part" \
    https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct-GGUF/resolve/91cad51170dc346986eccefdc2dd33a9da36ead9/qwen2.5-1.5b-instruct-q4_k_m.gguf
  mv "$model.part" "$model"
fi
shasum -a 256 -c <<CHECKSUM
6a1a2eb6d15622bf3c96857206351ba97e1af16c30d7a74ee38970e434e9407e  $model
CHECKSUM
