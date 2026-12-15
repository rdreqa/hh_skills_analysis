#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
exec llama-server -m "${HW7_MODEL_PATH:-.runtime/models/qwen2.5-1.5b-instruct-q4_k_m.gguf}" \
  --alias "${HW7_MODEL:-qwen2.5-1.5b-instruct-q4_k_m}" --host 127.0.0.1 --port "${HW7_MODEL_PORT:-18087}" \
  --ctx-size 8192 --parallel 1 --n-gpu-layers 99 --no-warmup
