#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -z "${JAVA_HOME:-}" ]]; then
    if [[ -x "$PWD/.runtime/java/Contents/Home/bin/java" ]]; then
        export JAVA_HOME="$PWD/.runtime/java/Contents/Home"
    else
        export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
    fi
fi
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export PYTHONUNBUFFERED=1
mkdir -p logs .runtime/spark
log="logs/run-$(date -u +%Y%m%dT%H%M%SZ).log"
.venv/bin/python -m src.pipeline "$@" 2>&1 | tee "$log"
