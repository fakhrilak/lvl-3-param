#!/bin/bash
set -euo pipefail

PY_SRC="hello_world_spark.py"
ARG1="${1:-}"
ARG2="${2:-}"
ARG3="${3:-}"


export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"

spark3-submit hello_world_spark.py "$ARG1" "$ARG2" "$ARG3"