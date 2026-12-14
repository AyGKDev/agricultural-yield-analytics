#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ $# -gt 1 ]]; then
    echo "Usage: bash tests/smoke.sh [new-run-directory]" >&2
    exit 2
fi
if [[ $# -eq 1 ]]; then
    mkdir -p "$(dirname "$1")"
    mkdir "$1"
    work=$(cd "$1" && pwd)
else
    work=$(mktemp -d "${TMPDIR:-/tmp}/agri-smoke.XXXXXXXX")
fi
export SPARK_LOCAL_IP=${SPARK_LOCAL_IP:-127.0.0.1}
export PYSPARK_PYTHON=${PYSPARK_PYTHON:-$(command -v python)}
echo "Smoke outputs: $work"

python demo/generate.py --output "$work/data" --rows 400 --events 44 --batch-size 11
python demo/generate.py --output "$work/replay" --rows 400 --events 44 --batch-size 11
diff -qr "$work/data" "$work/replay"

spark_args=(--master 'local[2]' --driver-memory 768m --conf spark.ui.enabled=false)
spark-submit "${spark_args[@]}" spark/batch.py \
    --input "$work/data/observations.csv" --output "$work/batch"
spark-submit "${spark_args[@]}" spark/streaming.py \
    --input "$work/data/events" --output "$work/stream" | tee "$work/stream.log"
AGRI_DATA_DIR="$work/data" spark-shell "${spark_args[@]}" -i spark/graphx.scala \
    </dev/null | tee "$work/graphx.log"

python tests/verify_outputs.py "$work"
