#!/usr/bin/env bash
# Builds course-assets-v1 from public sources and runs every release check.
# Needs: Python 3.11+, internet access to scedc-pds.s3.us-west-2.amazonaws.com,
# service.scedc.caltech.edu and services2.arcgis.com. Java 17+ optional (Java helper check).
# Usage: bash build/run_all.sh            (from the package root; ~1-2 h, mostly downloads)
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$(pwd)
LOG="$ROOT/build/logs"; mkdir -p "$LOG"
step() { echo; echo "=== $1  ($(date -u +%H:%M:%S) UTC)"; }

step "python env"
PY=${PYTHON:-}
if [ -z "$PY" ]; then
  for c in python3.13 python3.12 python3.11 python3 "$HOME/anaconda3/bin/python3" "$HOME/.pyenv/shims/python3"; do
    if command -v "$c" >/dev/null 2>&1 && "$c" -c 'import sys; sys.exit(sys.version_info < (3, 11))' 2>/dev/null; then PY=$c; break; fi
  done
fi
[ -n "$PY" ] || { echo "Python 3.11+ not found; set PYTHON=/path/to/python3.11"; exit 1; }
echo "using $PY ($($PY --version))"
[ -d .venv ] || $PY -m venv .venv
. .venv/bin/activate
pip -q install --upgrade pip
pip -q install "obspy>=1.4" requests fastavro pyarrow pytest confluent-kafka numpy scipy

step "1/8 static files (regions, cities, faults)";      python build/build_static.py          2>&1 | tee "$LOG/static.log"
step "2/8 catalog feed (2000-2020)";                    python build/build_catalog_feed.py    2>&1 | tee "$LOG/catalog.log"
step "3/8 phase picks 4-17 July 2019";                  python build/build_phases.py          2>&1 | tee "$LOG/phases.log"
step "4/8 ordering + catalog fixtures (real data)";     python build/build_fixtures.py        2>&1 | tee "$LOG/fixtures.log"
step "5/8 test vectors + contract";                     python build/make_test_vectors.py && python contract/make_contract.py
step "6/8 training windows 2010-2018 (long)";           python build/build_training_windows.py 2>&1 | tee "$LOG/training.log"

step "7/8 checks"
python -m pytest -q seismohelpers/python/tests 2>&1 | tee "$LOG/pytest.log"
if command -v javac >/dev/null; then
  mkdir -p build/java-out
  javac -d build/java-out seismohelpers/java/src/edu/hpdp/seismo/*.java
  java -cp build/java-out edu.hpdp.seismo.VectorTest test_vectors fixtures 2>&1 | tee "$LOG/java.log"
else echo "javac not found: Java helper check skipped" | tee "$LOG/java.log"; fi
python scorer/test_scorer.py > "$LOG/scorer_selftest.log" && tail -1 "$LOG/scorer_selftest.log"
if [ -d instructor ]; then
  python instructor/check_fixtures.py 2>&1 | tee "$LOG/check_fixtures.log"
  # Real Dev-tier UC1 reference run: 5 stations, 2019-07-06 00:00-12:00 (M7.1 at 03:19:53), producer -> file -> reference -> scorer
  python producers/waveform_producer.py --stations dev --start 2019-07-06T00:00:00Z --end 2019-07-06T12:00:00Z \
      --out build/dev_chunks.jsonl --log "$LOG/replay_log.jsonl"
  rm -rf build/ref_export
  python instructor/uc1_reference.py --file build/dev_chunks.jsonl --export build/ref_export --run-id ref-dev-187 | tee "$LOG/uc1_reference.log"
  python scorer/scorer.py --export build/ref_export --assets data --run-id ref-dev-187 --uc 1 \
      --start 2019-07-06T00:00:00Z --end 2019-07-06T12:00:00Z | tee "$LOG/uc1_score.json"
  python instructor/verify_release.py 2>&1 | tee "$LOG/verify_release.log" || true
  if command -v docker >/dev/null && docker info >/dev/null 2>&1; then
    bash instructor/infra_smoke.sh 2>&1 | tee "$LOG/infra_smoke.log" || echo "INFRA SMOKE FAILED (see log)"
  else echo "docker not running: infrastructure smoke test skipped" | tee "$LOG/infra_smoke.log"; fi
fi

step "8/8 package"
rm -f build/dev_chunks.jsonl
OUT=dist/course-assets-v1; rm -rf dist; mkdir -p "$OUT"
cp -R README.md data fixtures test_vectors contract scorer seismohelpers producers docker "$OUT"/
mkdir -p "$OUT/build"; cp build/*.py build/run_all.sh "$OUT/build/"
find "$OUT" -name __pycache__ -prune -exec rm -rf {} + ; find "$OUT" -name '.pytest_cache' -prune -exec rm -rf {} +
( cd "$OUT" && find . -type f ! -name SHA256SUMS | LC_ALL=C sort | xargs shasum -a 256 > SHA256SUMS )
( cd dist && zip -qr course-assets-v1.zip course-assets-v1 && shasum -a 256 course-assets-v1.zip | tee course-assets-v1.zip.sha256 )
du -sh dist/course-assets-v1.zip
echo "DONE"
