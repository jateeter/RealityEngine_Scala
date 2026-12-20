#!/usr/bin/env bash
# RealityEngine_Scala standalone validation runner (RealityEngine_Scala#261).
#
# Usage:
#   scripts/validate.sh [all|r0|r1]    default: all (= r0 + r1)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

run_r0() {
  echo "=== Scala R0: RE and PE sbt unit tests ==="
  sbt test
  (cd "$ROOT/perception-engine" && make test)
  echo "PASS: R0 complete"
}

run_r1() {
  echo "=== Scala R1: standalone regression corpus replay ==="
  local jar="${REALITY_ENGINE_JAR:-$ROOT/target/scala-2.13/reality-engine.jar}"
  if [ ! -f "$jar" ]; then
    sbt assembly
  fi
  python3 "$ROOT/scripts/r1-corpus-replay.py" --self-test
  python3 "$ROOT/scripts/r1-corpus-replay.py" --jar "$jar"
  echo "PASS: R1 complete"
}

case "${1:-all}" in
  r0) run_r0 ;;
  r1) run_r1 ;;
  all)
    run_r0
    run_r1
    ;;
  *)
    echo "Usage: $0 [all|r0|r1]" >&2
    exit 2
    ;;
esac
