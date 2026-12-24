#!/usr/bin/env bash
# Runs shm_bench (throughput / mpmc / pingpong) over several message sizes and
# writes a Markdown report under benchmarks/results/.
#
# Usage:
#   cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
#   cmake --build build -j
#   ./benchmarks/run_benchmarks.sh
#
# Environment overrides:
#   SIZE_LIST="64 256 1024 4096"  THROUGHPUT_COUNT=500000
#   MPMC_SIZE=256                 MPMC_COUNT=50000
#   MPMC_SHAPES="1x1 2x2 4x4 2x4"
#   PINGPONG_SIZE=64              PINGPONG_COUNT=100000

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-$ROOT_DIR/build}"
BENCH="$BUILD_DIR/shm_bench"

SIZE_LIST="${SIZE_LIST:-64 256 1024 4096}"
THROUGHPUT_COUNT="${THROUGHPUT_COUNT:-500000}"
MPMC_SIZE="${MPMC_SIZE:-256}"
MPMC_COUNT="${MPMC_COUNT:-50000}"
MPMC_SHAPES="${MPMC_SHAPES:-1x1 2x2 4x4 2x4}"
PINGPONG_SIZE="${PINGPONG_SIZE:-64}"
PINGPONG_COUNT="${PINGPONG_COUNT:-100000}"

if [[ ! -x "$BENCH" ]]; then
  echo "shm_bench not found in $BUILD_DIR" >&2
  echo "Build first:  cmake -S \"$ROOT_DIR\" -B \"$BUILD_DIR\" -DCMAKE_BUILD_TYPE=Release && cmake --build \"$BUILD_DIR\" -j" >&2
  exit 1
fi

OUT_DIR="$SCRIPT_DIR/results"
mkdir -p "$OUT_DIR"
OUT_FILE="$OUT_DIR/$(date +%Y%m%d-%H%M%S).md"
case_log="$OUT_DIR/cases.log"
: >"$case_log"

{
  echo "# SharedMemoryChannel benchmark report"
  echo
  echo "- date: $(date -Iseconds 2>/dev/null || date)"
  echo "- kernel: $(uname -srm)"
  echo "- cpu: $(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- | sed 's/^ *//' || echo unknown)"
  echo "- sizes: ${SIZE_LIST} B"
  echo "- throughput count: ${THROUGHPUT_COUNT} msgs (SPSC, fork)"
  echo "- mpmc: size=${MPMC_SIZE} B count=${MPMC_COUNT}/producer shapes=\"${MPMC_SHAPES}\" (PxC, fork)"
  echo "- pingpong: size=${PINGPONG_SIZE} B count=${PINGPONG_COUNT} (SPSC, fork round-trip)"
  echo
  echo "## Summary"
  echo
  echo "| workload | config | result |"
  echo "|----------|--------|--------|"
} >"$OUT_FILE"

# Runs one benchmark invocation, appends the full output in a fenced block and
# records a one-line summary for the summary table.
run_case() {
  local title="$1"
  shift
  local out
  if ! out="$("$BENCH" "$@" 2>&1)"; then
    printf '%s\n' "$out" >&2
    echo "| ${title} | ${*:-} | FAILED |" >>"$OUT_FILE"
    return 0
  fi
  {
    echo "### ${title}"
    echo
    echo '```text'
    printf '%s\n' "$out"
    echo '```'
    echo
  } >>"$OUT_FILE"

  local line
  line="$(printf '%s\n' "$out" | grep -m1 '^throughput:' || true)"
  if [[ -z "$line" ]]; then
    line="$(printf '%s\n' "$out" | grep -m1 '^completed=' || true)"
  fi
  if [[ -z "$line" ]]; then
    line="$(printf '%s\n' "$out" | grep -m1 -E '^(sent=|received=)' || true)"
  fi
  echo "| ${title} | ${line:-n/a} | ok |" >>"$OUT_FILE"
  printf '[%s] %s\n' "$title" "${line:-done}"
}

echo "## throughput (SPSC, lock-free ring)" >>"$OUT_FILE"
echo >>"$OUT_FILE"
for size in $SIZE_LIST; do
  run_case "throughput size=${size}B" throughput --size "$size" --count "$THROUGHPUT_COUNT"
done
echo >>"$OUT_FILE"

echo "## mpmc (robust process-shared mutex)" >>"$OUT_FILE"
echo >>"$OUT_FILE"
for shape in $MPMC_SHAPES; do
  producers="${shape%x*}"
  consumers="${shape#*x}"
  run_case "mpmc size=${MPMC_SIZE}B producers=${producers} consumers=${consumers}" \
    mpmc --size "$MPMC_SIZE" --count "$MPMC_COUNT" \
    --producers "$producers" --consumers "$consumers"
done
echo >>"$OUT_FILE"

echo "## pingpong (SPSC, two channels, round-trip)" >>"$OUT_FILE"
echo >>"$OUT_FILE"
run_case "pingpong size=${PINGPONG_SIZE}B" \
  pingpong --size "$PINGPONG_SIZE" --count "$PINGPONG_COUNT"

echo "Report written to: $OUT_FILE"
