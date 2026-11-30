#!/usr/bin/env bash
# End-to-end test of real processes: starts a three-node cluster on
# localhost and checks that
#   * writes and reads work through any replica;
#   * the cluster keeps serving with any one node killed (SIGKILL);
#   * a killed node catches up when it comes back;
#   * everything survives killing and restarting all three (it is on disk).
#
#   test/e2e/cluster_test.sh BUILD_DIR
set -euo pipefail
BIN=$(cd "$1" && pwd)
WORK=$(mktemp -d)
BASE=${RAFTKV_E2E_PORT:-17100}
CLUSTER="1=127.0.0.1:$((BASE + 1)),2=127.0.0.1:$((BASE + 2)),3=127.0.0.1:$((BASE + 3))"
declare -A PID

start() {
  "$BIN/raftkv_server" --id "$1" --cluster "$CLUSTER" --data "$WORK/$1" --tick-ms 20 >>"$WORK/$1.log" 2>&1 &
  PID[$1]=$!
}
kill9() {
  kill -9 "${PID[$1]}"
  wait "${PID[$1]}" 2>/dev/null || true
  echo "killed node $1"
}
cli() { "$BIN/raftkv_cli" --cluster "$CLUSTER" --timeout-ms 15000 "$@"; }
dump() { for f in "$WORK"/*.log; do echo "== $f"; tail -20 "$f"; done; }
expect() {
  local want=$1
  shift
  local got
  got=$(cli "$@") || { echo "FAIL: $* got no answer"; dump; exit 1; }
  if [ "$got" != "$want" ]; then
    echo "FAIL: $* -> '$got', want '$want'"
    dump
    exit 1
  fi
  echo "ok: $* -> $got"
}
cleanup() {
  for p in "${PID[@]}"; do
    kill -9 "$p" 2>/dev/null || true
    wait "$p" 2>/dev/null || true
  done
  rm -rf "$WORK"
}
trap cleanup EXIT

start 1; start 2; start 3

expect OK put greeting hello
expect OK append greeting ", world"
expect "hello, world" get greeting
expect "" get missing

kill9 1
expect OK put after-1 one
expect "hello, world" get greeting
start 1

kill9 2
expect OK put after-2 two
expect one get after-1
start 2

kill9 3
expect OK append greeting "!"
expect two get after-2
start 3

# Let node 3 catch up, then lose everything in memory at once.
expect "hello, world!" get greeting
sleep 1
kill9 1; kill9 2; kill9 3
start 1; start 2; start 3
expect "hello, world!" get greeting
expect one get after-1
expect two get after-2

# Two of three nodes are enough to make progress.
kill9 2
expect OK put last ok
expect ok get last
echo "e2e: all checks passed"
