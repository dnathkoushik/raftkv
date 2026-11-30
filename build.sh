#!/usr/bin/env bash
# Local build without CMake, one compiler call per binary. CI uses CMake;
# this is for machines that don't have it.
#
#   GTEST_INC=.../googletest/include GTEST_LIB=dir/with/libgtest.a ./build.sh [extra flags]
set -euo pipefail
cd "$(dirname "$0")"
: "${GTEST_INC:?set GTEST_INC to googletest/include}"
: "${GTEST_LIB:?set GTEST_LIB to the directory with libgtest.a}"
CXX=${CXX:-g++}
OUT=${OUT:-build-local}
mkdir -p "$OUT"
FLAGS=(-std=c++20 -O2 -g -Wall -Wextra -Wpedantic -Werror -Isrc "$@")
mapfile -t SRCS < <(find src -name '*.cpp' | sort)
TESTS=(test/*_test.cpp)
"$CXX" "${FLAGS[@]}" -I"$GTEST_INC" "${SRCS[@]}" "${TESTS[@]}" -L"$GTEST_LIB" -lgtest_main -lgtest -pthread -o "$OUT/raftkv_tests"
for tool in tools/*.cpp; do
  [ -e "$tool" ] || continue
  "$CXX" "${FLAGS[@]}" "${SRCS[@]}" "$tool" -o "$OUT/$(basename "$tool" .cpp)"
done
echo "built in $OUT/"
