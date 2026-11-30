#!/usr/bin/env python3
"""Checks that the tests catch known Raft and key-value bugs.

Each mutant below is a real mistake, most of them well known from the Raft
paper or from course implementations. For each one the script copies the
source tree, applies the change, and then:

  * runs raftkv_sim over a range of seeds in three configurations (default;
    one entry per AppendEntries, which splits batches that otherwise hide some
    bugs; and that plus crashes right after a node changes term, vote, role or
    commit index) and reports how many seeds fail;
  * if --gtest-inc and --gtest-lib are given, also builds and runs the unit
    tests and reports which ones fail.

The script exits non-zero if a mutant is caught by neither, or no longer
applies to the source.

    test/mutation/run_mutants.py [--seeds 1-1000] [--cxx g++] [--only NAME]
                                 [--gtest-inc DIR --gtest-lib DIR]
"""

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# (name, file, original text, replacement, what goes wrong)
MUTANTS = [
    ("figure8-commit-old-term",
     "src/raft/node.cpp",
     "n > commitIndex_ && termAt(n) == term_; --n",
     "n > commitIndex_; --n",
     "a leader commits an entry from an earlier term because a majority stores it (paper, Figure 8)"),
    ("vote-ignores-log",
     "src/raft/node.cpp",
     "const bool grant = role_ == Role::Follower && free && upToDate;",
     "const bool grant = role_ == Role::Follower && free;",
     "votes are granted without the up-to-date log check, so a stale node can win"),
    ("vote-not-persisted",
     "src/raft/node.cpp",
     "storage_.saveHardState(HardState{term_, votedFor_});",
     "storage_.saveHardState(HardState{term_, kNoNode});",
     "the vote is not written to storage, so a restarted node can vote twice in one term"),
    ("no-prev-log-check",
     "src/raft/node.cpp",
     "if (termAt(ae.prevLogIndex) != ae.prevLogTerm) {",
     "if (false) {",
     "a follower appends without checking that its log matches at prevLogIndex"),
    ("commit-past-vouched",
     "src/raft/node.cpp",
     "std::min(ae.leaderCommit, lastVouched)",
     "std::min(ae.leaderCommit, lastIndex())",
     "a follower marks entries committed that the leader has not checked against its own log"),
    ("truncate-matching-suffix",
     "src/raft/node.cpp",
     "if (termAt(index) != ae.entries[k].term) {",
     "if (true) {",
     "a delayed AppendEntries truncates entries that a later one already appended"),
    ("no-dedup",
     "src/kv/state_machine.cpp",
     "if (c.seq <= s.seq) {",
     "if (false) {",
     "client retries are applied again (an append can land twice)"),
    ("local-reads",
     "src/kv/server.cpp",
     "    raft_.propose(encode(c));",
     "    if (c.type == OpType::Get) {\n"
     "        replies_.push_back(ClientReply{c.clientId, c.seq, Status::Ok, sm_.get(c.key).value_or(\"\"), raft::kNoNode});\n"
     "        return;\n"
     "    }\n"
     "    raft_.propose(encode(c));",
     "a leader answers reads from its own map, so a deposed leader serves stale values"),
]


SIM_CONFIGS = [
    ("default", []),
    ("one entry per append", ["--max-entries", "1"]),
    ("crash after transition", ["--crash-after-transition", "0.2", "--max-entries", "1"]),
]


def compile_(cxx, tree, extra, out):
    srcs = sorted(str(p) for p in (tree / "src").rglob("*.cpp"))
    cmd = [cxx, "-std=c++20", "-O2", "-I", str(tree / "src"), *srcs, *extra, "-o", str(out), "-pthread"]
    subprocess.run(cmd, check=True, capture_output=True, text=True)
    return out


def run_sim(sim, seeds, extra):
    run = subprocess.run([str(sim), "--seeds", seeds, "--max-failures", "1", *extra], capture_output=True, text=True)
    failed = re.search(r": (\d+) failed", run.stdout)
    first = re.search(r"^FAIL seed (\d+) at \d+ ms: ([a-z ]+?)[:(]", run.stdout, re.M)
    if run.returncode not in (0, 1) or not failed:
        return None, f"crashed: {run.stdout[-300:]}{run.stderr[-300:]}"
    n = int(failed.group(1))
    if n == 0:
        return 0, "no seed failed"
    return n, f"first seed {first.group(1)}, {first.group(2).strip()}" if first else ""


def run_unit(tree, args):
    exe = tree / "raftkv_tests"
    tests = sorted(str(p) for p in (ROOT / "test").glob("*_test.cpp"))
    compile_(args.cxx, tree, ["-I", args.gtest_inc, *tests, "-L", args.gtest_lib, "-lgtest_main", "-lgtest"], exe)
    run = subprocess.run([str(exe), "--gtest_brief=1"], capture_output=True, text=True)
    return sorted(set(re.findall(r"^\[  FAILED  \] (\w+\.\w+)", run.stdout, re.M)))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", default="1-1000")
    ap.add_argument("--cxx", default=os.environ.get("CXX", "g++"))
    ap.add_argument("--only")
    ap.add_argument("--gtest-inc")
    ap.add_argument("--gtest-lib")
    args = ap.parse_args()
    unit = bool(args.gtest_inc and args.gtest_lib)

    survived = []
    for name, rel, old, new, what in MUTANTS:
        if args.only and args.only != name:
            continue
        print(f"{name}: {what}")
        with tempfile.TemporaryDirectory() as tmp:
            tree = Path(tmp)
            shutil.copytree(ROOT / "src", tree / "src")
            path = tree / rel
            text = path.read_text()
            if text.count(old) != 1:
                print(f"  does not apply: {rel} no longer contains the original text exactly once")
                survived.append(name)
                continue
            path.write_text(text.replace(old, new))
            sim = compile_(args.cxx, tree, [str(ROOT / "tools/raftkv_sim.cpp")], tree / "raftkv_sim")
            caught = False
            for label, extra in SIM_CONFIGS:
                n, detail = run_sim(sim, args.seeds, extra)
                caught |= bool(n)
                shown = "?" if n is None else n
                print(f"  simulation, {label}: {shown} of seeds {args.seeds} fail ({detail})")
            if unit:
                failing = run_unit(tree, args)
                caught |= bool(failing)
                print(f"  unit tests: {', '.join(failing) if failing else 'all pass'}")
        if not caught:
            survived.append(name)
            print("  SURVIVED")
    if survived:
        print("not caught: " + ", ".join(survived))
        return 1
    print("every mutant was caught")
    return 0


if __name__ == "__main__":
    sys.exit(main())
