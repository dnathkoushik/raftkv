// src/util/rng.hpp
//
// SplitMix64. The standard <random> distributions are implementation-defined,
// so the same seed gives different numbers under libstdc++ and libc++. Every
// random choice in this project (election timeouts, simulated faults) goes
// through this generator instead, so a failing seed reproduces on any
// compiler.

#pragma once

#include <cstdint>

namespace util {

class Rng {
public:
    explicit Rng(uint64_t seed) : state_(seed) {}

    uint64_t next() {
        uint64_t z = (state_ += 0x9e3779b97f4a7c15ull);
        z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull;
        z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
        return z ^ (z >> 31);
    }

    // Uniform in [lo, hi]. The modulo bias is below 2^-32 for the small
    // ranges used here.
    uint64_t between(uint64_t lo, uint64_t hi) { return lo + next() % (hi - lo + 1); }

    // True with probability `p`.
    bool chance(double p) { return static_cast<double>(next() >> 11) * 0x1.0p-53 < p; }

private:
    uint64_t state_;
};

}  // namespace util
