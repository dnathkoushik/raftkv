// src/sim/linearizability.cpp

#include "sim/linearizability.hpp"

#include <algorithm>
#include <cstdint>
#include <map>
#include <sstream>
#include <unordered_map>

namespace sim {

namespace {

// One key's operations, as a doubly linked list of call and return events
// sorted by time. Linearizing an operation "lifts" both of its events out of
// the list; backtracking puts them back.
struct Event {
    bool isCall = false;
    std::size_t op = 0;
    std::size_t match = 0;  // index of the other event of the same operation
    std::size_t prev = 0;
    std::size_t next = 0;
};

class KeyChecker {
public:
    KeyChecker(std::vector<const Operation*> ops, std::size_t maxStates) : ops_(std::move(ops)), maxStates_(maxStates) {
        build();
    }

    // Returns false when no linearization exists. Sets gaveUp_ when the
    // search hit the state limit before deciding.
    bool run() {
        std::vector<uint64_t> linearized((ops_.size() + 63) / 64, 0);
        uint32_t state = intern("");  // an absent key reads as ""
        struct Frame {
            std::size_t call;
            uint32_t stateBefore;
        };
        std::vector<Frame> stack;
        std::size_t e = events_[kHead].next;
        while (true) {
            // Reaching the end, or the return of an operation that never
            // returned, means every completed operation has been placed:
            // pending returns sort after all other events.
            if (e == kTail || (!events_[e].isCall && ops_[events_[e].op]->complete == kPending)) return true;
            if (++explored_ > maxStates_) {
                gaveUp_ = true;
                return true;
            }
            const Event& ev = events_[e];
            if (ev.isCall) {
                const uint32_t next = step(ev.op, state);
                if (next != kRejected) {
                    setBit(linearized, ev.op, true);
                    if (cache_.insert(linearized, next)) {
                        stack.push_back(Frame{e, state});
                        state = next;
                        lift(e);
                        e = events_[kHead].next;
                        continue;
                    }
                    setBit(linearized, ev.op, false);
                }
                e = ev.next;
            } else {
                // The earliest remaining return belongs to an operation we
                // could not place before it: undo the last choice.
                if (stack.empty()) return false;
                const Frame f = stack.back();
                stack.pop_back();
                state = f.stateBefore;
                setBit(linearized, events_[f.call].op, false);
                unlift(f.call);
                e = events_[f.call].next;
            }
        }
    }

    bool gaveUp() const { return gaveUp_; }
    std::size_t explored() const { return explored_; }

private:
    static constexpr std::size_t kHead = 0;
    static constexpr std::size_t kTail = 1;

    // The model: a single register holding the key's value. Each distinct
    // value is interned once and each (value, operation) transition is
    // computed once, so the search itself only moves integers around.
    static constexpr uint32_t kRejected = UINT32_MAX;

    uint32_t intern(const std::string& v) {
        auto [it, inserted] = stateIds_.emplace(v, static_cast<uint32_t>(states_.size()));
        if (inserted) states_.push_back(v);
        return it->second;
    }

    uint32_t step(std::size_t op, uint32_t state) {
        const uint64_t key = (static_cast<uint64_t>(state) << 32) | op;
        auto it = transitions_.find(key);
        if (it != transitions_.end()) return it->second;
        const Operation& o = *ops_[op];
        uint32_t next = kRejected;
        switch (o.type) {
            case kv::OpType::Get: next = o.output == states_[state] ? state : kRejected; break;
            case kv::OpType::Put: next = intern(o.input); break;
            case kv::OpType::Append: next = intern(states_[state] + o.input); break;
        }
        transitions_.emplace(key, next);
        return next;
    }

    void build() {
        struct Stamp {
            uint64_t time;
            bool isCall;
            std::size_t op;
        };
        std::vector<Stamp> stamps;
        for (std::size_t i = 0; i < ops_.size(); ++i) {
            stamps.push_back({ops_[i]->invoke, true, i});
            stamps.push_back({ops_[i]->complete, false, i});
        }
        // Calls sort before returns at the same instant: an operation that
        // returns at t and one invoked at t count as concurrent, which never
        // rejects a history that is in fact linearizable.
        std::stable_sort(stamps.begin(), stamps.end(), [](const Stamp& a, const Stamp& b) {
            if (a.time != b.time) return a.time < b.time;
            return a.isCall && !b.isCall;
        });
        events_.resize(2 + stamps.size());
        std::vector<std::size_t> callOf(ops_.size());
        std::size_t prev = kHead;
        for (std::size_t i = 0; i < stamps.size(); ++i) {
            const std::size_t idx = 2 + i;
            Event& ev = events_[idx];
            ev.isCall = stamps[i].isCall;
            ev.op = stamps[i].op;
            if (ev.isCall) {
                callOf[ev.op] = idx;
            } else {
                ev.match = callOf[ev.op];
                events_[ev.match].match = idx;
            }
            ev.prev = prev;
            events_[prev].next = idx;
            prev = idx;
        }
        events_[prev].next = kTail;
        events_[kTail].prev = prev;
    }

    void lift(std::size_t call) {
        unlink(call);
        unlink(events_[call].match);
    }
    void unlift(std::size_t call) {
        relink(events_[call].match);
        relink(call);
    }
    void unlink(std::size_t i) {
        events_[events_[i].prev].next = events_[i].next;
        events_[events_[i].next].prev = events_[i].prev;
    }
    void relink(std::size_t i) {
        events_[events_[i].prev].next = i;
        events_[events_[i].next].prev = i;
    }

    static void setBit(std::vector<uint64_t>& bits, std::size_t i, bool on) {
        if (on) bits[i / 64] |= uint64_t{1} << (i % 64);
        else bits[i / 64] &= ~(uint64_t{1} << (i % 64));
    }

    // Lowe's optimisation: the same set of placed operations reaching the
    // same model state has the same future, so it is explored once.
    class Cache {
    public:
        bool insert(const std::vector<uint64_t>& bits, uint32_t state) {
            uint64_t h = state * 0x9e3779b97f4a7c15ull;
            for (uint64_t w : bits) h = (h ^ w) * 0x100000001b3ull + (h >> 17);
            auto& bucket = buckets_[h];
            for (const auto& [b, s] : bucket) {
                if (s == state && b == bits) return false;
            }
            bucket.emplace_back(bits, state);
            return true;
        }

    private:
        std::unordered_map<uint64_t, std::vector<std::pair<std::vector<uint64_t>, uint32_t>>> buckets_;
    };

    std::vector<const Operation*> ops_;
    std::vector<Event> events_;
    std::vector<std::string> states_;
    std::unordered_map<std::string, uint32_t> stateIds_;
    std::unordered_map<uint64_t, uint32_t> transitions_;
    Cache cache_;
    std::size_t maxStates_;
    std::size_t explored_ = 0;
    bool gaveUp_ = false;
};

std::string printable(const std::string& s) {
    if (s.size() <= 60) return s;
    return s.substr(0, 25) + "...(" + std::to_string(s.size()) + " bytes)..." + s.substr(s.size() - 25);
}

}  // namespace

std::string describe(const Operation& op) {
    std::ostringstream o;
    o << "client " << op.client << ' ' << kv::opName(op.type) << '(' << op.key;
    if (op.type != kv::OpType::Get) o << ", \"" << printable(op.input) << '"';
    o << ')';
    if (op.complete == kPending) {
        o << " invoked " << op.invoke << " ms, never returned";
    } else {
        if (op.type == kv::OpType::Get) o << " -> \"" << printable(op.output) << '"';
        o << " [" << op.invoke << ", " << op.complete << "] ms";
    }
    return o.str();
}

LinearizabilityResult checkLinearizable(const std::vector<Operation>& history, std::size_t maxStatesPerKey) {
    std::map<std::string, std::vector<const Operation*>> byKey;
    for (const Operation& op : history) {
        if (op.type == kv::OpType::Get && op.complete == kPending) continue;
        byKey[op.key].push_back(&op);
    }
    LinearizabilityResult result;
    for (auto& [key, ops] : byKey) {
        result.operations += ops.size();
        KeyChecker checker(ops, maxStatesPerKey);
        const bool ok = checker.run();
        result.statesExplored += checker.explored();
        result.gaveUp |= checker.gaveUp();
        if (!ok) {
            result.ok = false;
            result.key = key;
            std::ostringstream o;
            o << "no linearization of the " << ops.size() << " operations on key " << key << ":\n";
            for (const Operation* op : ops) o << "  " << describe(*op) << '\n';
            result.detail = o.str();
            return result;
        }
    }
    return result;
}

}  // namespace sim
