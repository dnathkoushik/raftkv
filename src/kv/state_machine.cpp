// src/kv/state_machine.cpp

#include "kv/state_machine.hpp"

#include "util/codec.hpp"

namespace kv {

ApplyResult StateMachine::apply(const Command& c) {
    Session& s = sessions_[c.clientId];
    if (c.seq <= s.seq) {
        ApplyResult r{true, {}};
        if (c.seq == s.seq) r.value = s.result;
        return r;
    }
    ApplyResult r;
    switch (c.type) {
        case OpType::Get: {
            auto it = data_.find(c.key);
            if (it != data_.end()) r.value = it->second;
            break;
        }
        case OpType::Put: data_[c.key] = c.value; break;
        case OpType::Append: data_[c.key] += c.value; break;
    }
    s.seq = c.seq;
    s.result = r.value;
    return r;
}

std::optional<std::string> StateMachine::cachedResult(uint64_t clientId, uint64_t seq) const {
    auto it = sessions_.find(clientId);
    if (it == sessions_.end() || it->second.seq != seq || seq == 0) return std::nullopt;
    return it->second.result;
}

uint64_t StateMachine::lastSeq(uint64_t clientId) const {
    auto it = sessions_.find(clientId);
    return it == sessions_.end() ? 0 : it->second.seq;
}

std::optional<std::string> StateMachine::get(const std::string& key) const {
    auto it = data_.find(key);
    if (it == data_.end()) return std::nullopt;
    return it->second;
}

uint64_t StateMachine::digest() const {
    // FNV-1a over a canonical encoding of both maps.
    util::Writer w;
    w.u64(data_.size());
    for (const auto& [k, v] : data_) {
        w.str(k);
        w.str(v);
    }
    w.u64(sessions_.size());
    for (const auto& [id, s] : sessions_) {
        w.u64(id);
        w.u64(s.seq);
        w.str(s.result);
    }
    uint64_t h = 1469598103934665603ull;
    for (char ch : w.take()) {
        h ^= static_cast<uint8_t>(ch);
        h *= 1099511628211ull;
    }
    return h;
}

}  // namespace kv
