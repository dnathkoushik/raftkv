// src/kv/command.cpp

#include "kv/command.hpp"

#include "util/codec.hpp"

namespace kv {

const char* opName(OpType t) {
    switch (t) {
        case OpType::Get: return "get";
        case OpType::Put: return "put";
        case OpType::Append: return "append";
    }
    return "?";
}

std::string encode(const Command& c) {
    util::Writer w;
    w.u8(static_cast<uint8_t>(c.type));
    w.u64(c.clientId);
    w.u64(c.seq);
    w.str(c.key);
    w.str(c.value);
    return w.take();
}

std::optional<Command> decodeCommand(std::string_view bytes) {
    util::Reader r(bytes);
    Command c;
    const uint8_t type = r.u8();
    c.clientId = r.u64();
    c.seq = r.u64();
    c.key = r.str();
    c.value = r.str();
    if (!r.ok() || !r.atEnd() || type < 1 || type > 3) return std::nullopt;
    c.type = static_cast<OpType>(type);
    return c;
}

}  // namespace kv
