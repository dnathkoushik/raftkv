// src/net/wire.hpp
//
// What goes over TCP. Every frame is
//
//   [u32 length of the rest][u8 frame type][payload]
//
// with little-endian integers. Peers send Raft frames to each other over
// connections they open themselves (a node never answers on a connection it
// accepted; it sends its reply over its own connection to that peer).
// Clients send Request frames and get Reply frames back on the same
// connection.

#pragma once

#include "kv/command.hpp"
#include "raft/types.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace net {

enum class FrameType : uint8_t { Raft = 1, Request = 2, Reply = 3 };

inline constexpr std::size_t kMaxFrame = 64u << 20;

struct Frame {
    FrameType type = FrameType::Raft;
    std::string payload;
};

std::string frame(FrameType type, std::string_view payload);

// Moves every complete frame from the front of `buffer` into `out`. Returns
// false if the stream is malformed (unknown type or a frame over kMaxFrame);
// the connection should then be closed.
bool takeFrames(std::string& buffer, std::vector<Frame>& out);

std::string encodeMessage(const raft::Message& m);
std::optional<raft::Message> decodeMessage(std::string_view bytes);

std::string encodeReply(const kv::ClientReply& r);
std::optional<kv::ClientReply> decodeReply(std::string_view bytes);

// A request's payload is just the encoded kv::Command.

}  // namespace net
