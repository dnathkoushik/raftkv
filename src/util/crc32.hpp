// src/util/crc32.hpp
//
// CRC-32 (IEEE 802.3, the zlib polynomial), used to detect torn or corrupt
// records in the on-disk log.

#pragma once

#include <array>
#include <cstdint>
#include <string_view>

namespace util {

inline uint32_t crc32(std::string_view data) {
    static const std::array<uint32_t, 256> table = [] {
        std::array<uint32_t, 256> t{};
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t c = i;
            for (int k = 0; k < 8; ++k) c = (c & 1) ? 0xedb88320u ^ (c >> 1) : c >> 1;
            t[i] = c;
        }
        return t;
    }();
    uint32_t c = 0xffffffffu;
    for (char ch : data) c = table[(c ^ static_cast<uint8_t>(ch)) & 0xff] ^ (c >> 8);
    return c ^ 0xffffffffu;
}

}  // namespace util
