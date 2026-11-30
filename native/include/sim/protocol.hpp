#pragma once

#include "sim/matching_core.hpp"

#include <cstdint>
#include <span>
#include <string>
#include <vector>

namespace sim::protocol {

struct Frame {
    std::uint32_t type{};
    std::uint64_t sequence{};
    std::vector<std::uint8_t> body;
};

std::uint32_t checksum(std::span<const std::uint8_t> bytes);
std::vector<std::uint8_t> encode_sse_frame(std::uint32_t type, std::uint64_t sequence,
                                           std::span<const std::uint8_t> body);
std::vector<std::uint8_t> encode_szse_frame(std::uint32_t type,
                                            std::span<const std::uint8_t> body);
bool decode_sse_frame(std::vector<std::uint8_t>& buffer, Frame& frame);
bool decode_szse_frame(std::vector<std::uint8_t>& buffer, Frame& frame);
void put_u8(std::vector<std::uint8_t>& out, std::uint8_t value);
void put_u16(std::vector<std::uint8_t>& out, std::uint16_t value);
void put_u32(std::vector<std::uint8_t>& out, std::uint32_t value);
void put_u64(std::vector<std::uint8_t>& out, std::uint64_t value);
void put_i64(std::vector<std::uint8_t>& out, std::int64_t value);
void put_fixed(std::vector<std::uint8_t>& out, const std::string& value, std::size_t size);
std::uint64_t get_unsigned(std::span<const std::uint8_t> bytes, std::size_t& offset, std::size_t size);
std::int64_t get_signed(std::span<const std::uint8_t> bytes, std::size_t& offset, std::size_t size);
std::string get_fixed(std::span<const std::uint8_t> bytes, std::size_t& offset, std::size_t size);

} // namespace sim::protocol
