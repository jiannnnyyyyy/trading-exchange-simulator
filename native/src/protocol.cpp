#include "sim/protocol.hpp"

#include <algorithm>
#include <stdexcept>

namespace sim::protocol {

std::uint32_t checksum(std::span<const std::uint8_t> bytes) {
    std::uint32_t result = 0;
    for (const auto byte : bytes) result = (result + byte) & 0xffU;
    return result;
}

void put_u8(std::vector<std::uint8_t>& out, std::uint8_t value) { out.push_back(value); }

void put_u16(std::vector<std::uint8_t>& out, std::uint16_t value) {
    out.push_back(static_cast<std::uint8_t>(value >> 8));
    out.push_back(static_cast<std::uint8_t>(value));
}

void put_u32(std::vector<std::uint8_t>& out, std::uint32_t value) {
    for (int shift = 24; shift >= 0; shift -= 8) out.push_back(static_cast<std::uint8_t>(value >> shift));
}

void put_u64(std::vector<std::uint8_t>& out, std::uint64_t value) {
    for (int shift = 56; shift >= 0; shift -= 8) out.push_back(static_cast<std::uint8_t>(value >> shift));
}

void put_i64(std::vector<std::uint8_t>& out, std::int64_t value) {
    put_u64(out, static_cast<std::uint64_t>(value));
}

void put_fixed(std::vector<std::uint8_t>& out, const std::string& value, std::size_t size) {
    const auto count = std::min(value.size(), size);
    out.insert(out.end(), value.begin(), value.begin() + static_cast<std::ptrdiff_t>(count));
    out.insert(out.end(), size - count, static_cast<std::uint8_t>(' '));
}

std::uint64_t get_unsigned(std::span<const std::uint8_t> bytes, std::size_t& offset, std::size_t size) {
    if (size > 8 || offset + size > bytes.size()) throw std::runtime_error("二进制字段越界");
    std::uint64_t result = 0;
    for (std::size_t i = 0; i < size; ++i) result = (result << 8) | bytes[offset++];
    return result;
}

std::int64_t get_signed(std::span<const std::uint8_t> bytes, std::size_t& offset, std::size_t size) {
    const auto value = get_unsigned(bytes, offset, size);
    if (size == 8) return static_cast<std::int64_t>(value);
    const auto shift = 64U - static_cast<unsigned>(size * 8);
    return static_cast<std::int64_t>(value << shift) >> shift;
}

std::string get_fixed(std::span<const std::uint8_t> bytes, std::size_t& offset, std::size_t size) {
    if (offset + size > bytes.size()) throw std::runtime_error("二进制字段越界");
    std::string value(reinterpret_cast<const char*>(bytes.data() + offset), size);
    offset += size;
    while (!value.empty() && value.back() == ' ') value.pop_back();
    return value;
}

std::vector<std::uint8_t> encode_sse_frame(std::uint32_t type, std::uint64_t sequence,
                                           std::span<const std::uint8_t> body) {
    std::vector<std::uint8_t> out;
    out.reserve(20 + body.size());
    put_u32(out, type);
    put_u64(out, sequence);
    put_u32(out, static_cast<std::uint32_t>(body.size()));
    out.insert(out.end(), body.begin(), body.end());
    put_u32(out, checksum(out));
    return out;
}

std::vector<std::uint8_t> encode_szse_frame(std::uint32_t type,
                                            std::span<const std::uint8_t> body) {
    std::vector<std::uint8_t> out;
    out.reserve(12 + body.size());
    put_u32(out, type);
    put_u32(out, static_cast<std::uint32_t>(body.size()));
    out.insert(out.end(), body.begin(), body.end());
    put_u32(out, checksum(out));
    return out;
}

bool decode_sse_frame(std::vector<std::uint8_t>& buffer, Frame& frame) {
    constexpr std::size_t header_size = 16;
    if (buffer.size() < header_size) return false;
    std::size_t offset = 0;
    frame.type = static_cast<std::uint32_t>(get_unsigned(buffer, offset, 4));
    frame.sequence = get_unsigned(buffer, offset, 8);
    const auto size = static_cast<std::size_t>(get_unsigned(buffer, offset, 4));
    if (size > 8 * 1024 * 1024) throw std::runtime_error("SSE 报文体超限");
    const auto total = header_size + size + 4;
    if (buffer.size() < total) return false;
    // 校验和覆盖"帧头 + 报文体"，与编码端一致；不匹配说明链路或对端异常，抛错让调用方断链
    const std::span<const std::uint8_t> framed(buffer.data(), header_size + size);
    std::size_t trailer_offset = header_size + size;
    const auto declared = static_cast<std::uint32_t>(get_unsigned(buffer, trailer_offset, 4));
    if (declared != checksum(framed)) throw std::runtime_error("SSE 帧校验和错误");
    frame.body.assign(buffer.begin() + static_cast<std::ptrdiff_t>(header_size),
                      buffer.begin() + static_cast<std::ptrdiff_t>(header_size + size));
    buffer.erase(buffer.begin(), buffer.begin() + static_cast<std::ptrdiff_t>(total));
    return true;
}

bool decode_szse_frame(std::vector<std::uint8_t>& buffer, Frame& frame) {
    constexpr std::size_t header_size = 8;
    if (buffer.size() < header_size) return false;
    std::size_t offset = 0;
    frame.type = static_cast<std::uint32_t>(get_unsigned(buffer, offset, 4));
    const auto size = static_cast<std::size_t>(get_unsigned(buffer, offset, 4));
    if (size > 8 * 1024 * 1024) throw std::runtime_error("SZSE 报文体超限");
    const auto total = header_size + size + 4;
    if (buffer.size() < total) return false;
    // 校验和覆盖"帧头 + 报文体"，与编码端一致
    const std::span<const std::uint8_t> framed(buffer.data(), header_size + size);
    std::size_t trailer_offset = header_size + size;
    const auto declared = static_cast<std::uint32_t>(get_unsigned(buffer, trailer_offset, 4));
    if (declared != checksum(framed)) throw std::runtime_error("SZSE 帧校验和错误");
    frame.body.assign(buffer.begin() + static_cast<std::ptrdiff_t>(header_size),
                      buffer.begin() + static_cast<std::ptrdiff_t>(header_size + size));
    buffer.erase(buffer.begin(), buffer.begin() + static_cast<std::ptrdiff_t>(total));
    return true;
}

} // namespace sim::protocol
