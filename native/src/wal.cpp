#include "sim/wal.hpp"

#include <array>
#include <cstring>
#include <stdexcept>

namespace sim {
namespace {

constexpr std::size_t kPayloadCount = 9;
constexpr std::size_t kPayloadBytes = kPayloadCount * sizeof(std::int64_t);
constexpr std::size_t kChecksumOffset = 12;
constexpr std::size_t kHeaderBytes = kChecksumOffset + sizeof(std::uint32_t);
constexpr std::size_t kRecordBytes = kHeaderBytes + kPayloadBytes;

std::uint32_t fnv1a32(const std::uint8_t *data, std::size_t size) {
    std::uint32_t hash = 2166136261u;
    for (std::size_t index = 0; index < size; ++index) {
        hash ^= data[index];
        hash *= 16777619u;
    }
    return hash;
}

void put_u16(std::uint8_t *target, std::uint16_t value) {
    target[0] = static_cast<std::uint8_t>(value);
    target[1] = static_cast<std::uint8_t>(value >> 8);
}

void put_u32(std::uint8_t *target, std::uint32_t value) {
    for (int shift = 0; shift < 32; shift += 8)
        target[shift / 8] = static_cast<std::uint8_t>(value >> shift);
}

std::uint16_t read_u16(const std::uint8_t *source) {
    return static_cast<std::uint16_t>(static_cast<std::uint16_t>(source[0]) |
                                      (static_cast<std::uint16_t>(source[1]) << 8));
}

std::uint32_t read_u32(const std::uint8_t *source) {
    std::uint32_t value = 0;
    for (int shift = 0; shift < 32; shift += 8)
        value |= static_cast<std::uint32_t>(source[shift / 8]) << shift;
    return value;
}

void put_i64(std::uint8_t *target, std::int64_t value) {
    const auto raw = static_cast<std::uint64_t>(value);
    for (int shift = 0; shift < 64; shift += 8)
        target[shift / 8] = static_cast<std::uint8_t>(raw >> shift);
}

std::int64_t read_i64(const std::uint8_t *source) {
    std::uint64_t raw = 0;
    for (int shift = 0; shift < 64; shift += 8)
        raw |= static_cast<std::uint64_t>(source[shift / 8]) << shift;
    return static_cast<std::int64_t>(raw);
}

std::array<std::uint8_t, kRecordBytes> encode(const WalEvent &event) {
    std::array<std::uint8_t, kRecordBytes> record{};
    put_u32(record.data(), Wal::kMagic);
    put_u16(record.data() + 4, Wal::kVersion);
    put_u16(record.data() + 6, static_cast<std::uint16_t>(event.kind));
    std::uint8_t *payload = record.data() + kHeaderBytes;
    for (std::size_t index = 0; index < kPayloadCount; ++index)
        put_i64(payload + index * sizeof(std::int64_t), event.payload[index]);
    put_u32(record.data() + kChecksumOffset, fnv1a32(payload, kPayloadBytes));
    return record;
}

bool decode(const std::uint8_t *raw, WalEvent &event) {
    if (read_u32(raw) != Wal::kMagic) return false;
    if (read_u16(raw + 4) != Wal::kVersion) return false;
    const auto kind = read_u16(raw + 6);
    if (kind < static_cast<std::uint16_t>(WalKind::add_user) ||
        kind > static_cast<std::uint16_t>(WalKind::cancel))
        return false;
    const std::uint8_t *payload = raw + kHeaderBytes;
    if (fnv1a32(payload, kPayloadBytes) != read_u32(raw + kChecksumOffset)) return false;
    event.kind = static_cast<WalKind>(kind);
    for (std::size_t index = 0; index < kPayloadCount; ++index)
        event.payload[index] = read_i64(payload + index * sizeof(std::int64_t));
    return true;
}

} // namespace

Wal::Wal(const std::string &path) : path_(path) {
    file_.open(path, std::ios::binary | std::ios::app | std::ios::out | std::ios::in);
    if (!file_) throw std::runtime_error("无法打开 WAL 文件: " + path);
}

void Wal::append(const WalEvent &event) {
    const auto record = encode(event);
    std::lock_guard lock(mutex_);
    file_.write(reinterpret_cast<const char *>(record.data()),
                static_cast<std::streamsize>(record.size()));
    // 每条都刷到 OS：进程被强杀时仍能保住已确认写入的记录（不保证掉电）
    file_.flush();
    if (!file_) throw std::runtime_error("WAL 写入失败: " + path_);
}

std::size_t Wal::replay(const std::function<bool(const WalEvent &)> &handler) const {
    std::ifstream input(path_, std::ios::binary);
    if (!input) return 0;
    std::size_t replayed = 0;
    std::array<std::uint8_t, kRecordBytes> record{};
    while (true) {
        input.read(reinterpret_cast<char *>(record.data()),
                   static_cast<std::streamsize>(record.size()));
        if (input.gcount() != static_cast<std::streamsize>(record.size())) break; // 尾部残缺
        WalEvent event;
        if (!decode(record.data(), event)) break; // 头部损坏或格式不符，停止重放
        ++replayed;
        if (!handler(event)) break;
    }
    return replayed;
}

bool Wal::has_records() const {
    std::ifstream input(path_, std::ios::binary);
    if (!input) return false;
    std::array<std::uint8_t, kHeaderBytes> header{};
    input.read(reinterpret_cast<char *>(header.data()),
               static_cast<std::streamsize>(header.size()));
    if (input.gcount() != static_cast<std::streamsize>(header.size())) return false;
    return read_u32(header.data()) == kMagic && read_u16(header.data() + 4) == kVersion;
}

} // namespace sim
