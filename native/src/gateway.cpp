#include "sim/gateway.hpp"

#include "sim/protocol.hpp"
#include "sim/runtime.hpp"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cctype>
#include <cerrno>
#include <condition_variable>
#include <deque>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <winsock2.h>
#include <ws2tcpip.h>
using GatewaySocket = SOCKET;
static constexpr GatewaySocket invalid_gateway_socket = INVALID_SOCKET;
static void close_gateway_socket(GatewaySocket socket) { closesocket(socket); }
#else
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
using GatewaySocket = int;
static constexpr GatewaySocket invalid_gateway_socket = -1;
static void close_gateway_socket(GatewaySocket socket) { close(socket); }
#endif

namespace sim {
namespace {

using protocol::Frame;
using ByteVector = std::vector<std::uint8_t>;

template <typename T>
std::optional<T> parse_integer(std::string_view text) {
    const auto first = text.find_first_not_of(" \t\r\n");
    if (first == std::string_view::npos) return std::nullopt;
    text = text.substr(first, text.find_last_not_of(" \t\r\n") - first + 1);
    if (text.starts_with('+') && text.size() > 1 && text[1] >= '0' && text[1] <= '9')
        text.remove_prefix(1);
    T result{};
    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), result);
    if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size()) return std::nullopt;
    return result;
}

/// "c10001" 之类的客户端订单号 → 数字订单号：跳过非数字前缀后取数值
std::optional<OrderId> numeric_reference(const std::string &value) {
    const auto first = std::find_if(value.begin(), value.end(),
                                    [](unsigned char ch) { return std::isdigit(ch); });
    if (first == value.end()) return std::nullopt;
    return parse_integer<OrderId>(std::string_view(&*first, static_cast<std::size_t>(value.end() - first)));
}

std::uint32_t date_from_timestamp(std::uint64_t timestamp) {
    return static_cast<std::uint32_t>(timestamp / 1'000'000);
}

std::uint16_t reason_for(ResultCode code) {
    switch (code) {
    case ResultCode::auth_invalid_user: return 1001;
    case ResultCode::risk_nsf: return 1002;
    case ResultCode::invalid_symbol:
    case ResultCode::matching_invalid_order_book_id: return 1003;
    case ResultCode::matching_invalid_order_size: return 1004;
    case ResultCode::matching_unknown_order_id: return 1005;
    case ResultCode::duplicate_order_id: return 1006;
    default: return 1999;
    }
}

std::string reject_text_for(ResultCode code) {
    switch (code) {
    case ResultCode::auth_invalid_user: return "AuthInvalidUser";
    case ResultCode::risk_nsf: return "RiskNsf";
    case ResultCode::invalid_symbol:
    case ResultCode::matching_invalid_order_book_id: return "InvalidSymbol";
    case ResultCode::matching_invalid_order_size: return "MatchingInvalidOrderSize";
    case ResultCode::matching_unknown_order_id: return "MatchingUnknownOrderId";
    default: return "Internal";
    }
}

/// SZSE 二进制协议里，应用层"新订单"有多种业务类型，顶层布局相同
bool is_szse_new_order(std::uint32_t type) {
    switch (type) {
    case 100101: case 100201: case 100301: case 100401: case 100501:
    case 100601: case 100701: case 101201: case 101301: case 101401:
    case 101501: case 101601: case 101701: case 101801: case 101901:
    case 102301: case 102701: case 102801: case 102901: case 103101:
    case 103301: case 103501: case 103701: case 104101: case 104128:
    case 104701: case 106301:
        return true;
    default:
        return false;
    }
}

ByteVector sse_heartbeat_body() { return {}; }

ByteVector sse_logon_body(const std::string &sender, const std::string &target,
                          std::uint16_t interval, const std::string &version,
                          std::uint32_t trade_date, std::uint32_t queue_size) {
    ByteVector out;
    protocol::put_fixed(out, sender, 32);
    protocol::put_fixed(out, target, 32);
    protocol::put_u16(out, interval);
    protocol::put_fixed(out, version, 8);
    protocol::put_u32(out, trade_date);
    protocol::put_u32(out, queue_size);
    return out;
}

ByteVector sse_logout_body() {
    ByteVector out;
    protocol::put_u32(out, 0);
    protocol::put_fixed(out, "", 64);
    return out;
}

struct OrderMeta {
    OrderCommand command;
    std::string appl_id{"010"};
    std::string pbu;
    std::string client_order_id;
    std::string symbol_text;
    std::string account_text;
    std::string owner_type;
    std::string side_text;
    std::string order_type_text;
    std::string tif;
    std::string credit_tag;
    std::string clearing_firm;
    std::string branch_id;
    std::string user_info;
    std::string security_id_source;
    std::string order_restrictions;
    std::uint64_t transact_time{};
    std::uint32_t biz_id{};
    std::uint32_t trade_date{};
    Size filled{};
    Size leaves{};
    std::uint64_t confirm_index{};
    std::uint64_t report_index{};
    std::weak_ptr<struct ClientSession> session;
};

struct ClientSession : std::enable_shared_from_this<ClientSession> {
    explicit ClientSession(GatewaySocket socket_value) : socket(socket_value) {}
    ~ClientSession() {
        if (socket != invalid_gateway_socket) close_gateway_socket(socket);
    }

    /// 出站队列满时丢弃该条回报：写阻塞不应反向拖垮撮合线程
    void send(std::vector<std::uint8_t> bytes) {
        std::lock_guard lock(write_mutex);
        if (finished || outgoing.size() == 256) {
            log_message("warn", "会话出站队列满或已关闭，丢弃回报", "sim.gateway.sse.session");
            return;
        }
        outgoing.push_back(std::move(bytes));
        write_ready.notify_one();
    }

    void finish() {
        std::lock_guard lock(write_mutex);
        finished = true;
        write_ready.notify_one();
    }

    void write_loop() {
        while (true) {
            ByteVector bytes;
            {
                std::unique_lock lock(write_mutex);
                write_ready.wait(lock, [this] { return finished || !outgoing.empty(); });
                if (outgoing.empty()) return;
                bytes = std::move(outgoing.front());
                outgoing.pop_front();
            }
            std::size_t sent = 0;
            while (sent < bytes.size()) {
#ifdef MSG_NOSIGNAL
                constexpr int flags = MSG_NOSIGNAL;
#else
                constexpr int flags = 0;
#endif
                const auto count = ::send(socket, reinterpret_cast<const char *>(bytes.data() + sent),
                                          static_cast<int>(bytes.size() - sent), flags);
                if (count <= 0) {
                    finish();
                    return;
                }
                sent += static_cast<std::size_t>(count);
            }
        }
    }

    GatewaySocket socket{invalid_gateway_socket};
    std::mutex write_mutex;
    std::condition_variable write_ready;
    std::deque<ByteVector> outgoing;
    bool finished{};
    std::atomic<std::uint64_t> out_sequence{1};
    bool logged_on{};
    std::int64_t heartbeat_seconds{30};
    std::uint64_t last_in_sequence{};
};

void append_signed(ByteVector &out, std::int64_t value) { protocol::put_i64(out, value); }

ByteVector sse_confirm_body(const OrderMeta &meta, std::uint64_t index, const std::string &exec_type,
                            const std::string &order_status, Size leaves, Size cancelled = 0,
                            std::uint32_t reject_reason = 0, const std::string &original_id = {}) {
    ByteVector out;
    protocol::put_fixed(out, meta.pbu, 8);
    protocol::put_u32(out, 0);
    protocol::put_u64(out, index);
    protocol::put_u32(out, meta.biz_id);
    protocol::put_fixed(out, exec_type, 1);
    protocol::put_fixed(out, meta.pbu, 8);
    protocol::put_fixed(out, meta.client_order_id, 10);
    protocol::put_fixed(out, meta.symbol_text, 12);
    protocol::put_fixed(out, meta.account_text, 13);
    protocol::put_u8(out, static_cast<std::uint8_t>(parse_integer<unsigned>(meta.owner_type).value_or(0)));
    protocol::put_fixed(out, meta.side_text, 1);
    append_signed(out, meta.command.price);
    append_signed(out, meta.command.size);
    append_signed(out, leaves);
    append_signed(out, cancelled);
    protocol::put_fixed(out, meta.order_type_text, 1);
    protocol::put_fixed(out, meta.tif, 1);
    protocol::put_fixed(out, order_status, 1);
    protocol::put_fixed(out, meta.credit_tag, 2);
    protocol::put_fixed(out, original_id, 10);
    protocol::put_fixed(out, meta.clearing_firm, 8);
    protocol::put_fixed(out, meta.branch_id, 8);
    protocol::put_u32(out, reject_reason);
    protocol::put_fixed(out, "", 16);
    protocol::put_fixed(out, "", 16);
    protocol::put_u32(out, meta.trade_date);
    protocol::put_u64(out, meta.transact_time);
    protocol::put_fixed(out, meta.user_info, 32);
    return out;
}

/// 成交流水：只回填成交与订单核心要素（协议里其余字段按场景模板留 0/空）
ByteVector sse_report_body(const OrderMeta &meta, std::uint64_t index, Price price, Size size, Size leaves) {
    ByteVector out;
    protocol::put_fixed(out, meta.pbu, 8);
    protocol::put_u32(out, 0);
    protocol::put_u64(out, index);
    protocol::put_u32(out, meta.biz_id);
    protocol::put_fixed(out, "F", 1);
    protocol::put_fixed(out, meta.pbu, 8);
    protocol::put_fixed(out, meta.client_order_id, 10);
    protocol::put_fixed(out, meta.symbol_text, 12);
    protocol::put_fixed(out, meta.account_text, 13);
    protocol::put_u8(out, 0);
    protocol::put_u64(out, 0);
    append_signed(out, price);
    append_signed(out, size);
    append_signed(out, 0);
    protocol::put_fixed(out, meta.side_text, 1);
    append_signed(out, meta.command.size);
    append_signed(out, leaves);
    protocol::put_fixed(out, "0", 1);
    protocol::put_fixed(out, meta.credit_tag, 2);
    protocol::put_fixed(out, "", 8);
    protocol::put_fixed(out, meta.branch_id, 8);
    protocol::put_fixed(out, "", 16);
    protocol::put_fixed(out, "", 16);
    protocol::put_u32(out, meta.trade_date);
    protocol::put_u64(out, meta.transact_time);
    protocol::put_fixed(out, meta.user_info, 32);
    return out;
}

ByteVector sse_order_reject_body(const OrderMeta &meta, std::uint32_t reason) {
    ByteVector out;
    protocol::put_u32(out, meta.biz_id);
    protocol::put_fixed(out, meta.pbu, 8);
    protocol::put_fixed(out, meta.client_order_id, 10);
    protocol::put_fixed(out, meta.symbol_text, 12);
    protocol::put_u32(out, reason);
    protocol::put_u32(out, meta.trade_date);
    protocol::put_u64(out, meta.transact_time);
    protocol::put_fixed(out, meta.user_info, 32);
    return out;
}

std::string code_from_frame(std::span<const std::uint8_t> body, std::size_t &offset, std::size_t size) {
    return protocol::get_fixed(body, offset, size);
}

std::vector<std::uint8_t> szse_logon_body(const std::string &sender, const std::string &target,
                                          std::int32_t interval, const std::string &password,
                                          const std::string &version) {
    ByteVector out;
    protocol::put_fixed(out, sender, 20);
    protocol::put_fixed(out, target, 20);
    protocol::put_u32(out, static_cast<std::uint32_t>(interval));
    protocol::put_fixed(out, password, 16);
    protocol::put_fixed(out, version, 32);
    return out;
}

ByteVector szse_logout_body() {
    ByteVector out;
    protocol::put_u32(out, 0);
    protocol::put_fixed(out, "", 64);
    return out;
}

ByteVector szse_business_reject(const std::string &appl_id, std::int64_t transact_time,
                                const std::string &pbu, const std::string &symbol, const std::string &source,
                                const std::string &ref_id, std::uint16_t reason, const std::string &text = {}) {
    ByteVector out;
    protocol::put_fixed(out, appl_id, 3);
    append_signed(out, transact_time);
    protocol::put_fixed(out, pbu, 6);
    protocol::put_fixed(out, symbol, 8);
    protocol::put_fixed(out, source, 4);
    append_signed(out, 0);
    protocol::put_u32(out, 100101);
    protocol::put_fixed(out, ref_id, 10);
    protocol::put_u16(out, reason);
    protocol::put_fixed(out, text, 50);
    return out;
}

ByteVector szse_cancel_reject(const OrderMeta &meta, const std::string &cancel_id,
                              const std::string &original_id, std::int64_t transact_time, std::uint32_t reason) {
    ByteVector out;
    protocol::put_u32(out, 1);
    protocol::put_i64(out, 0);
    protocol::put_fixed(out, meta.appl_id, 3);
    protocol::put_fixed(out, "", 6);
    protocol::put_fixed(out, meta.pbu, 6);
    protocol::put_fixed(out, meta.symbol_text, 8);
    protocol::put_fixed(out, meta.security_id_source, 4);
    protocol::put_u16(out, static_cast<std::uint16_t>(parse_integer<unsigned>(meta.owner_type).value_or(0)));
    protocol::put_fixed(out, meta.clearing_firm, 2);
    append_signed(out, transact_time);
    protocol::put_fixed(out, meta.user_info, 8);
    protocol::put_fixed(out, cancel_id, 10);
    protocol::put_fixed(out, original_id, 10);
    protocol::put_fixed(out, meta.side_text, 1);
    protocol::put_fixed(out, "4", 1);
    protocol::put_u16(out, static_cast<std::uint16_t>(reason));
    protocol::put_fixed(out, "", 50);
    protocol::put_fixed(out, "", 16);
    return out;
}

ByteVector sse_cancel_reject_body(const OrderMeta &meta, std::uint64_t index, std::uint32_t reason,
                                  const std::string &original_id) {
    ByteVector out;
    protocol::put_fixed(out, meta.pbu, 8);
    protocol::put_u32(out, 0);
    protocol::put_u64(out, index);
    protocol::put_u32(out, meta.biz_id);
    protocol::put_fixed(out, meta.pbu, 8);
    protocol::put_fixed(out, meta.client_order_id, 10);
    protocol::put_fixed(out, meta.symbol_text, 12);
    protocol::put_fixed(out, original_id, 10);
    protocol::put_fixed(out, meta.branch_id, 8);
    protocol::put_u32(out, reason);
    protocol::put_u32(out, meta.trade_date);
    protocol::put_u64(out, meta.transact_time);
    protocol::put_fixed(out, meta.user_info, 32);
    return out;
}

ByteVector szse_confirm_body(const OrderMeta &meta, std::int64_t report_index, const std::string &exec_type,
                             const std::string &ord_status, Size leaves, Size cum, std::int64_t transact_time,
                             const std::string &original_id = {}) {
    ByteVector out;
    protocol::put_u32(out, 1);
    protocol::put_i64(out, report_index);
    protocol::put_fixed(out, meta.appl_id, 3);
    protocol::put_fixed(out, "", 6);
    protocol::put_fixed(out, meta.pbu, 6);
    protocol::put_fixed(out, meta.symbol_text, 8);
    protocol::put_fixed(out, meta.security_id_source, 4);
    protocol::put_u16(out, static_cast<std::uint16_t>(parse_integer<unsigned>(meta.owner_type).value_or(0)));
    protocol::put_fixed(out, meta.clearing_firm, 2);
    append_signed(out, transact_time);
    protocol::put_fixed(out, meta.user_info, 8);
    protocol::put_fixed(out, "", 16);
    protocol::put_fixed(out, meta.client_order_id, 10);
    protocol::put_fixed(out, "", 10);
    protocol::put_fixed(out, original_id, 10);
    protocol::put_fixed(out, "", 16);
    protocol::put_fixed(out, exec_type, 1);
    protocol::put_fixed(out, ord_status, 1);
    protocol::put_u16(out, 0);
    append_signed(out, leaves);
    append_signed(out, cum);
    protocol::put_fixed(out, meta.side_text, 1);
    protocol::put_fixed(out, meta.order_type_text, 1);
    append_signed(out, meta.command.size);
    append_signed(out, meta.command.price);
    protocol::put_fixed(out, meta.account_text, 12);
    protocol::put_fixed(out, meta.branch_id, 4);
    protocol::put_fixed(out, meta.order_restrictions, 4);
    append_signed(out, 0);
    append_signed(out, 0);
    protocol::put_u16(out, 0);
    protocol::put_fixed(out, "", 1);
    protocol::put_fixed(out, "", 1);
    return out;
}

ByteVector szse_execution_report_body(const OrderMeta &meta, std::int64_t report_index, Price price, Size size,
                                      Size leaves, Size cumulative, std::int64_t transact_time) {
    ByteVector out;
    protocol::put_u32(out, 1);
    protocol::put_i64(out, report_index);
    protocol::put_fixed(out, meta.appl_id, 3);
    protocol::put_fixed(out, "", 6);
    protocol::put_fixed(out, meta.pbu, 6);
    protocol::put_fixed(out, meta.symbol_text, 8);
    protocol::put_fixed(out, meta.security_id_source, 4);
    protocol::put_u16(out, static_cast<std::uint16_t>(parse_integer<unsigned>(meta.owner_type).value_or(0)));
    protocol::put_fixed(out, meta.clearing_firm, 2);
    append_signed(out, transact_time);
    protocol::put_fixed(out, meta.user_info, 8);
    protocol::put_fixed(out, "", 16);
    protocol::put_fixed(out, meta.client_order_id, 10);
    protocol::put_fixed(out, "", 10);
    protocol::put_fixed(out, "", 16);
    protocol::put_fixed(out, "F", 1);
    protocol::put_fixed(out, "0", 1);
    append_signed(out, price);
    append_signed(out, size);
    append_signed(out, leaves);
    append_signed(out, cumulative);
    protocol::put_fixed(out, meta.side_text, 1);
    protocol::put_fixed(out, meta.account_text, 12);
    protocol::put_fixed(out, meta.branch_id, 4);
    protocol::put_fixed(out, "", 1);
    return out;
}

} // namespace

class Gateway::Impl {
public:
    Impl(std::string protocol_name, std::uint16_t listen_port, Gateway::OrderProcessor order_sink,
         Gateway::CancelProcessor cancel_sink)
        : protocol(std::move(protocol_name)), port(listen_port), process_order(std::move(order_sink)),
          process_cancel(std::move(cancel_sink)) {}

    void run() {
        const auto listener = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        if (listener == invalid_gateway_socket) throw std::runtime_error("创建网关 socket 失败");
        int reuse = 1;
        setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char *>(&reuse), sizeof(reuse));
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = htons(port);
        if (::bind(listener, reinterpret_cast<sockaddr *>(&address), sizeof(address)) != 0 ||
            ::listen(listener, 128) != 0) {
            close_gateway_socket(listener);
            throw std::runtime_error("绑定二进制网关端口失败: " + std::to_string(port));
        }
        if (port == 0) {
#ifdef _WIN32
            int address_length = sizeof(address);
#else
            socklen_t address_length = sizeof(address);
#endif
            if (getsockname(listener, reinterpret_cast<sockaddr *>(&address), &address_length) != 0) {
                close_gateway_socket(listener);
                throw std::runtime_error("获取网关动态端口失败");
            }
            port = ntohs(address.sin_port);
        }
        const auto target = protocol == "szse" ? "sim.gateway.szse" : "sim.gateway.sse";
        log_message("info",
                    (protocol + " gateway listening on 127.0.0.1:" + std::to_string(port)).c_str(), target);
        while (!shutdown_requested()) {
            fd_set ready_sockets;
            FD_ZERO(&ready_sockets);
            FD_SET(listener, &ready_sockets);
            timeval timeout{0, 250000};
            const auto ready = select(static_cast<int>(listener + 1), &ready_sockets, nullptr, nullptr, &timeout);
            if (ready <= 0) continue;
            const auto client = ::accept(listener, nullptr, nullptr);
            if (client == invalid_gateway_socket) continue;
            {
                std::lock_guard lock(clients_mutex);
                active_sockets.insert(client);
                ++active_clients;
            }
            std::thread([this, client] { serve_client(client); }).detach();
        }
        close_gateway_socket(listener);
        {
            std::lock_guard lock(clients_mutex);
            for (const auto client : active_sockets) {
#ifdef _WIN32
                ::shutdown(client, SD_BOTH);
#else
                ::shutdown(client, SHUT_RDWR);
#endif
            }
        }
        std::unique_lock lock(clients_mutex);
        clients_finished.wait(lock, [this] { return active_clients == 0; });
    }

    /// HTTP 下单吃掉了网关的挂单时，也要给挂单方补发成交流水
    void notify_external_execution(const ExecutionReport &report) {
        std::lock_guard lock(orders_mutex);
        for (const auto &trade : report.trades) {
            if (trade.type != EventType::trade) continue;
            auto maker = orders.find(trade.matched_order_id);
            if (maker == orders.end()) continue;
            maker->second.filled += trade.size;
            maker->second.leaves = std::max<Size>(0, maker->second.command.size - maker->second.filled);
            if (auto session = maker->second.session.lock()) {
                if (protocol == "szse") {
                    send_frame(session, 200115,
                               szse_execution_report_body(maker->second, maker->second.report_index++,
                                                          trade.price, trade.size, maker->second.leaves,
                                                          maker->second.filled,
                                                          static_cast<std::int64_t>(maker->second.transact_time)));
                } else {
                    send_frame(session, 103,
                               sse_report_body(maker->second, maker->second.report_index++, trade.price,
                                               trade.size, maker->second.leaves));
                }
            }
        }
    }

private:
    void send_frame(const std::shared_ptr<ClientSession> &session, std::uint32_t type,
                    std::span<const std::uint8_t> body) {
        const auto sequence = session->out_sequence.fetch_add(1);
        session->send(protocol == "szse" ? protocol::encode_szse_frame(type, body)
                                         : protocol::encode_sse_frame(type, sequence, body));
    }

    void serve_client(GatewaySocket socket) {
        auto session = std::make_shared<ClientSession>(socket);
#ifdef _WIN32
        const DWORD receive_timeout = 1000;
        setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO,
                   reinterpret_cast<const char *>(&receive_timeout), sizeof(receive_timeout));
        setsockopt(socket, SOL_SOCKET, SO_SNDTIMEO,
                   reinterpret_cast<const char *>(&receive_timeout), sizeof(receive_timeout));
#else
        const timeval receive_timeout{1, 0};
        setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO, &receive_timeout, sizeof(receive_timeout));
        setsockopt(socket, SOL_SOCKET, SO_SNDTIMEO, &receive_timeout, sizeof(receive_timeout));
#endif
        std::thread writer([&] { session->write_loop(); });
        std::vector<std::uint8_t> buffer;
        std::uint8_t chunk[4096];
        auto last_activity = std::chrono::steady_clock::now();
        while (true) {
            const auto received = ::recv(socket, reinterpret_cast<char *>(chunk), sizeof(chunk), 0);
            if (received <= 0) {
#ifdef _WIN32
                if (WSAGetLastError() == WSAETIMEDOUT &&
                    std::chrono::steady_clock::now() - last_activity <
                        std::chrono::seconds(session->heartbeat_seconds + (protocol == "szse" ? 0 : 1)))
                    continue;
#else
                if ((errno == EAGAIN || errno == EWOULDBLOCK) &&
                    std::chrono::steady_clock::now() - last_activity <
                        std::chrono::seconds(session->heartbeat_seconds + (protocol == "szse" ? 0 : 1)))
                    continue;
#endif
                break;
            }
            last_activity = std::chrono::steady_clock::now();
            buffer.insert(buffer.end(), chunk, chunk + received);
            bool close_after_message = false;
            try {
                while (true) {
                    Frame frame;
                    const bool complete = protocol == "szse" ? protocol::decode_szse_frame(buffer, frame)
                                                             : protocol::decode_sse_frame(buffer, frame);
                    if (!complete) break;
                    if (!process_message(session, frame)) {
                        close_after_message = true;
                        break;
                    }
                }
            } catch (const std::exception &) {
                break;
            }
            if (close_after_message) break;
        }
        session->finish();
        writer.join();
        {
            std::lock_guard lock(clients_mutex);
            active_sockets.erase(socket);
            --active_clients;
        }
        clients_finished.notify_all();
    }

    bool process_message(const std::shared_ptr<ClientSession> &session, const Frame &frame) {
        std::unique_lock lock(orders_mutex);
        if (protocol == "szse") return process_szse(session, frame, lock);
        return process_sse(session, frame, lock);
    }

    bool process_sse(const std::shared_ptr<ClientSession> &session, const Frame &frame,
                     std::unique_lock<std::mutex> &lock) {
        // 序列号严格递增：回退/重复说明对端状态错乱，直接断开
        if (frame.sequence > 0) {
            if (frame.sequence <= session->last_in_sequence) {
                log_message("warn", "入站序列号回退/重复，断开会话", "sim.gateway.sse.session");
                return false;
            }
            session->last_in_sequence = frame.sequence;
        }
        std::size_t offset = 0;
        const std::span<const std::uint8_t> body(frame.body);
        if (frame.type == 40) {
            const auto sender = code_from_frame(body, offset, 32);
            const auto target = code_from_frame(body, offset, 32);
            const auto interval = static_cast<std::uint16_t>(protocol::get_unsigned(body, offset, 2));
            const auto version = code_from_frame(body, offset, 8);
            const auto date = static_cast<std::uint32_t>(protocol::get_unsigned(body, offset, 4));
            const auto queue = static_cast<std::uint32_t>(protocol::get_unsigned(body, offset, 4));
            session->logged_on = true;
            session->heartbeat_seconds = interval == 0 ? 30 : interval;
            send_frame(session, 40, sse_logon_body(target, sender, interval, version, date, queue));
            return true;
        }
        if (frame.type == 33) {
            send_frame(session, 33, sse_heartbeat_body());
            return true;
        }
        if (frame.type == 41) {
            send_frame(session, 41, sse_logout_body());
            return false;
        }
        if (frame.type == 58) {
            OrderMeta meta;
            meta.biz_id = static_cast<std::uint32_t>(protocol::get_unsigned(body, offset, 4));
            meta.pbu = code_from_frame(body, offset, 8);
            meta.client_order_id = code_from_frame(body, offset, 10);
            meta.symbol_text = code_from_frame(body, offset, 12);
            meta.account_text = code_from_frame(body, offset, 13);
            meta.owner_type = std::to_string(protocol::get_unsigned(body, offset, 1));
            meta.side_text = code_from_frame(body, offset, 1);
            meta.command.price = protocol::get_signed(body, offset, 8);
            meta.command.size = protocol::get_signed(body, offset, 8);
            meta.order_type_text = code_from_frame(body, offset, 1);
            meta.tif = code_from_frame(body, offset, 1);
            meta.transact_time = protocol::get_unsigned(body, offset, 8);
            meta.credit_tag = code_from_frame(body, offset, 2);
            meta.clearing_firm = code_from_frame(body, offset, 8);
            meta.branch_id = code_from_frame(body, offset, 8);
            meta.user_info = code_from_frame(body, offset, 32);
            const auto id = numeric_reference(meta.client_order_id);
            const auto uid = parse_integer<UserId>(meta.account_text);
            const auto symbol = parse_integer<SymbolId>(meta.symbol_text);
            meta.command.uid = uid.value_or(0);
            meta.command.order_id = id.value_or(0);
            meta.command.symbol = symbol.value_or(0);
            meta.command.side = meta.side_text == "1" ? Side::bid : Side::ask;
            meta.command.reserve_price = meta.command.price;
            if (meta.tif == "1") meta.command.type = OrderType::ioc;
            else if (meta.tif == "2") meta.command.type = OrderType::fok;
            else meta.command.type = OrderType::gtc;
            meta.trade_date = date_from_timestamp(meta.transact_time);
            meta.session = session;
            if (!session->logged_on) {
                send_frame(session, 204, sse_order_reject_body(meta, 1008));
                return false;
            }
            std::uint32_t rejection = 0;
            if (!id || !uid || !symbol || (meta.side_text != "1" && meta.side_text != "2")) rejection = 1007;
            else if (meta.command.size <= 0) rejection = 1004;
            else if (meta.command.price <= 0) rejection = 1007;
            else if ((meta.order_type_text != "1" && meta.order_type_text != "2") ||
                     (meta.tif != "0" && meta.tif != "1" && meta.tif != "2")) rejection = 1999;
            if (rejection != 0) {
                send_frame(session, 204, sse_order_reject_body(meta, rejection));
                return true;
            }
            if (orders.contains(meta.command.order_id)) {
                send_frame(session, 204, sse_order_reject_body(meta, 1006));
                return true;
            }
            const auto id_value = meta.command.order_id;
            orders.emplace(id_value, meta);
            register_gateway_order(id_value);
            log_message("info", ("SSE 委托 order_id=" + std::to_string(id_value)).c_str(), "sim.gateway.sse");
            ExecutionReport result;
            lock.unlock();
            try {
                result = process_order(meta.command);
            } catch (...) {
                lock.lock();
                send_frame(session, 204, sse_order_reject_body(meta, 1999));
                orders.erase(id_value);
                erase_gateway_order(id_value);
                return true;
            }
            lock.lock();
            if (!result.accepted) {
                send_frame(session, 204, sse_order_reject_body(meta, reason_for(result.result_code)));
                if (result.result_code == ResultCode::duplicate_order_id) {
                    orders.erase(id_value);
                    erase_gateway_order(id_value);
                }
                return true;
            }
            meta.leaves = meta.command.size;
            meta.filled = 0;
            send_frame(session, 32, sse_confirm_body(meta, meta.confirm_index++, "0", "0", meta.command.size));
            for (const auto &trade : result.trades) {
                if (trade.type != EventType::trade) {
                    meta.leaves = std::max<Size>(0, meta.leaves - trade.size);
                    continue;
                }
                meta.leaves = std::max<Size>(0, meta.leaves - trade.size);
                send_frame(session, 103,
                           sse_report_body(meta, meta.report_index++, trade.price, trade.size, meta.leaves));
                auto maker = orders.find(trade.matched_order_id);
                if (maker != orders.end()) {
                    maker->second.filled += trade.size;
                    maker->second.leaves =
                        std::max<Size>(0, maker->second.command.size - maker->second.filled);
                    if (auto maker_session = maker->second.session.lock()) {
                        send_frame(maker_session, 103,
                                   sse_report_body(maker->second, maker->second.report_index++, trade.price,
                                                   trade.size, maker->second.leaves));
                    }
                }
            }
            if (auto current = orders.find(id_value); current != orders.end()) current->second = meta;
            return true;
        }
        if (frame.type == 61) {
            const auto biz_id = static_cast<std::uint32_t>(protocol::get_unsigned(body, offset, 4));
            const auto pbu = code_from_frame(body, offset, 8);
            const auto cancel_id = code_from_frame(body, offset, 10);
            const auto symbol_text = code_from_frame(body, offset, 12);
            const auto account_text = code_from_frame(body, offset, 13);
            (void)protocol::get_unsigned(body, offset, 1);
            (void)code_from_frame(body, offset, 1);
            const auto original_id_text = code_from_frame(body, offset, 10);
            const auto transact_time = protocol::get_unsigned(body, offset, 8);
            const auto branch = code_from_frame(body, offset, 8);
            const auto user_info = code_from_frame(body, offset, 32);
            const auto id = numeric_reference(original_id_text);
            const auto uid = parse_integer<UserId>(account_text);
            const auto symbol = parse_integer<SymbolId>(symbol_text);
            auto found = id ? orders.find(*id) : orders.end();
            if (!session->logged_on) {
                OrderMeta meta;
                meta.biz_id = biz_id;
                meta.pbu = pbu;
                meta.client_order_id = cancel_id;
                meta.symbol_text = symbol_text;
                meta.account_text = account_text;
                meta.branch_id = branch;
                meta.user_info = user_info;
                meta.transact_time = transact_time;
                meta.trade_date = date_from_timestamp(transact_time);
                send_frame(session, 59, sse_cancel_reject_body(meta, 0, 1008, original_id_text));
                return false;
            }
            if (!id || !uid || !symbol || found == orders.end()) {
                OrderMeta meta;
                meta.biz_id = biz_id;
                meta.pbu = pbu;
                meta.client_order_id = cancel_id;
                meta.symbol_text = symbol_text;
                meta.account_text = account_text;
                meta.branch_id = branch;
                meta.user_info = user_info;
                meta.transact_time = transact_time;
                meta.trade_date = date_from_timestamp(transact_time);
                send_frame(session, 59,
                           sse_cancel_reject_body(meta, 0, !id || !uid || !symbol ? 1007 : 1005,
                                                  original_id_text));
                return true;
            }
            const auto original_order = found->second;
            CancelReport result;
            lock.unlock();
            try {
                result = process_cancel(*uid, *id, *symbol);
            } catch (...) {
                lock.lock();
                return true;
            }
            lock.lock();
            if (result.accepted) {
                auto current = orders.find(*id);
                if (current == orders.end()) return true;
                auto &meta = current->second;
                const auto previous_leaves = meta.leaves;
                meta.leaves = 0;
                meta.transact_time = transact_time;
                meta.user_info = user_info;
                send_frame(session, 32,
                           sse_confirm_body(meta, meta.confirm_index++, "4", "4", 0, previous_leaves, 0,
                                             original_id_text));
            } else {
                OrderMeta meta = original_order;
                meta.biz_id = biz_id;
                meta.pbu = pbu;
                meta.client_order_id = cancel_id;
                meta.transact_time = transact_time;
                meta.trade_date = date_from_timestamp(transact_time);
                send_frame(session, 59,
                           sse_cancel_reject_body(meta, 0, reason_for(result.result_code), original_id_text));
            }
            return true;
        }
        return true;
    }

    bool process_szse(const std::shared_ptr<ClientSession> &session, const Frame &frame,
                      std::unique_lock<std::mutex> &lock) {
        std::size_t offset = 0;
        const std::span<const std::uint8_t> body(frame.body);
        if (frame.type == 1) {
            const auto sender = code_from_frame(body, offset, 20);
            const auto target = code_from_frame(body, offset, 20);
            const auto interval = static_cast<std::int32_t>(protocol::get_signed(body, offset, 4));
            const auto password = code_from_frame(body, offset, 16);
            const auto version = code_from_frame(body, offset, 32);
            session->logged_on = true;
            session->heartbeat_seconds =
                interval == 0 ? 30 : std::abs(static_cast<std::int64_t>(interval));
            send_frame(session, 1, szse_logon_body(target, sender, interval, password, version));
            return true;
        }
        if (frame.type == 3) {
            send_frame(session, 3, {});
            return true;
        }
        if (frame.type == 2) {
            send_frame(session, 2, szse_logout_body());
            return false;
        }
        if (frame.type == 190007) return handle_szse_cancel(session, body, lock);
        if (!is_szse_new_order(frame.type)) return true;

        OrderMeta meta;
        meta.appl_id = code_from_frame(body, offset, 3);
        meta.pbu = code_from_frame(body, offset, 6);
        meta.symbol_text = code_from_frame(body, offset, 8);
        meta.security_id_source = code_from_frame(body, offset, 4);
        meta.owner_type = std::to_string(protocol::get_unsigned(body, offset, 2));
        meta.clearing_firm = code_from_frame(body, offset, 2);
        meta.transact_time = static_cast<std::uint64_t>(protocol::get_signed(body, offset, 8));
        meta.user_info = code_from_frame(body, offset, 8);
        meta.client_order_id = code_from_frame(body, offset, 10);
        meta.account_text = code_from_frame(body, offset, 12);
        meta.branch_id = code_from_frame(body, offset, 4);
        meta.order_restrictions = code_from_frame(body, offset, 4);
        meta.side_text = code_from_frame(body, offset, 1);
        meta.order_type_text = code_from_frame(body, offset, 1);
        meta.command.size = protocol::get_signed(body, offset, 8);
        meta.command.price = protocol::get_signed(body, offset, 8);
        // ApplExtend 长度随 ApplID 变化，撮合只使用顶层公共字段
        const auto uid = parse_integer<UserId>(meta.account_text);
        const auto symbol = parse_integer<SymbolId>(meta.symbol_text);
        meta.command.uid = uid.value_or(0);
        meta.command.symbol = symbol.value_or(0);
        meta.command.side = meta.side_text == "1" ? Side::bid : Side::ask;
        meta.command.reserve_price = meta.command.price;
        meta.command.type = OrderType::gtc;
        meta.trade_date = date_from_timestamp(meta.transact_time);
        const auto id = numeric_reference(meta.client_order_id);
        meta.command.order_id = id.value_or(0);
        meta.session = session;
        std::uint16_t rejection = 0;
        if (!id || !uid || !symbol || (meta.side_text != "1" && meta.side_text != "2")) rejection = 1007;
        else if (meta.command.size <= 0) rejection = 1004;
        else if (meta.command.price <= 0) rejection = 1007;
        if (rejection != 0) {
            send_frame(session, 4,
                       szse_business_reject(meta.appl_id, static_cast<std::int64_t>(meta.transact_time),
                                            meta.pbu, meta.symbol_text, meta.security_id_source,
                                            meta.client_order_id, rejection, ""));
            return true;
        }
        if (orders.contains(meta.command.order_id)) {
            send_frame(session, 4,
                       szse_business_reject(meta.appl_id, static_cast<std::int64_t>(meta.transact_time),
                                            meta.pbu, meta.symbol_text, meta.security_id_source,
                                            meta.client_order_id, 1006, "DuplicateOrderId"));
            return true;
        }
        const auto id_value = meta.command.order_id;
        orders.emplace(id_value, meta);
        register_gateway_order(id_value);
        log_message("info", ("SZSE 委托 order_id=" + std::to_string(id_value)).c_str(), "sim.gateway.szse");
        ExecutionReport result;
        lock.unlock();
        try {
            result = process_order(meta.command);
        } catch (...) {
            lock.lock();
            send_frame(session, 4,
                       szse_business_reject(meta.appl_id, static_cast<std::int64_t>(meta.transact_time),
                                            meta.pbu, meta.symbol_text, meta.security_id_source,
                                            meta.client_order_id, 1999, "Internal"));
            orders.erase(id_value);
            erase_gateway_order(id_value);
            return true;
        }
        lock.lock();
        if (!result.accepted) {
            send_frame(session, 4,
                       szse_business_reject(meta.appl_id, static_cast<std::int64_t>(meta.transact_time),
                                            meta.pbu, meta.symbol_text, meta.security_id_source,
                                            meta.client_order_id, reason_for(result.result_code),
                                            reject_text_for(result.result_code)));
            if (result.result_code == ResultCode::duplicate_order_id) {
                orders.erase(id_value);
                erase_gateway_order(id_value);
            }
            return true;
        }
        meta.filled = 0;
        meta.leaves = meta.command.size;
        send_frame(session, 200102,
                   szse_confirm_body(meta, static_cast<std::int64_t>(meta.confirm_index++), "0", "0",
                                     meta.command.size, 0, static_cast<std::int64_t>(meta.transact_time)));
        for (const auto &trade : result.trades) {
            if (trade.type != EventType::trade) {
                meta.leaves = std::max<Size>(0, meta.leaves - trade.size);
                continue;
            }
            meta.filled += trade.size;
            meta.leaves = std::max<Size>(0, meta.command.size - meta.filled);
            send_frame(session, 200115,
                       szse_execution_report_body(meta, static_cast<std::int64_t>(meta.report_index++),
                                                  trade.price, trade.size, meta.leaves, meta.filled,
                                                  static_cast<std::int64_t>(meta.transact_time)));
            auto maker = orders.find(trade.matched_order_id);
            if (maker != orders.end()) {
                maker->second.filled += trade.size;
                maker->second.leaves = std::max<Size>(0, maker->second.command.size - maker->second.filled);
                if (auto maker_session = maker->second.session.lock())
                    send_frame(maker_session, 200115,
                               szse_execution_report_body(maker->second,
                                                          static_cast<std::int64_t>(maker->second.report_index++),
                                                          trade.price, trade.size, maker->second.leaves,
                                                          maker->second.filled,
                                                          static_cast<std::int64_t>(maker->second.transact_time)));
            }
        }
        if (auto current = orders.find(id_value); current != orders.end()) current->second = meta;
        return true;
    }

    bool handle_szse_cancel(const std::shared_ptr<ClientSession> &session,
                            std::span<const std::uint8_t> body, std::unique_lock<std::mutex> &lock) {
        std::size_t offset = 0;
        const auto appl_id = code_from_frame(body, offset, 3);
        const auto pbu = code_from_frame(body, offset, 6);
        const auto symbol = code_from_frame(body, offset, 8);
        const auto source = code_from_frame(body, offset, 4);
        const auto owner_type = protocol::get_unsigned(body, offset, 2);
        const auto clearing_firm = code_from_frame(body, offset, 2);
        const auto transact_time = protocol::get_signed(body, offset, 8);
        const auto user_info = code_from_frame(body, offset, 8);
        const auto cancel_id = code_from_frame(body, offset, 10);
        const auto original_id = code_from_frame(body, offset, 10);
        const auto side = code_from_frame(body, offset, 1);
        (void)code_from_frame(body, offset, 16);
        (void)protocol::get_signed(body, offset, 8);
        const auto id = numeric_reference(original_id);
        const auto symbol_id = parse_integer<SymbolId>(symbol);
        auto found = id ? orders.find(*id) : orders.end();
        if (!id || !symbol_id || found == orders.end()) {
            OrderMeta meta;
            meta.appl_id = appl_id;
            meta.pbu = pbu;
            meta.symbol_text = symbol;
            meta.security_id_source = source;
            meta.owner_type = std::to_string(owner_type);
            meta.clearing_firm = clearing_firm;
            meta.user_info = user_info;
            meta.side_text = side;
            send_frame(session, 290008,
                       szse_cancel_reject(meta, cancel_id, original_id, transact_time,
                                          !id || !symbol_id ? 1007 : 1005));
            return true;
        }
        const auto original_order = found->second;
        CancelReport result;
        lock.unlock();
        try {
            result = process_cancel(found->second.command.uid, *id, *symbol_id);
        } catch (...) {
            lock.lock();
            return true;
        }
        lock.lock();
        if (!result.accepted) {
            auto meta = original_order;
            meta.appl_id = appl_id;
            meta.pbu = pbu;
            meta.clearing_firm = clearing_firm;
            meta.owner_type = std::to_string(owner_type);
            send_frame(session, 290008,
                       szse_cancel_reject(meta, cancel_id, original_id, transact_time,
                                          reason_for(result.result_code)));
            return true;
        }
        auto current = orders.find(*id);
        if (current == orders.end()) return true;
        auto &meta = current->second;
        meta.leaves = 0;
        send_frame(session, 200102,
                   szse_confirm_body(meta, static_cast<std::int64_t>(meta.confirm_index++), "4", "4", 0,
                                     meta.filled, transact_time, original_id));
        return true;
    }

    std::string protocol;
    std::uint16_t port{};
    std::mutex orders_mutex;
    std::mutex clients_mutex;
    std::condition_variable clients_finished;
    std::unordered_set<GatewaySocket> active_sockets;
    std::size_t active_clients{};
    std::unordered_map<OrderId, OrderMeta> orders;
    std::deque<OrderId> registry_order;
    Gateway::OrderProcessor process_order;
    Gateway::CancelProcessor process_cancel;

    void register_gateway_order(OrderId order_id) {
        registry_order.push_back(order_id);
        while (registry_order.size() > 100'000) {
            const auto oldest = registry_order.front();
            registry_order.pop_front();
            if (oldest != order_id) orders.erase(oldest);
        }
    }

    void erase_gateway_order(OrderId order_id) {
        registry_order.erase(std::remove(registry_order.begin(), registry_order.end(), order_id),
                             registry_order.end());
    }
};

Gateway::Gateway(std::string protocol, std::uint16_t port, OrderProcessor order_processor,
                 CancelProcessor cancel_processor)
    : protocol_(std::move(protocol)), port_(port),
      impl_(std::make_unique<Impl>(protocol_, port_, std::move(order_processor),
                                   std::move(cancel_processor))) {}

Gateway::~Gateway() = default;

void Gateway::run() {
    impl_->run();
}

void Gateway::notify_external_execution(const ExecutionReport &report) {
    impl_->notify_external_execution(report);
}

} // namespace sim
