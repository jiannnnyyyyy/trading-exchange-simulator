#include "sim/base_info.hpp"

#include <fstream>
#include <charconv>
#include <stdexcept>
#include <string_view>
#include <unordered_set>

namespace sim {
namespace {

std::string_view trim(std::string_view text) {
    const auto start = text.find_first_not_of(" \t\r\n\v\f");
    if (start == std::string_view::npos) return {};
    return text.substr(start, text.find_last_not_of(" \t\r\n\v\f") - start + 1);
}

std::vector<std::string_view> split_csv(std::string_view line, std::size_t count,
                                       const std::string& path, std::size_t row) {
    std::vector<std::string_view> fields;
    while (true) {
        const auto separator = line.find(',');
        fields.push_back(trim(line.substr(0, separator)));
        if (separator == std::string_view::npos) break;
        line.remove_prefix(separator + 1);
    }
    if (fields.size() != count)
        throw std::runtime_error(path + ":" + std::to_string(row) + " 列数应为 " + std::to_string(count));
    return fields;
}

template <typename T>
T parse_number(std::string_view text, const char* field, std::size_t row) {
    if (text.starts_with('+') && text.size() > 1 &&
        text[1] >= '0' && text[1] <= '9') text.remove_prefix(1);
    T number{};
    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), number);
    if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size())
        throw std::runtime_error("CSV 第 " + std::to_string(row) + " 行字段 " + field + " 非法");
    return number;
}

bool skip_row(std::string_view line, std::string_view header) {
    line = trim(line);
    return line.empty() || line.starts_with('#') || line.starts_with("//") || line.starts_with(header);
}

} // namespace

std::vector<SymbolSpec> load_symbol_info(const std::string& path) {
    std::ifstream input(path);
    if (!input) throw std::runtime_error("无法打开标的数据文件: " + path);
    std::string line;
    std::vector<SymbolSpec> symbols;
    std::unordered_set<SymbolId> seen;
    std::size_t line_number = 0;
    while (std::getline(input, line)) {
        ++line_number;
        if (skip_row(line, "symbolId")) continue;
        const auto row = split_csv(line, 10, path, line_number);
        SymbolSpec spec;
        spec.symbol_id = parse_number<SymbolId>(row[0], "symbolId", line_number);
        if (!seen.insert(spec.symbol_id).second)
            throw std::runtime_error("CSV 第 " + std::to_string(line_number) + " 行标的代码重复");
        if (row[1].size() != 1 || row[1][0] < '0' || row[1][0] > '3')
            throw std::runtime_error("CSV 第 " + std::to_string(line_number) + " 行标的类型非法");
        spec.symbol_type = row[1][0] - '0';
        spec.base_currency = parse_number<Currency>(row[2], "baseCurrency", line_number);
        spec.quote_currency = parse_number<Currency>(row[3], "quoteCurrency", line_number);
        spec.base_scale_k = parse_number<std::int64_t>(row[4], "baseScaleK", line_number);
        spec.quote_scale_k = parse_number<std::int64_t>(row[5], "quoteScaleK", line_number);
        spec.taker_fee = parse_number<std::int64_t>(row[6], "takerFee", line_number);
        spec.maker_fee = parse_number<std::int64_t>(row[7], "makerFee", line_number);
        spec.margin_buy = parse_number<std::int64_t>(row[8], "marginBuy", line_number);
        spec.margin_sell = parse_number<std::int64_t>(row[9], "marginSell", line_number);
        if (spec.base_currency <= 0 || spec.quote_currency <= 0 || spec.base_scale_k <= 0 ||
            spec.quote_scale_k <= 0)
            throw std::runtime_error("CSV 第 " + std::to_string(line_number) + " 行标的参数非法");
        symbols.push_back(spec);
    }
    return symbols;
}

std::vector<InitialBalance> load_account_info(const std::string& path) {
    std::ifstream input(path);
    if (!input) throw std::runtime_error("无法打开账户数据文件: " + path);
    std::string line;
    std::vector<InitialBalance> accounts;
    std::unordered_set<UserId> seen;
    std::size_t line_number = 0;
    while (std::getline(input, line)) {
        ++line_number;
        if (skip_row(line, "uid")) continue;
        const auto row = split_csv(line, 3, path, line_number);
        InitialBalance account;
        account.uid = parse_number<UserId>(row[0], "uid", line_number);
        account.currency = parse_number<Currency>(row[1], "currency", line_number);
        account.amount = parse_number<std::int64_t>(row[2], "amount", line_number);
        if (account.currency <= 0 || account.amount < 0 || !seen.insert(account.uid).second)
            throw std::runtime_error("CSV 第 " + std::to_string(line_number) + " 行账户非法或重复");
        accounts.push_back(account);
    }
    return accounts;
}

} // namespace sim
