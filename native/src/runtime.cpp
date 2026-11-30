#include "sim/runtime.hpp"

#include <atomic>
#include <algorithm>
#include <cctype>
#include <csignal>
#include <iostream>
#include <mutex>
#include <regex>
#include <string>
#include <string_view>
#include <vector>

namespace sim {
namespace {

std::atomic_bool stopping{};
std::mutex log_mutex;
int minimum_level{2};
struct LogDirective {
    std::string target;
    std::vector<std::string> fields;
    int level{};
};
std::vector<LogDirective> directives;

int level_value(std::string level) {
    std::transform(level.begin(), level.end(), level.begin(),
        [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
    if (level == "trace" || level == "5") return 0;
    if (level == "debug" || level == "4") return 1;
    if (level == "info" || level == "3") return 2;
    if (level == "warn" || level == "2") return 3;
    if (level == "error" || level == "1") return 4;
    if (level == "off" || level == "0") return 5;
    return -1;
}

bool parse_filter(std::string_view filter, bool strict, std::vector<LogDirective>& parsed) {
    while (!filter.empty()) {
        const auto comma = filter.find(',');
        auto entry = filter.substr(0, comma);
        filter = comma == std::string_view::npos ? std::string_view{} : filter.substr(comma + 1);
        if (entry.empty()) continue;
        const auto start = entry.find_first_not_of(" \t\r\n");
        if (start != std::string_view::npos)
            entry = entry.substr(start, entry.find_last_not_of(" \t\r\n") - start + 1);
        const auto bracket = entry.find('[');
        const auto equal = entry.find('=');
        LogDirective directive;
        directive.level = 0;
        bool valid = true;
        bool span_filter = false;
        if (bracket != std::string_view::npos && bracket < equal) {
            directive.target = entry.substr(0, bracket);
            const auto close = entry.rfind(']');
            valid = close != std::string_view::npos && close > bracket;
            if (valid) {
                const auto span = entry.substr(bracket + 1, close - bracket - 1);
                const auto brace = span.find('{');
                span_filter = true;
                if (brace != std::string_view::npos) {
                    const auto field = span.substr(brace + 1, span.size() - brace - 2);
                    valid = span.ends_with('}') && !field.empty();
                    const auto value = field.find('=');
                    if (valid && value != std::string_view::npos) {
                        try { std::regex(std::string(field.substr(value + 1))); }
                        catch (const std::regex_error&) { valid = false; }
                    } else if (valid && brace == 0) {
                        span_filter = false;
                        directive.fields.emplace_back(field);
                    }
                }
                const auto suffix = entry.substr(close + 1);
                if (!suffix.empty()) {
                    if (suffix.front() != '=') valid = false;
                    else if (suffix.size() > 1) directive.level = level_value(std::string(suffix.substr(1)));
                }
            }
        } else if (equal != std::string_view::npos) {
            directive.target = entry.substr(0, equal);
            if (equal + 1 < entry.size())
                directive.level = level_value(std::string(entry.substr(equal + 1)));
        } else {
            const auto level = level_value(std::string(entry));
            if (level >= 0) directive.level = level;
            else directive.target = entry;
        }
        if (!entry.empty() && entry.front() != '[') {
            const auto first = static_cast<unsigned char>(entry.front());
            valid = valid && (std::isalnum(first) || first >= 128 || first == '_' ||
                              first == '-' || first == ':');
        }
        if (!valid || directive.level < 0) {
            if (strict) return false;
            std::cerr << "ignoring `" << entry << "`: invalid filter directive\n";
        } else if (!span_filter) {
            parsed.push_back(std::move(directive));
        }
    }
    return true;
}

void signal_handler(int) {
    stopping.store(true, std::memory_order_relaxed);
}

} // namespace

void install_shutdown_handlers() {
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);
#ifdef SIGBREAK
    std::signal(SIGBREAK, signal_handler);
#endif
}

void request_shutdown() { stopping.store(true, std::memory_order_relaxed); }

bool shutdown_requested() { return stopping.load(std::memory_order_relaxed); }

void configure_logging(const char* configured_level, const char* environment_level) {
    std::lock_guard lock(log_mutex);
    directives.clear();
    minimum_level = 4;
    if (environment_level == nullptr || !parse_filter(environment_level, true, directives)) {
        directives.clear();
        parse_filter(configured_level == nullptr ? "info" : configured_level, false, directives);
    }
}

void log_message(const char* level, const char* message, const char* target,
                 std::initializer_list<std::string_view> fields) {
    const int value = level_value(level);
    std::lock_guard lock(log_mutex);
    int threshold = minimum_level;
    std::pair<std::size_t, std::size_t> best_match{};
    for (const auto& directive : directives) {
        const auto specificity = std::pair(directive.target.size(), directive.fields.size());
        if (specificity < best_match) continue;
        const bool matches = std::string_view(target).starts_with(directive.target) &&
            std::all_of(directive.fields.begin(), directive.fields.end(), [&](const auto& field) {
                return std::find(fields.begin(), fields.end(), field) != fields.end();
            });
        if (matches) {
            threshold = directive.level;
            best_match = specificity;
        }
    }
    if (value < threshold) return;
    std::clog << level << " target=" << target << ' ' << message << std::endl;
}

} // namespace sim
