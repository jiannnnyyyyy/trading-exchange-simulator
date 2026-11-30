#pragma once

#include <initializer_list>
#include <string_view>

namespace sim {

void install_shutdown_handlers();
void request_shutdown();
bool shutdown_requested();

void configure_logging(const char* configured_level, const char* environment_level);
void log_message(const char* level, const char* message,
                 const char* target = "sim",
                 std::initializer_list<std::string_view> fields = {});

} // namespace sim
