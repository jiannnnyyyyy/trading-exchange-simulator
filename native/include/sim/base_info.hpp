#pragma once

#include "sim/types.hpp"

#include <string>
#include <unordered_map>
#include <vector>

namespace sim {

struct InitialBalance {
    UserId uid{};
    Currency currency{};
    std::int64_t amount{};
};

std::vector<SymbolSpec> load_symbol_info(const std::string& path);
std::vector<InitialBalance> load_account_info(const std::string& path);

} // namespace sim
