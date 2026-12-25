#pragma once

#include <chrono>
#include <cstddef>
#include <string>
#include <string_view>

namespace service::utils {

[[nodiscard]] std::string trim(std::string_view input);

[[nodiscard]] std::string sanitize(std::string_view value, std::size_t maximum = 1000);

[[nodiscard]] std::chrono::seconds parsePositiveDuration(std::string_view value, std::string_view name);

} // namespace service::utils
