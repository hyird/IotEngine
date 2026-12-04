#pragma once

#include <spdlog/spdlog.h>
#include <sstream>
#include <utility>

namespace service::utils {

class LogLine final {
  public:
    explicit LogLine(spdlog::level::level_enum level) noexcept : level_(level) {}

    ~LogLine() {
        try {
            spdlog::log(level_, "{}", output_.str());
        } catch (...) {
        }
    }

    LogLine(const LogLine&) = delete;
    LogLine& operator=(const LogLine&) = delete;
    LogLine(LogLine&&) = delete;
    LogLine& operator=(LogLine&&) = delete;

    template <typename T>
    LogLine& operator<<(T&& value) {
        output_ << std::forward<T>(value);
        return *this;
    }

  private:
    spdlog::level::level_enum level_;
    std::ostringstream output_;
};

struct LogVoidify final {
    void operator&(const LogLine&) const noexcept {}
};

} // namespace service::utils

#define LOG_AT_LEVEL(level) \
    !::spdlog::should_log(level) ? (void)0 : ::service::utils::LogVoidify() & ::service::utils::LogLine(level)

#define LOG_TRACE LOG_AT_LEVEL(::spdlog::level::trace)
#define LOG_DEBUG LOG_AT_LEVEL(::spdlog::level::debug)
#define LOG_INFO LOG_AT_LEVEL(::spdlog::level::info)
#define LOG_WARN LOG_AT_LEVEL(::spdlog::level::warn)
#define LOG_ERROR LOG_AT_LEVEL(::spdlog::level::err)
