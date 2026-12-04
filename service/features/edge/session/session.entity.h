#pragma once

#include <charconv>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include <ruvia/model_value.h>

namespace service::edge::session_state {

// Redis String service::message::edge::sessionKey 存储 epoch 与连接所属 Worker；
// 有序集合维护过期索引。固定 Hash ORM 无法映射该字符串格式及跨键原子更新，service 使用以下映射。
inline constexpr std::string_view kDeadlines = "iot:edge:session-deadlines";

struct State final {
    std::uint64_t epoch{};
    std::size_t workerIndex{};
    std::string instanceId;
};

inline std::string value(std::uint64_t epoch, std::size_t workerIndex, std::string_view instance) {
    return std::to_string(epoch) + "|" + std::to_string(workerIndex) + "|" + std::string(instance);
}

template <typename Integer>
bool parseInteger(std::string_view value, Integer& result) {
    if (value.empty()) {
        return false;
    }
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    return parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size();
}

inline std::optional<State> parse(std::string_view state) {
    const auto firstSeparator = state.find('|');
    const auto secondSeparator = firstSeparator == std::string_view::npos
        ? std::string_view::npos
        : state.find('|', firstSeparator + 1);
    if (firstSeparator == std::string_view::npos || firstSeparator == 0 ||
        secondSeparator == std::string_view::npos ||
        secondSeparator == firstSeparator + 1 || secondSeparator + 1 >= state.size()) {
        return std::nullopt;
    }
    State result;
    result.instanceId = state.substr(secondSeparator + 1);
    if (!ruvia::uuid::try_parse(result.instanceId)) {
        return std::nullopt;
    }
    if (!parseInteger(state.substr(0, firstSeparator), result.epoch) ||
        !parseInteger(state.substr(firstSeparator + 1, secondSeparator - firstSeparator - 1), result.workerIndex)) {
        return std::nullopt;
    }
    return result;
}

inline std::optional<std::size_t> workerIndex(std::string_view state) {
    const auto parsed = parse(state);
    return parsed ? std::optional<std::size_t>(parsed->workerIndex) : std::nullopt;
}

} // namespace service::edge::session_state
