#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/decimal_text.h>
#include <ruvia/model_scalars.h>

#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"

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
    std::string output;
    output.reserve(ruvia::decimal_size(epoch) + ruvia::decimal_size(workerIndex) + 2 + instance.size());
    ruvia::append_decimal(output, epoch);
    output.push_back('|');
    ruvia::append_decimal(output, workerIndex);
    output.push_back('|');
    output.append(instance);
    return output;
}

inline std::optional<State> parse(std::string_view state) {
    const auto firstSeparator = state.find('|');
    if (firstSeparator == std::string_view::npos) {
        return std::nullopt;
    }
    const auto secondSeparator = state.find('|', firstSeparator + 1);
    if (secondSeparator == std::string_view::npos) {
        return std::nullopt;
    }
    const auto epoch = ruvia::parse_integer<std::uint64_t>(state.substr(0, firstSeparator));
    const auto worker = ruvia::parse_integer<std::size_t>(state.substr(firstSeparator + 1, secondSeparator - firstSeparator - 1));
    const auto instance = state.substr(secondSeparator + 1);
    if (!epoch || !worker || !ruvia::uuid::try_parse(instance)) {
        return std::nullopt;
    }
    return State{ *epoch, *worker, std::string(instance) };
}

inline std::optional<std::size_t> workerIndex(std::string_view state) {
    const auto parsed = parse(state);
    return parsed ? std::optional<std::size_t>(parsed->workerIndex) : std::nullopt;
}

} // namespace service::edge::session_state
