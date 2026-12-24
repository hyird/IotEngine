#pragma once

#include <algorithm>
#include <memory>
#include <string_view>
#include <vector>

#include "service/common/telemetry/parsed.message.h"

namespace test {

inline service::message::ReportPtr report(std::string_view wire) {
    return std::make_shared<const service::message::PointReport>(ruvia::parse_json<service::message::PointReport>(wire).value());
}

inline bool samePackets(const service::message::RawPayloads& packets, const std::vector<service::message::PacketBytes>& expected) {
    return std::ranges::equal(packets, expected, [](const auto& packet, const auto& bytes) {
        return *packet == bytes;
    });
}

} // namespace test
