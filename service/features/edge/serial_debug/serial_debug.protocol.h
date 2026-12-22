#pragma once

#include <cstdint>
#include <edge.pb.h>
#include <optional>
#include <string>
#include <string_view>

#include "service/common/edge/edge.message.h"

namespace service::edge::serial_debug {
namespace wire = ::iot::edge::v1;

bool validSettings(const wire::SerialSettings& settings);
std::optional<std::string> decodeHex(std::string_view hex);
std::optional<wire::SerialDebugRequest> decodeRequest(
    const service::message::serial_debug::Command& input,
    std::string_view path,
    std::uint64_t previous
);
std::string eventJson(const wire::SerialDebugEvent& event);
} // namespace service::edge::serial_debug
