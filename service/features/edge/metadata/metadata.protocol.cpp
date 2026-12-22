#include "service/features/edge/metadata/metadata.protocol.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>

#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>

#include "service/common/telemetry/defaults.h"
#include "service/utils/number.h"

namespace service::edge::metadata {

namespace {

RUVIA_MODEL(StorageIntervalConfig, RUVIA_OPTIONAL_FIELD(storageIntervalSeconds, std::int64_t, RUVIA_NULLABLE));

void appendField(std::string& output, std::string_view value) {
    ruvia::append_decimal(output, value.size());
    output.push_back(':');
    output.append(value);
}

std::optional<std::string_view> takeField(std::string_view value, std::size_t& offset) noexcept {
    const auto colon = value.find(':', offset);
    if (colon == std::string_view::npos) {
        return std::nullopt;
    }
    const auto size = ruvia::parse_integer<std::size_t>(value.substr(offset, colon - offset));
    const auto begin = colon + 1;
    if (!size || *size > value.size() - begin) {
        return std::nullopt;
    }
    offset = begin + *size;
    return value.substr(begin, *size);
}

bool validStoragePolicy(std::string_view value) noexcept {
    return value == "report" || value == "change";
}

} // namespace

std::string encode(const Device& device) {
    std::string output;
    output.reserve(device.linkId.size() + device.deviceCode.size() + device.protocol.size() + 48);
    appendField(output, device.linkId);
    appendField(output, device.deviceCode);
    appendField(output, device.protocol);
    appendField(output, device.storagePolicy);
    std::array<char, ruvia::max_decimal_size> digits;
    appendField(output, ruvia::format_decimal(digits, device.onlineWindowMs));
    appendField(output, ruvia::format_decimal(digits, device.storageIntervalSeconds));
    return output;
}

std::optional<Device> decode(std::string_view value) {
    std::size_t offset{};
    const auto linkId = takeField(value, offset);
    const auto deviceCode = takeField(value, offset);
    const auto protocol = takeField(value, offset);
    const auto storagePolicy = takeField(value, offset);
    const auto onlineWindowMs = takeField(value, offset);
    if (!linkId || !deviceCode || !protocol || !storagePolicy || !onlineWindowMs) {
        return std::nullopt;
    }
    std::optional<std::int64_t> storageInterval = 0;
    if (offset != value.size()) {
        const auto field = takeField(value, offset);
        storageInterval = field ? ruvia::parse_integer<std::int64_t>(*field) : std::nullopt;
    }
    const auto online = ruvia::parse_integer<std::int64_t>(*onlineWindowMs);
    if (offset != value.size() || !validStoragePolicy(*storagePolicy) || !online || *online < 1000 || !storageInterval ||
        *storageInterval < 0 || *storageInterval > service::message::kStorageIntervalSecondsMaximum) {
        return std::nullopt;
    }
    return Device{ std::string(*linkId), std::string(*deviceCode), std::string(*protocol), std::string(*storagePolicy), *online, *storageInterval };
}

std::int64_t onlineWindowMilliseconds(std::int64_t seconds) noexcept {
    if (seconds < 1) {
        seconds = 300;
    }
    if (seconds > std::numeric_limits<std::int64_t>::max() / 1000) {
        return std::numeric_limits<std::int64_t>::max();
    }
    return seconds * 1000;
}

std::int64_t storageIntervalSeconds(std::string_view field) {
    const auto value = service::utils::parseInt64(field);
    return std::clamp<std::int64_t>(value.value_or(0), 0, service::message::kStorageIntervalSecondsMaximum);
}

std::int64_t storageIntervalSeconds(const ruvia::json_value& config) {
    const auto fields = config.get<StorageIntervalConfig>();
    const auto value = fields ? fields->get<"storageIntervalSeconds">().value_or(0) : 0;
    return std::clamp<std::int64_t>(value, 0, service::message::kStorageIntervalSecondsMaximum);
}

} // namespace service::edge::metadata
