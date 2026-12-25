#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <set>
#include <string>
#include <string_view>

#include <ruvia/binary_text_encoding.h>

#include "service/modules/protocol/protocol.types.h"
#include "service/modules/protocol/validation/model.internal.h"
#include "service/modules/protocol/validation/validation.internal.h"

namespace service::protocol::internal {

namespace {

template <typename Config>
service::common::Result<Config> parseIndustrial(const ruvia::json_value& config) {
    constexpr std::string_view invalid = "协议连接或点位配置无效";
    auto typed = parseConfig<Config>(config, {}, invalid);
    if (!typed) {
        return service::common::err(std::move(typed.error()));
    }
    if (!typed->template get<"connection">() || !typed->template get<"points">()) {
        return invalidConfig(invalid);
    }
    return std::move(*typed);
}

template <typename Point>
service::common::Result<void> requireIndustrialPoint(const Point& point, std::set<std::string, std::less<>>& ids) {
    const auto& id = point.template get<"id">();
    if (!id || !ids.emplace(id->view()).second || !point.template get<"name">() || !point.template get<"dataType">()) {
        return invalidConfig(kIndustrialPointInvalid);
    }
    return {};
}

bool sl651ElementValid(const Sl651Element& element) {
    if (element.is_present<"guideHex">() || element.is_present<"byteOffset">()) {
        return false;
    }
    const auto& lengthValue = element.get<"length">();
    const auto& digitsValue = element.get<"digits">();
    const auto& encoding = element.get<"encode">();
    const auto length = lengthValue ? kSl651Length.value(*lengthValue) : std::nullopt;
    const auto digits = digitsValue ? kSl651Digits.value(*digitsValue) : std::nullopt;
    if (!encoding || !length || !digits) {
        return false;
    }
    const auto& position = element.get<"position">();
    if (element.get<"positionMode">() && element.get<"positionMode">()->view() == "OFFSET") {
        const auto offset = position ? kSl651ByteOffset.value(*position) : std::nullopt;
        return offset && *length >= 1 && *offset + *length <= 8388608;
    }
    const auto guide = position ? position->get<ruvia::model_string>() : std::nullopt;
    std::array<std::byte, 3> bytes{};
    if (!guide || (guide->view().size() != 4 && guide->view().size() != 6) || !ruvia::decode_hex(guide->view(), bytes)) {
        return false;
    }
    const auto lead = std::to_integer<unsigned>(bytes.front());
    if ((lead == 0xFF) != (guide->view().size() == 6)) {
        return false;
    }
    const auto definition = std::to_integer<unsigned>(bytes[lead == 0xFF ? 2 : 1]);
    if (lead < 0xF0 || lead == 0xFF) {
        return *length > 0 && *length == (definition >> 3) && (encoding->view() != "BCD" || *digits == (definition & 7));
    }
    if (definition != lead) {
        return false;
    }
    if (lead == 0xF0) {
        return *length == 5;
    }
    if (lead == 0xF1) {
        return *length == 6;
    }
    return lead == 0xF2 || lead == 0xF3 || *length > 0;
}

std::int64_t industrialWidth(std::string_view type) {
    if (type == "BOOL" || type == "INT16" || type == "UINT16") {
        return 1;
    }
    return type == "INT64" || type == "UINT64" || type == "DOUBLE" ? 4 : 2;
}

} // namespace

service::common::Result<void> validateSl651(const ruvia::json_value& config, bool complete) {
    const auto typed = parseConfig<Sl651Config>(config, {}, kSl651Invalid.view());
    if (!typed) {
        return service::common::err(typed.error());
    }
    const auto& funcs = typed->get<"funcs">();
    if (complete && (!typed->get<"responseMode">() || !funcs)) {
        return invalidConfig(kSl651Invalid);
    }
    if (!funcs) {
        return {};
    }
    for (const auto& function : *funcs) {
        if (!function.get<"funcCode">()) {
            return invalidConfig(kSl651DefinitionInvalid);
        }
        for (const auto* elements : { &function.get<"elements">(), &function.get<"responseElements">() }) {
            if (!*elements) {
                continue;
            }
            for (const auto& element : **elements) {
                if (!sl651ElementValid(element)) {
                    return invalidConfig(kSl651DefinitionInvalid);
                }
            }
        }
    }
    return {};
}

service::common::Result<void> validateMc(const ruvia::json_value& config) {
    const auto typed = parseIndustrial<McConfig>(config);
    if (!typed) {
        return service::common::err(typed.error());
    }
    const auto& connection = *typed->get<"connection">();
    if (!numberValid(connection.get<"network">(), kMcByte) || !numberValid(connection.get<"station">(), kMcByte) ||
        !numberValid(connection.get<"moduleIo">(), kMcModuleIo) || !numberValid(connection.get<"multidrop">(), kMcByte) ||
        !numberValid(connection.get<"monitoringTimer">(), kMcMonitoringTimer)) {
        return invalidConfig(kMcConnectionInvalid);
    }
    std::set<std::string, std::less<>> ids;
    for (const auto& point : *typed->get<"points">()) {
        if (auto valid = requireIndustrialPoint(point, ids); !valid) {
            return valid;
        }
        const auto& area = point.get<"area">();
        const auto address = point.get<"address">() ? kMcAddress.value(*point.get<"address">()) : std::nullopt;
        if (!area || !numberValid(point.get<"decimals">(), kPointDecimals) || !address) {
            return invalidConfig(kIndustrialPointInvalid);
        }
        const auto type = point.get<"dataType">()->view();
        const bool bits = type == "BOOL";
        const auto areaName = area->view();
        const bool bitArea = areaName == "M" || areaName == "X" || areaName == "Y" || areaName == "B" || areaName == "L" ||
            areaName == "F" || areaName == "V" || areaName == "S" || areaName == "TS" || areaName == "CS";
        if ((bits && !bitArea) || *address + industrialWidth(type) * (bitArea && !bits ? 16 : 1) - 1 > kMcAddress.maximum) {
            return invalidConfig(kIndustrialPointInvalid);
        }
    }
    return {};
}

service::common::Result<void> validateFins(const ruvia::json_value& config) {
    const auto typed = parseIndustrial<FinsConfig>(config);
    if (!typed) {
        return service::common::err(typed.error());
    }
    const auto& connection = *typed->get<"connection">();
    if (!numberValid(connection.get<"destinationNetwork">(), kFinsNetwork) || !numberValid(connection.get<"sourceNetwork">(), kFinsNetwork) ||
        !numberValid(connection.get<"destinationNode">(), kFinsNode) || !numberValid(connection.get<"sourceNode">(), kFinsNode) ||
        !numberValid(connection.get<"destinationUnit">(), kFinsUnit) || !numberValid(connection.get<"sourceUnit">(), kFinsUnit)) {
        return invalidConfig("FINS 路由参数无效");
    }
    std::set<std::string, std::less<>> ids;
    for (const auto& point : *typed->get<"points">()) {
        if (auto valid = requireIndustrialPoint(point, ids); !valid) {
            return valid;
        }
        const auto address = point.get<"address">() ? kFinsAddress.value(*point.get<"address">()) : std::nullopt;
        const auto bit = point.get<"bit">() ? kFinsBit.value(*point.get<"bit">()) : std::nullopt;
        if (!point.get<"area">() || !numberValid(point.get<"decimals">(), kPointDecimals) || !address || (point.get<"bit">() && !bit)) {
            return invalidConfig(kIndustrialPointInvalid);
        }
        const auto type = point.get<"dataType">()->view();
        const bool bits = type == "BOOL";
        if ((!bits && bit && *bit != 0) || *address + (bits ? 0 : industrialWidth(type) - 1) > kFinsAddress.maximum) {
            return invalidConfig(kIndustrialPointInvalid);
        }
    }
    return {};
}

service::common::Result<void> validateDlt645(const ruvia::json_value& config) {
    const auto typed = parseIndustrial<Dlt645Config>(config);
    if (!typed) {
        return service::common::err(typed.error());
    }
    const auto& connection = *typed->get<"connection">();
    if (!numberValid(connection.get<"wakeupBytes">(), kDlt645WakeupBytes)) {
        return invalidConfig(kDlt645ConnectionInvalid);
    }
    const auto text = [](const std::optional<ruvia::model_string>& value, std::string_view fallback = {}) {
        return value ? value->view() : fallback;
    };
    const auto version = text(connection.get<"version">(), "2007");
    std::set<std::string, std::less<>> ids;
    for (const auto& point : *typed->get<"points">()) {
        if (auto valid = requireIndustrialPoint(point, ids); !valid) {
            return valid;
        }
        const auto& identifier = point.get<"identifier">();
        const auto length = point.get<"length">() ? kDlt645Length.value(*point.get<"length">()) : std::nullopt;
        if (!identifier || identifier->view().size() != (version == "1997" ? 4u : 8u) || !length ||
            (point.get<"dataType">()->view() != "HEX" && *length > 8) || !numberValid(point.get<"digits">(), kDlt645Digits)) {
            return invalidConfig(kIndustrialPointInvalid);
        }
        if (point.get<"writable">() && static_cast<bool>(*point.get<"writable">()) &&
            (text(connection.get<"writePassword">()).size() != 8 ||
             (version == "2007" && text(connection.get<"operatorCode">()).size() != 8) ||
             *length > (version == "2007" ? 38 : 44))) {
            return invalidConfig(kIndustrialPointInvalid);
        }
    }
    return {};
}

service::common::Result<void> validateS7(const ruvia::json_value& config, bool complete) {
    constexpr std::string_view pollInterval = "S7 配置不允许 pollInterval，请使用 readInterval";
    const auto typed = parseConfig<S7Config>(config, { { "pollInterval", pollInterval } }, kS7Invalid.view());
    if (!typed) {
        return service::common::err(typed.error());
    }
    const auto& connection = typed->get<"connection">();
    const auto& areas = typed->get<"areas">();
    if ((complete && (!typed->get<"plcModel">() || !connection || !areas)) ||
        (connection && (!numberValid(connection->get<"handshakeTimeout">(), kS7ProbeTimeout) || !numberValid(connection->get<"directProbeTimeout">(), kS7ProbeTimeout)))) {
        return invalidConfig(kS7Invalid);
    }
    if (typed->is_present<"pollInterval">()) {
        return invalidConfig(pollInterval);
    }
    if (!areas) {
        return {};
    }
    for (const auto& area : *areas) {
        const auto& start = area.get<"start">();
        const auto& size = area.get<"size">();
        if (!area.get<"id">() || !area.get<"name">() || !area.get<"area">() || !start || !kS7Start(*start) || !size || !kS7Size(*size) ||
            !numberValid(area.get<"startBit">(), kS7StartBit) || !numberValid(area.get<"decimals">(), kPointDecimals)) {
            return invalidConfig(kS7AreaInvalid);
        }
        if (area.get<"area">()->view() == "DB" && (!area.get<"dbNumber">() || !kS7DbNumber(*area.get<"dbNumber">()))) {
            return invalidConfig(kS7AreaInvalid);
        }
    }
    return {};
}

service::common::Result<void> validateModbus(const ruvia::json_value& config, bool complete) {
    constexpr std::string_view registersInvalid = "Modbus 配置的 registers 必须是数组";
    constexpr std::string_view pollInterval = "Modbus 配置不允许 pollInterval，请使用 readInterval";
    const auto typed = parseConfig<ModbusConfig>(config, { { "byteOrder", kModbusByteOrderInvalid.view() }, { "registers", registersInvalid }, { "packet", "Modbus 配置的 packet 必须是对象" }, { "pollInterval", pollInterval } }, registersInvalid);
    if (!typed) {
        return service::common::err(typed.error());
    }
    if (complete && !typed->get<"byteOrder">()) {
        return invalidConfig(kModbusByteOrderInvalid);
    }
    const auto& registers = typed->get<"registers">();
    if (complete && !registers) {
        return invalidConfig(registersInvalid);
    }
    if (const auto& packet = typed->get<"packet">()) {
        if (!numberValid(packet->get<"mergeGap">(), kModbusMergeGap)) {
            return invalidConfig("Modbus 配置的 packet.mergeGap 无效");
        }
        if (!numberValid(packet->get<"maxQuantity">(), kModbusMaxQuantity)) {
            return invalidConfig("Modbus 配置的 packet.maxQuantity 无效");
        }
    }
    if (typed->is_present<"pollInterval">()) {
        return invalidConfig(pollInterval);
    }
    if (!registers) {
        return {};
    }
    for (const auto& entry : *registers) {
        const auto& address = entry.get<"address">();
        const auto& quantity = entry.get<"quantity">();
        if (!entry.get<"id">() || !entry.get<"name">() || !entry.get<"registerType">() || !entry.get<"dataType">() ||
            !address || !kModbusAddress(*address) || !quantity || !kModbusQuantity(*quantity)) {
            return invalidConfig(kModbusRegisterInvalid);
        }
        if (!numberValid(entry.get<"decimals">(), kModbusDecimals)) {
            return invalidConfig("Modbus 寄存器 decimals 无效");
        }
    }
    return {};
}

} // namespace service::protocol::internal
