#pragma once

#include <algorithm>
#include <cctype>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>

#include "service/features/collector/mqtt/mqtt.types.h"
#include "service/features/configuration/configuration.types.h"
#include "service/features/derived/derived.protocol.h"
#include "service/utils/hex.h"

namespace service::configuration {

namespace detail {
// 不同协议只投影自己的数组；未选中的扩展字段不参与校验。
RUVIA_MODEL(ModbusElements, RUVIA_OPTIONAL_FIELD_NAME("registers", elements, ruvia::model_array<ElementConfig>));
RUVIA_MODEL(S7Elements, RUVIA_OPTIONAL_FIELD_NAME("areas", elements, ruvia::model_array<ElementConfig>));
RUVIA_MODEL(PointElements, RUVIA_OPTIONAL_FIELD_NAME("points", elements, ruvia::model_array<ElementConfig>));
RUVIA_MODEL(ModbusByteOrder, RUVIA_REQUIRED_FIELD(byteOrder, ruvia::model_string));
RUVIA_MODEL(Sl651Functions, RUVIA_OPTIONAL_FIELD(funcs, ruvia::model_array<FunctionConfig>));
} // namespace detail

RUVIA_MODEL(StoragePolicyConfig, RUVIA_REQUIRED_FIELD(storagePolicy, ruvia::model_string, RUVIA_ONE_OF("invalid storage policy", "report", "change")));

// 历史 IO 配置只要求存在 points。非对象或无有效 id 的条目不绑定，
// 其余属性独立取默认值，不能因某个旧属性类型错误丢弃整个点位。
RUVIA_MODEL(ExternalIoConfig, RUVIA_REQUIRED_FIELD(points, ruvia::json_value, RUVIA_NULLABLE));
RUVIA_MODEL(ExternalIoPointConfig, RUVIA_REQUIRED_FIELD(id, ruvia::model_string));
RUVIA_MODEL(ExternalIoUnit, RUVIA_REQUIRED_FIELD(unit, ruvia::model_string));

inline std::string externalIoUnit(const ruvia::json_value& point, bool analog) {
    const auto field = point.get<ExternalIoUnit>();
    if (field && !field->get<"unit">().view().empty()) {
        return std::string(field->get<"unit">().view());
    }
    return analog ? "uA" : "";
}

template <typename Visitor>
bool visitExternalIoPoints(const ruvia::json_value& config, Visitor&& visit) {
    const auto io = config.get<ExternalIoConfig>();
    if (!io) {
        return false;
    }
    if (const auto& points = io->get<"points">()) {
        (void)points->for_each_element([&](const ruvia::json_value& item) {
            if (const auto point = item.get<ExternalIoPointConfig>()) {
                visit(point->get<"id">().view(), item);
            }
            return true;
        });
    }
    return true;
}

inline std::string configText(const std::optional<ruvia::model_string>& value, std::string_view fallback = {}) {
    return value ? std::string(value->view()) : std::string(fallback);
}

inline std::int64_t configIntegerText(std::string_view value, std::int64_t fallback = 0) noexcept {
    while (!value.empty() && std::isspace(static_cast<unsigned char>(value.front()))) {
        value.remove_prefix(1);
    }
    while (!value.empty() && std::isspace(static_cast<unsigned char>(value.back()))) {
        value.remove_suffix(1);
    }
    if (value.empty()) {
        return fallback;
    }
    if (const auto result = ruvia::parse_integer<std::int64_t>(value)) {
        return *result;
    }
    // 配置允许整数形式的十进制/指数 token；不经 double 舍入把小数误认成整数。
    const bool negative = value.front() == '-';
    if (negative) {
        value.remove_prefix(1);
    }
    const auto exponentPosition = value.find_first_of("eE");
    std::int64_t exponent{};
    if (exponentPosition != std::string_view::npos) {
        auto text = value.substr(exponentPosition + 1);
        if (!text.empty() && text.front() == '+') {
            text.remove_prefix(1);
        }
        const auto parsed = ruvia::parse_integer<std::int64_t>(text);
        if (!parsed || *parsed < -4096 || *parsed > 4096) {
            return fallback;
        }
        exponent = *parsed;
        value = value.substr(0, exponentPosition);
    }
    std::int64_t digits{};
    std::int64_t decimalPosition{ -1 };
    std::int64_t firstNonzero{ -1 };
    std::int64_t lastNonzero{ -1 };
    for (const auto character : value) {
        if (character == '.' && decimalPosition < 0) {
            decimalPosition = digits;
        } else if (character >= '0' && character <= '9') {
            if (character != '0') {
                if (firstNonzero < 0) {
                    firstNonzero = digits;
                }
                lastNonzero = digits;
            }
            ++digits;
        } else {
            return fallback;
        }
    }
    if (digits == 0) {
        return fallback;
    }
    if (firstNonzero < 0) {
        return 0;
    }
    decimalPosition = (decimalPosition < 0 ? digits : decimalPosition) + exponent;
    if (lastNonzero >= decimalPosition || decimalPosition - firstNonzero > 19) {
        return fallback;
    }
    const auto limit = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()) + (negative ? 1U : 0U);
    std::uint64_t magnitude{};
    std::int64_t position{};
    for (const auto character : value) {
        if (character == '.') {
            continue;
        }
        if (position >= firstNonzero && position < decimalPosition) {
            const auto digit = static_cast<unsigned>(character - '0');
            if (magnitude > (limit - digit) / 10) {
                return fallback;
            }
            magnitude = magnitude * 10 + digit;
        }
        ++position;
    }
    while (position++ < decimalPosition) {
        if (magnitude > limit / 10) {
            return fallback;
        }
        magnitude *= 10;
    }
    if (negative && magnitude == limit) {
        return std::numeric_limits<std::int64_t>::min();
    }
    return negative ? -static_cast<std::int64_t>(magnitude) : static_cast<std::int64_t>(magnitude);
}

inline std::int64_t configInteger(const std::optional<ruvia::json_value>& value, std::int64_t fallback = 0) {
    if (!value || value->is_null()) {
        return fallback;
    }
    if (value->is_number()) {
        return configIntegerText(value->view(), fallback);
    }
    if (const auto text = value->get<ruvia::model_string>()) {
        return configIntegerText(text->view(), fallback);
    }
    return fallback;
}

inline bool configWritable(const std::optional<ruvia::json_value>& value) {
    if (!value || value->is_null()) {
        return false;
    }
    const auto trueText = [](std::string_view text) {
        if (text == "1" || text == "t" || text == "T") {
            return true;
        }
        return text.size() == 4 && std::tolower(static_cast<unsigned char>(text[0])) == 't' &&
            std::tolower(static_cast<unsigned char>(text[1])) == 'r' &&
            std::tolower(static_cast<unsigned char>(text[2])) == 'u' &&
            std::tolower(static_cast<unsigned char>(text[3])) == 'e';
    };
    if (const auto text = value->get<ruvia::model_string>()) {
        return trueText(text->view());
    }
    return trueText(value->view());
}

inline void decodeSl651Position(collector::ElementDefinition& element, const ElementConfig& source, bool edge) {
    // 0.3.70 校验重组正文上限为 64 KiB，Collector 配置允许 8 MiB。
    const std::int64_t maxBody = edge ? 65536 : 8388608;
    element.positionMode = configText(source.get<"positionMode">(), "GUIDE");
    const auto& position = source.get<"position">();
    const auto invalidPosition = [&] {
        return InvalidSl651Configuration("invalid SL651 position: function=" + element.functionCode + " element=" + element.configKey);
    };
    if (element.digits < 0 || element.digits > 7 || element.length < 0 || element.length > maxBody) {
        throw invalidPosition();
    }
    if (element.positionMode == "OFFSET") {
        element.byteOffset = position && position->is_number() ? configIntegerText(position->view(), -1) : -1;
        if (element.byteOffset < 0 || element.byteOffset >= maxBody ||
            element.length < 1 || element.length > maxBody - element.byteOffset ||
            (edge && element.writable && element.byteOffset < 8)) {
            throw invalidPosition();
        }
    } else if (element.positionMode == "GUIDE" && position) {
        element.guideHex = configText(position->get<ruvia::model_string>());
        if (element.guideHex.size() != 4 && element.guideHex.size() != 6) {
            throw invalidPosition();
        }
        const auto guide = service::utils::fromHex(element.guideHex);
        if (guide.empty() || (guide.front() == 0xff) != (guide.size() == 3)) {
            throw invalidPosition();
        }
        if (edge) {
            const auto lead = guide.front();
            const auto last = guide.back();
            if (lead < 0xf0 || lead == 0xff) {
                if (element.length == 0 || element.length != (last >> 3U) || element.digits != (last & 7U)) {
                    throw invalidPosition();
                }
            } else if (last != lead || (lead == 0xf0 && element.length != 5) || (lead == 0xf1 && element.length != 6) || (lead > 0xf3 && element.length == 0)) {
                throw invalidPosition();
            }
        }
    } else {
        throw invalidPosition();
    }
}

// 配置数组顺序就是协议要素顺序；尤其 SL651 的无标识/定长字段不能按 id 或地址重排。
inline void decodeModelElements(DeviceModel& model) {
    auto& device = model.device;
    const auto parsedConfig = ruvia::json_value::parse(device.calculationConfig);
    if (!parsedConfig.has_value()) {
        throw std::invalid_argument("invalid device calculation configuration");
    }
    const auto& config = parsedConfig.value();
    const auto modbusOrder = device.protocol == "Modbus" ? config.get<detail::ModbusByteOrder>() : std::nullopt;

    const auto append = [&](const ElementConfig& source, std::string_view functionCode = {}, std::string_view direction = {}, bool response = false) {
        service::collector::ElementDefinition element;
        element.id = configText(source.get<"id">());
        element.configKey = (response ? "response:" : "element:") + element.id;
        element.name = configText(source.get<"name">());
        element.unit = configText(source.get<"unit">());
        const auto defaultType = device.protocol == "S7" ? "UINT8" : device.protocol == "DLT645" ? "BCD"
            : (device.protocol == "MC" || device.protocol == "FINS")                             ? "UINT16"
                                                                                                 : "";
        element.dataType = configText(source.get<"dataType">(), defaultType);
        if (device.protocol == "Modbus" || device.protocol == "MC" || device.protocol == "FINS" || device.protocol == "DLT645") {
            const std::string_view fallback = device.protocol == "MC" ? "LITTLE_ENDIAN" : "BIG_ENDIAN";
            element.byteOrder = configText(source.get<"byteOrder">(), modbusOrder ? modbusOrder->get<"byteOrder">().view() : fallback);
        }
        element.registerType = configText(source.get<"registerType">());
        element.address = configInteger(source.get<"address">());
        element.quantity = configInteger(source.get<"quantity">(), device.protocol == "Modbus" ? 1 : 0);
        element.decimals = configInteger(source.get<"decimals">(), -1);
        element.writable = configWritable(source.get<"writable">());
        element.area = configText(source.get<"area">());
        element.dbNumber = configInteger(source.get<"dbNumber">());
        element.start = configInteger(source.get<"start">());
        element.startBit = configInteger(device.protocol == "S7" ? source.get<"startBit">() : source.get<"bit">());
        element.size = configInteger(source.get<"size">(), device.protocol == "S7" ? 1 : 0);
        element.functionCode = functionCode;
        element.direction = direction;
        element.responseElement = response;
        element.encoding = configText(source.get<"encode">());
        element.length = configInteger(source.get<"length">(), device.protocol == "DLT645" ? 4 : 0);
        element.digits = configInteger(source.get<"digits">(), device.protocol == "DLT645" ? 2 : 0);
        if (device.protocol == "SL651") {
            element.writable = direction == "DOWN" && !response;
            decodeSl651Position(element, source, model.execution == "edge");
        }
        if (device.protocol == "DLT645") {
            element.guideHex = configText(source.get<"identifier">());
            element.encoding = element.dataType;
        }
        if (source.get<"id">() && element.encoding != "JPEG" && (device.protocol != "SL651" || (direction == "UP" && !response))) {
            model.points.push_back({ element.id, configText(source.get<"name">(), element.id), element.unit });
        }
        device.elements.push_back(std::move(element));
    };
    if (device.protocol == "MQTT") {
        const auto parsedMqtt = config.get<service::collector::mqtt::Config>();
        if (!parsedMqtt.has_value()) {
            throw std::invalid_argument("invalid MQTT configuration");
        }
        const auto& mqtt = parsedMqtt.value();

        for (const auto& point : mqtt.get<"points">()) {
            service::collector::ElementDefinition element;
            element.id = point.get<"id">().view();
            element.configKey = "element:" + element.id;
            element.name = point.get<"name">().view();
            element.unit = configText(point.get<"unit">());
            element.dataType = point.get<"dataType">().view();
            element.mqttField = point.get<"field">().view();
            element.writable = point.get<"writable">().value_or(false);
            element.size = 65535;
            model.points.push_back({ element.id, element.name, element.unit });
            device.elements.push_back(std::move(element));
        }
    } else if (config.is_object() && device.protocol == "SL651") {
        const auto fields = config.get<detail::Sl651Functions>();
        if (!fields) {
            throw InvalidSl651Configuration("invalid SL651 functions");
        }
        if (const auto& functions = fields->get<"funcs">()) {
            for (const auto& function : *functions) {
                auto code = configText(function.get<"funcCode">());
                std::ranges::transform(code, code.begin(), [](unsigned char ch) {
                    return ch >= 'a' && ch <= 'f' ? static_cast<char>(ch - 'a' + 'A') : static_cast<char>(ch);
                });
                if (model.execution == "edge" && (code.size() != 2 || service::utils::fromHex(code).empty())) {
                    throw InvalidSl651Configuration("invalid SL651 function code");
                }
                auto& definition = model.functions.emplace_back(FunctionDefinition{ std::move(code), configText(function.get<"name">()), configText(function.get<"dir">()) });
                if (const auto& elements = function.get<"elements">()) {
                    for (const auto& element : *elements) {
                        append(element, definition.code, definition.direction);
                    }
                }
                if (const auto& elements = function.get<"responseElements">()) {
                    for (const auto& element : *elements) {
                        append(element, definition.code, definition.direction, true);
                    }
                }
            }
        }
    } else if (config.is_object() && device.protocol != "ExternalIO") {
        const auto appendElements = [&](const auto& fields) {
            if (!fields) {
                throw std::invalid_argument("invalid protocol elements");
            }
            if (const auto& elements = fields->template get<"elements">()) {
                device.elements.reserve(elements->size());
                for (const auto& element : *elements) {
                    append(element);
                }
            }
        };
        if (device.protocol == "Modbus") {
            appendElements(config.get<detail::ModbusElements>());
        } else if (device.protocol == "S7") {
            appendElements(config.get<detail::S7Elements>());
        } else {
            appendElements(config.get<detail::PointElements>());
        }
    }
    if (config.is_object()) {
        const auto fields = config.get<service::common::DerivedElements>();
        if (!fields) {
            throw std::invalid_argument("invalid derived points");
        }
        if (const auto& points = fields->get<"derivedPoints">()) {
            for (const auto& point : *points) {
                const auto id = configText(point.get<"id">());
                model.points.push_back({ id, configText(point.get<"name">(), id), configText(point.get<"unit">()) });
            }
        }
    }
    model.derivedPoints = service::derived::orderDerivedPoints(config);
    // 外部 pointId 是最新值聚合身份，而不是函数 occurrence。SL651 目录只展示 UP，
    // 位置取首次出现、名称/单位取最后可展示定义；latest 的控制能力视图另含 DOWN/响应。
    if (model.points.size() < 2) {
        return;
    }
    std::unordered_map<std::string_view, std::size_t> pointIndexes;
    pointIndexes.reserve(model.points.size());
    std::size_t pointCount{};
    for (std::size_t index = 0; index < model.points.size(); ++index) {
        auto& point = model.points[index];
        const auto existing = pointIndexes.find(point.id);
        if (existing != pointIndexes.end()) {
            auto& target = model.points[existing->second];
            target.name = std::move(point.name);
            target.unit = std::move(point.unit);
        } else {
            if (index != pointCount) {
                model.points[pointCount] = std::move(point);
            }
            pointIndexes.emplace(model.points[pointCount].id, pointCount);
            ++pointCount;
        }
    }
    model.points.resize(pointCount);
}

} // namespace service::configuration
