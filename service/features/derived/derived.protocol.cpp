#include "service/features/derived/derived.protocol.h"

#include <cmath>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/model_json.h>

#include "service/utils/json.h"

namespace service::derived {

std::string StateCodec::encode(const State& state) {
    std::string result = "{\"latest\":{";
    bool first = true;
    common::DerivedPoint definition;
    definition.valueType = "number";
    for (const auto& [id, sample] : state.latest) {
        if (!first) {
            result += ',';
        }
        first = false;
        auto point = Calculation::pointJson(definition, sample);
        if (sample.scalar) {
            point.pop_back();
            point += ",\"scalarType\":" + std::to_string(sample.scalar->index()) + '}';
        }
        result += utils::jsonQuoted(id) + ':' + point;
    }
    result += "},\"windows\":{";
    first = true;
    for (const auto& [id, window] : state.windows) {
        if (!first) {
            result += ',';
        }
        first = false;
        result += utils::jsonQuoted(id) + ":{\"unit\":" + utils::jsonQuoted(window.unit) + ",\"overflowUntil\":" + std::to_string(window.overflowUntil) + ",\"samples\":[";
        bool firstSample = true;
        for (const auto& [at, value] : window.samples) {
            if (!firstSample) {
                result += ',';
            }
            firstSample = false;
            result += Calculation::pointJson(definition, Sample{ value, "", at, "good" });
        }
        result += "]}";
    }
    return result + "}}";
}

Sample StateCodec::sample(const ruvia::json_value& value, std::int64_t timestamp) {
    Sample result;
    result.at = timestamp;
    if (const auto at = value.get<std::int64_t>("sample_time_ms").take_value()) {
        result.at = *at;
    }
    if (const auto number = value.get<double>("value").take_value(); number && std::isfinite(*number)) {
        result.value = *number;
    } else if (const auto boolean = value.get<bool>("value").take_value()) {
        result.value = *boolean ? 1 : 0;
    }
    // 保留整数的精确 JSON 表示；链式公式仍按既有 double 精度计算。
    if (const auto signedValue = value.get<std::int64_t>("value").take_value()) {
        result.scalar = *signedValue;
    } else if (const auto unsignedValue = value.get<std::uint64_t>("value").take_value()) {
        result.scalar = *unsignedValue;
    } else if (const auto boolean = value.get<bool>("value").take_value()) {
        result.scalar = *boolean;
    } else if (result.value) {
        result.scalar = *result.value;
    }
    if (const auto type = value.get<std::int64_t>("scalarType").take_value(); type && result.value) {
        if (*type == 2) {
            if (const auto integer = value.get<std::uint64_t>("value").take_value()) {
                result.scalar = *integer;
            }
        } else if (*type == 3) {
            result.scalar = *result.value;
        }
    }
    if (const auto unit = value.get<ruvia::model_string>("unit").take_value()) {
        result.unit = unit->view();
    }
    result.quality = result.value ? "good" : "missing";
    if (const auto quality = value.get<ruvia::model_string>("quality").take_value()) {
        result.quality = quality->view();
    }
    return result;
}

State StateCodec::decode(std::string_view wire) {
    State state;
    if (wire.empty()) {
        return state;
    }
    const auto parsedValue = ruvia::json_value::parse(wire);
    if (!parsedValue.has_value()) {
        throw std::invalid_argument("invalid derived state");
    }
    const auto& value = parsedValue.value();

    if (const auto latest = value.get<ruvia::json_value>("latest").take_value()) {
        (void)latest->for_each_field([&](std::string_view id, const ruvia::json_value& raw) {
            state.latest[std::string(id)] = StateCodec::sample(raw, 0);
            return true;
        });
    }
    if (const auto windows = value.get<ruvia::json_value>("windows").take_value()) {
        (void)windows->for_each_field([&](std::string_view id, const ruvia::json_value& item) {
            auto& window = state.windows[std::string(id)];
            if (const auto unit = item.get<ruvia::model_string>("unit").take_value()) {
                window.unit = unit->view();
            }
            if (const auto overflow = item.get<std::int64_t>("overflowUntil").take_value()) {
                window.overflowUntil = *overflow;
            }
            if (const auto samples = item.get<ruvia::json_value>("samples").take_value()) {
                (void)samples->for_each_element([&](const ruvia::json_value& point) {
                    const auto parsed = StateCodec::sample(point, 0);
                    if (parsed.value) {
                        window.samples.emplace_back(parsed.at, *parsed.value);
                    }
                    if (window.samples.size() > 4096) {
                        throw std::runtime_error("derived window capacity exceeded");
                    }
                    return true;
                });
            }
            return true;
        });
    }
    return state;
}

} // namespace service::derived
