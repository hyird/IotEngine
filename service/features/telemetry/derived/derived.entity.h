#pragma once

#include <span>

#include "service/features/telemetry/derived/derived.protocol.h"
#include "service/utils/crypto.h"

namespace service::telemetry::derived {
// Dynamic device/configuration keys and a CAS transition are not expressible by
// Redis ORM. The stored value is the complete bounded calculation state.
struct StateRecord final {
    static std::string key(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources = {}, std::string_view snapshotDigest = {}) {
        // 时间基准升级后不复用按接收时间保存的输入；原状态保留原有 TTL 自动回收。
        std::string identity = "event-time-v1:";
        if (sources.empty()) {
            identity += configuration;
        } else {
            identity += "device-sources-v1:" + std::to_string(configuration.size()) + ':' + std::string(configuration);
            for (const auto source : sources) {
                identity += ':' + std::to_string(source.size()) + ':' + std::string(source);
            }
        }
        if (!snapshotDigest.empty()) {
            identity += ":snapshot:" + std::string(snapshotDigest);
        }
        return "iot:derived:state:" + std::string(deviceId) + ':' + utils::sha256(identity);
    }

    static std::string encode(const State& state) {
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

    static Sample sample(const ruvia::json_value& value, std::int64_t timestamp) {
        Sample result;
        result.at = timestamp;
        if (const auto at = value.get<ruvia::int64>("sample_time_ms").take_value()) {
            result.at = at->value_;
        }
        if (const auto number = value.get<ruvia::double_value>("value").take_value(); number && std::isfinite(number->value_)) {
            result.value = number->value_;
        } else if (const auto boolean = value.get<ruvia::bool_value>("value").take_value()) {
            result.value = static_cast<bool>(*boolean) ? 1 : 0;
        }
        // 保留整数的精确 JSON 表示；链式公式仍按既有 double 精度计算。
        if (const auto signedValue = value.get<ruvia::int64>("value").take_value()) {
            result.scalar = signedValue->value_;
        } else if (const auto unsignedValue = value.get<ruvia::uint64>("value").take_value()) {
            result.scalar = unsignedValue->value_;
        } else if (const auto boolean = value.get<ruvia::bool_value>("value").take_value()) {
            result.scalar = static_cast<bool>(*boolean);
        } else if (result.value) {
            result.scalar = *result.value;
        }
        if (const auto type = value.get<ruvia::int64>("scalarType").take_value(); type && result.value) {
            if (type->value_ == 2) {
                if (const auto integer = value.get<ruvia::uint64>("value").take_value()) {
                    result.scalar = integer->value_;
                }
            } else if (type->value_ == 3) {
                result.scalar = *result.value;
            }
        }
        if (const auto unit = value.get<ruvia::string>("unit").take_value()) {
            result.unit = unit->view();
        }
        result.quality = result.value ? "good" : "missing";
        if (const auto quality = value.get<ruvia::string>("quality").take_value()) {
            result.quality = quality->view();
        }
        return result;
    }

    static State decode(std::string_view wire) {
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
                state.latest[std::string(id)] = sample(raw, 0);
                return true;
            });
        }
        if (const auto windows = value.get<ruvia::json_value>("windows").take_value()) {
            (void)windows->for_each_field([&](std::string_view id, const ruvia::json_value& item) {
                auto& window = state.windows[std::string(id)];
                if (const auto unit = item.get<ruvia::string>("unit").take_value()) {
                    window.unit = unit->view();
                }
                if (const auto overflow = item.get<ruvia::int64>("overflowUntil").take_value()) {
                    window.overflowUntil = overflow->value_;
                }
                if (const auto samples = item.get<ruvia::json_value>("samples").take_value()) {
                    (void)samples->for_each_element([&](const ruvia::json_value& point) {
                        const auto parsed = sample(point, 0);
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
};
} // namespace service::telemetry::derived
