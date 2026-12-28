#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <ruvia/decimal_text.h>
#include <ruvia/json_codec.h>
#include <ruvia/model_json.h>

namespace service::message::telemetry {

inline constexpr std::string_view kMediaType{ "JPEG" };

// 布局保存一组点位不随样本变化的属性；名称、单位或点位集合变化即产生另一份布局。
RUVIA_MODEL(LayoutPoint, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(unit, ruvia::model_string), RUVIA_OPTIONAL_FIELD(type, ruvia::model_string), RUVIA_OPTIONAL_FIELD(dataType, ruvia::model_string), RUVIA_OPTIONAL_FIELD(visible, bool));
using LayoutPoints = ruvia::model_array<LayoutPoint>;
// 非默认质量，键为点位序号。
using QualityMap = ruvia::model_map<ruvia::model_string>;

struct FrameLayout final {
    std::string id;
    std::string protocol;
    std::string source;
    std::string functionCode;
    std::string modelId;
    LayoutPoints points;
};

// 一条不可变样本。设备状态、实时视图、告警、同步和历史行共用同一份数据，可跨 Worker 只读共享。
class Frame final {
  public:
    std::string deviceId;
    std::string id;
    std::int64_t at{};
    std::int64_t receivedAt{};
    std::shared_ptr<const FrameLayout> layout;

    void reserve(std::size_t count) {
        offsets_.reserve(count);
        values_.reserve(count * 8U + 2U);
    }

    // 按布局顺序追加一个 JSON 值。只保存原文，数值字面量不经浮点转换。
    void append(std::string_view token) {
        if (offsets_.empty()) {
            values_.push_back('[');
        } else {
            values_.back() = ',';
        }
        offsets_.push_back(static_cast<std::uint32_t>(values_.size()));
        values_.append(token);
        values_.push_back(']');
    }

    void setQuality(std::size_t ordinal, std::string_view quality) {
        quality_.emplace_back(static_cast<std::uint32_t>(ordinal), quality);
    }

    [[nodiscard]] std::size_t size() const noexcept { return offsets_.size(); }

    [[nodiscard]] std::string_view value(std::size_t ordinal) const {
        const auto begin = offsets_.at(ordinal);
        const auto end = ordinal + 1 < offsets_.size() ? offsets_[ordinal + 1] - 1 : values_.size() - 1;
        return std::string_view(values_).substr(begin, end - begin);
    }

    [[nodiscard]] std::string_view quality(std::size_t ordinal) const {
        const auto found = std::ranges::find(quality_, ordinal, &std::pair<std::uint32_t, std::string>::first);
        if (found != quality_.end()) {
            return found->second;
        }
        return value(ordinal) == "null" ? "missing" : "good";
    }

    [[nodiscard]] std::string_view valuesJson() const& noexcept { return offsets_.empty() ? std::string_view("[]") : std::string_view(values_); }

    std::string_view valuesJson() const&& = delete;

    [[nodiscard]] QualityMap qualityMap() const {
        QualityMap result;
        for (const auto& [ordinal, quality] : quality_) {
            result.insert_or_assign(std::to_string(ordinal), ruvia::model_string(quality));
        }
        return result;
    }

    // 读回 values / quality 两列；点位数必须与布局一致。
    void restore(std::string_view values, std::string_view quality) {
        std::string_view remaining = values;
        const bool array = ruvia::consume_json_array_elements(remaining, 0, [this](std::string_view& element) {
            ruvia::skip_json_whitespace(element);
            const auto start = element;
            if (!ruvia::skip_json_value(element, 1)) {
                return false;
            }
            append(start.substr(0, start.size() - element.size()));
            return size() <= layout->points.size();
        });
        ruvia::skip_json_whitespace(remaining);
        if (!array || !remaining.empty() || size() != layout->points.size()) {
            throw std::runtime_error("telemetry frame does not match its layout");
        }
        if (quality.empty()) {
            return;
        }
        const auto exceptions = ruvia::parse_json<QualityMap>(quality).value();
        for (const auto& [ordinal, value] : exceptions) {
            setQuality(ruvia::parse_integer<std::uint32_t>(ordinal.view()).value(), value.view());
        }
    }

  private:
    std::string values_;
    std::vector<std::uint32_t> offsets_;
    std::vector<std::pair<std::uint32_t, std::string>> quality_;
};

// 点位最新值：来源帧加序号，不复制点位属性。
struct Reading final {
    std::shared_ptr<const Frame> frame;
    std::uint32_t ordinal{};

    explicit operator bool() const noexcept { return static_cast<bool>(frame); }

    [[nodiscard]] const LayoutPoint& point() const { return frame->layout->points[ordinal]; }

    [[nodiscard]] std::string_view value() const { return frame->value(ordinal); }

    [[nodiscard]] bool missing() const { return value() == "null"; }

    [[nodiscard]] std::string_view quality() const { return frame->quality(ordinal); }

    [[nodiscard]] std::string_view dataType() const {
        const auto& type = point().get<"dataType">();
        return type ? type->view() : std::string_view{};
    }

    [[nodiscard]] bool visible() const { return point().get<"visible">().value_or(true); }
};

// 观测时间、接收时间、采集标识都来自帧本身，任何副本按任意顺序合并都得到同一结果。
[[nodiscard]] inline bool newer(const Frame& incoming, const Frame& current) {
    return std::tie(incoming.at, incoming.receivedAt, incoming.id) > std::tie(current.at, current.receivedAt, current.id);
}

[[nodiscard]] inline bool isMedia(const LayoutPoint& point) {
    const auto& type = point.get<"type">();
    return type && type->view() == kMediaType;
}

[[nodiscard]] inline std::string_view valueType(const LayoutPoint& point, std::string_view token) {
    if (isMedia(point)) {
        return "media";
    }
    switch (token.front()) {
        case '"':
            return "string";
        case 't':
        case 'f':
            return "boolean";
        case 'n':
            return "null";
        case '{':
        case '[':
            return "json";
        default:
            return "number";
    }
}

// 历史接口和告警详情中的点位；布尔值按接口约定输出 0/1。
RUVIA_MODEL(FramePoint, RUVIA_REQUIRED_FIELD(value, ruvia::json_value, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(unit, ruvia::model_string), RUVIA_REQUIRED_FIELD(value_type, ruvia::model_string), RUVIA_REQUIRED_FIELD(quality, ruvia::model_string));

[[nodiscard]] inline std::string_view historicalValue(std::string_view token) noexcept {
    return token == "true" ? "1" : token == "false" ? "0"
                                                    : token;
}

[[nodiscard]] inline FramePoint framePoint(const Reading& reading) {
    const auto& attributes = reading.point();
    const auto token = reading.value();
    FramePoint point;
    point.set<"name">(attributes.get<"name">().view()).set<"unit">(attributes.get<"unit">().view()).set<"value_type">(valueType(attributes, token)).set<"quality">(reading.quality());
    if (reading.missing()) {
        point.set_null<"value">();
    } else if (token == "true" || token == "false") {
        point.set<"value">(ruvia::json_value::from(token == "true" ? 1 : 0));
    } else {
        point.set<"value">(ruvia::json_value::parse(token).value());
    }
    return point;
}

} // namespace service::message::telemetry
