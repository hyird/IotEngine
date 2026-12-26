#include "service/features/derived/derived.protocol.h"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <iterator>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>

namespace service::derived {

using common::DerivedFunctionRequirements;
using common::DerivedPoint;
using common::DerivedPointErrorCode;

namespace {

constexpr std::string_view defaultDerivedDataType(std::string_view valueType) {
    return valueType == "boolean" ? "BOOL" : "FLOAT64";
}

common::DerivedPointError pointError(DerivedPointErrorCode code, std::string pointId) {
    std::string_view reason;
    switch (code) {
        case DerivedPointErrorCode::malformed:
            reason = "malformed derived points";
            break;
        case DerivedPointErrorCode::duplicateId:
            reason = "duplicate derived point id";
            break;
        case DerivedPointErrorCode::physicalIdConflict:
            reason = "derived point id conflicts with a collected point";
            break;
        case DerivedPointErrorCode::sourceIdConflict:
            reason = "collected point id is shared by multiple sources";
            break;
        case DerivedPointErrorCode::unknownInput:
            reason = "derived point input is not an uplink point";
            break;
        case DerivedPointErrorCode::cycle:
            reason = "derived point dependency cycle";
            break;
    }
    auto message = pointId.empty() ? std::string(reason) : std::string(reason) + ": " + pointId;
    return { code, std::move(pointId), std::move(message) };
}

// 不同协议的采集项只共享 id。逐项投影，忽略没有标识的旧项和下行报文。
using SourceItems = ruvia::model_array<ruvia::json_value>;
RUVIA_MODEL(SourceCatalog, RUVIA_OPTIONAL_FIELD(registers, SourceItems, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(areas, SourceItems, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(points, SourceItems, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(funcs, SourceItems, RUVIA_NULLABLE));
RUVIA_MODEL(SourcePoint, RUVIA_REQUIRED_FIELD(id, ruvia::model_string));
RUVIA_MODEL(SourceFunction, RUVIA_REQUIRED_FIELD(dir, ruvia::model_string), RUVIA_REQUIRED_FIELD(elements, SourceItems));

std::vector<DerivedPoint> decodeDerivedPoints(const ruvia::json_value& config) {
    if (!config.is_object()) {
        return {};
    }
    const auto fields = ruvia::from_json<common::DerivedElements>(config);
    if (!fields) {
        if (std::ranges::any_of(fields.error().issues(), [](const auto& issue) {
                return issue.field() == "derivedPoints" && issue.code() == "duplicate";
            })) {
            return {};
        }
        throw pointError(DerivedPointErrorCode::malformed, {});
    }
    const auto& decoded = fields->get<"derivedPoints">();
    if (!decoded) {
        return {};
    }
    const auto text = [](const std::optional<ruvia::model_string>& value, std::string_view fallback = {}) {
        return value ? std::string(value->view()) : std::string(fallback);
    };
    std::vector<DerivedPoint> points;
    points.reserve(decoded->size());
    for (const auto& item : *decoded) {
        DerivedPoint point;
        point.id = text(item.get<"id">());
        point.name = text(item.get<"name">());
        point.unit = text(item.get<"unit">());
        point.unitMode = text(item.get<"unitMode">(), "fixed");
        point.kind = text(item.get<"kind">());
        point.valueType = text(item.get<"valueType">());
        point.dataType = text(item.get<"dataType">());
        point.rounding = text(item.get<"rounding">());
        point.expression = text(item.get<"expression">());
        // sourceAlias 只对窗口计算有意义，公式派生点不携带。
        if (point.kind != "expression") {
            point.sourceAlias = text(item.get<"sourceAlias">());
        }
        point.windowSeconds = item.get<"windowSeconds">().value_or(0);
        point.maxAgeSeconds = item.get<"maxAgeSeconds">().value_or(300);
        point.visible = item.get<"visible">().value_or(true);
        if (const auto& inputs = item.get<"inputs">()) {
            point.inputs.reserve(inputs->size());
            for (const auto& input : *inputs) {
                point.inputs.emplace_back(text(input.get<"alias">()), text(input.get<"pointId">()));
            }
        }
        if (const auto& rules = item.get<"unitRules">()) {
            point.unitRules.reserve(rules->size());
            for (const auto& rule : *rules) {
                point.unitRules.push_back({ text(rule.get<"condition">()), text(rule.get<"unit">()) });
            }
        }
        points.push_back(std::move(point));
    }
    return points;
}

} // namespace

std::string_view derivedDataType(const DerivedPoint& point) {
    return point.dataType.empty() ? defaultDerivedDataType(point.valueType) : std::string_view(point.dataType);
}

bool derivedIntegerType(std::string_view type) {
    return type == "INT8" || type == "UINT8" || type == "INT16" || type == "UINT16" || type == "INT32" || type == "UINT32" || type == "INT64" || type == "UINT64";
}

// 旧协议仅用 boolean_result 表达 BOOL / FLOAT64，不能表示其余类型或整数舍入方式。
bool hasExtendedDerivedOutput(const DerivedPoint& point) {
    return derivedDataType(point) != defaultDerivedDataType(point.valueType) || !point.rounding.empty();
}

// 汇总公式与单位条件的最低函数级别，以及高于指定级别的函数名（按出现顺序去重）。
DerivedFunctionRequirements derivedFunctionRequirements(const DerivedPoint& point, unsigned level) {
    DerivedFunctionRequirements required{ .level = utils::Expression::kBasicFunctionLevel };
    std::vector<std::string_view> functions;
    const auto collect = [&](std::string_view text) {
        const service::utils::Expression expression(text);
        required.level = (std::max)(required.level, expression.requiredFunctionLevel());
        for (const auto name : expression.functionsAbove(level)) {
            if (std::find(functions.begin(), functions.end(), name) == functions.end()) {
                functions.push_back(name);
            }
        }
    };
    if (point.kind == "expression") {
        collect(point.expression);
    }
    for (const auto& rule : point.unitRules) {
        collect(rule.condition);
    }
    for (const auto name : functions) {
        if (!required.names.empty()) {
            required.names += "、";
        }
        required.names += name;
    }
    return required;
}

// 按依赖拓扑排序；设备级配置可引用其他来源的采集点和派生点。
std::vector<DerivedPoint> orderDerivedPoints(const ruvia::json_value& config, std::span<const ruvia::json_value> sources) {
    auto points = decodeDerivedPoints(config);
    std::set<std::string, std::less<>> physical;
    // UUID 的文本大小写在数据库中表示同一个点；跨来源时必须按同一身份检查冲突。
    const auto canonicalId = [](std::string_view id) {
        const auto parsed = ruvia::uuid::try_parse(id);
        return parsed ? parsed->to_string() : std::string(id);
    };
    std::set<std::string, std::less<>> canonicalPhysical;
    const auto collectSource = [&](const ruvia::json_value& source) {
        std::set<std::string, std::less<>> sourceIds;
        std::set<std::string, std::less<>> canonicalSourceIds;
        const auto catalog = common::derivedRecord<SourceCatalog>(source);
        const auto collect = [&](const SourceItems& items) {
            for (const auto& item : items) {
                if (const auto point = item.get<SourcePoint>()) {
                    sourceIds.emplace(point->get<"id">().view());
                }
            }
        };
        for (const auto* items : { &catalog.get<"registers">(), &catalog.get<"areas">(), &catalog.get<"points">() }) {
            if (*items) {
                collect(**items);
            }
        }
        if (const auto& functions = catalog.get<"funcs">()) {
            for (const auto& item : *functions) {
                if (const auto function = item.get<SourceFunction>(); function && function->get<"dir">().view() == "UP") {
                    collect(function->get<"elements">());
                }
            }
        }
        for (const auto& id : sourceIds) {
            if (!physical.insert(id).second) {
                throw pointError(DerivedPointErrorCode::sourceIdConflict, id);
            }
            if (!sources.empty()) {
                canonicalSourceIds.insert(canonicalId(id));
            }
        }
        if (!sources.empty()) {
            for (const auto& id : canonicalSourceIds) {
                if (!canonicalPhysical.insert(id).second) {
                    throw pointError(DerivedPointErrorCode::sourceIdConflict, id);
                }
            }
        }
    };
    collectSource(config);
    for (const auto& source : sources) {
        collectSource(source);
        auto sourcePoints = decodeDerivedPoints(source);
        points.insert(points.end(), std::make_move_iterator(sourcePoints.begin()), std::make_move_iterator(sourcePoints.end()));
    }
    std::map<std::string, std::size_t, std::less<>> index;
    std::set<std::string, std::less<>> canonicalDerived;
    for (std::size_t i = 0; i < points.size(); ++i) {
        const auto canonical = sources.empty() ? std::string{} : canonicalId(points[i].id);
        if (physical.contains(points[i].id) || (!sources.empty() && canonicalPhysical.contains(canonical))) {
            throw pointError(DerivedPointErrorCode::physicalIdConflict, points[i].id);
        }
        if (!index.emplace(points[i].id, i).second || (!sources.empty() && !canonicalDerived.insert(canonical).second)) {
            throw pointError(DerivedPointErrorCode::duplicateId, points[i].id);
        }
    }
    std::vector<DerivedPoint> ordered;
    ordered.reserve(points.size());
    std::vector<unsigned> visited(points.size());
    const auto visit = [&](auto&& self, std::size_t i) -> void {
        if (visited[i] == 2) {
            return;
        }
        if (visited[i] == 1) {
            throw pointError(DerivedPointErrorCode::cycle, points[i].id);
        }
        visited[i] = 1;
        for (const auto& [alias, id] : points[i].inputs) {
            const auto found = index.find(id);
            if (found != index.end()) {
                self(self, found->second);
            } else if (!physical.contains(id)) {
                throw pointError(DerivedPointErrorCode::unknownInput, points[i].id);
            }
        }
        visited[i] = 2;
        ordered.push_back(std::move(points[i]));
    };
    for (std::size_t i = 0; i < points.size(); ++i) {
        visit(visit, i);
    }
    return ordered;
}

common::DerivedPointPort pointPort() {
    return { .decode = decodeDerivedPoints, .order = orderDerivedPoints, .integerType = derivedIntegerType, .requirements = derivedFunctionRequirements, .extendedOutput = hasExtendedDerivedOutput };
}

namespace {

RUVIA_MODEL(WindowSample, RUVIA_REQUIRED_FIELD(sample_time_ms, std::int64_t), RUVIA_REQUIRED_FIELD(value, double));
RUVIA_MODEL(WindowWire, RUVIA_REQUIRED_FIELD(unit, ruvia::model_string), RUVIA_REQUIRED_FIELD(overflowUntil, std::int64_t), RUVIA_REQUIRED_FIELD(samples, ruvia::model_array<WindowSample>));
RUVIA_MODEL(StoredSample, RUVIA_REQUIRED_FIELD(value, ruvia::json_value, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(unit, ruvia::model_string), RUVIA_REQUIRED_FIELD(quality, ruvia::model_string), RUVIA_REQUIRED_FIELD(sample_time_ms, std::int64_t), RUVIA_OPTIONAL_FIELD(scalarType, std::uint64_t));
RUVIA_MODEL(StateWire, RUVIA_REQUIRED_FIELD(latest, ruvia::model_map<StoredSample>), RUVIA_REQUIRED_FIELD(windows, ruvia::model_map<WindowWire>));

// 采集值和旧检查点都可能缺少元数据；新检查点的写入字段仍然必填。
// value 保留原始 token，scalarType 用于还原数值的符号和浮点类型。
RUVIA_MODEL(SampleRecord, RUVIA_OPTIONAL_FIELD(value, ruvia::json_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(quality, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(sample_time_ms, std::int64_t, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(scalarType, std::int64_t, RUVIA_NULLABLE));
RUVIA_MODEL(WindowRecord, RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(overflowUntil, std::int64_t, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(samples, ruvia::model_array<ruvia::json_value>, RUVIA_NULLABLE));
RUVIA_MODEL(StateRecordView, RUVIA_OPTIONAL_FIELD(latest, ruvia::json_object, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(windows, ruvia::json_object, RUVIA_NULLABLE));

ruvia::json_value scalarToken(const Sample& sample) {
    static const auto kTrue = ruvia::json_value::parse("true").value();
    static const auto kFalse = ruvia::json_value::parse("false").value();
    if (sample.scalar) {
        return std::visit([](auto number) -> ruvia::json_value {
            using Value = std::decay_t<decltype(number)>;
            if constexpr (std::is_same_v<Value, bool>) {
                return number ? kTrue.clone() : kFalse.clone();
            } else if constexpr (std::is_integral_v<Value>) {
                char buffer[32];
                const auto [end, ec] = std::to_chars(buffer, buffer + sizeof(buffer), number);
                if (ec == std::errc{}) {
                    return ruvia::json_value::parse(std::string(buffer, static_cast<std::size_t>(end - buffer))).value();
                }
            }
            return ruvia::json_value::parse(ruvia::to_json(number)).value();
        },
                          *sample.scalar);
    }
    return sample.value ? ruvia::json_value::parse(ruvia::to_json(*sample.value)).value() : ruvia::json_value{};
}
} // namespace

message::ReportedPoint Calculation::pointValue(const common::DerivedPoint& definition, const Sample& sample) {
    message::ReportedPoint point;
    auto value = scalarToken(sample);
    point.set<"name">(definition.name).set<"value_text">(value.view()).set<"value">(std::move(value)).set<"unit">(sample.unit).set<"quality">(sample.quality).set<"sample_time_ms">(sample.at).set<"derived">(true).set<"visible">(definition.visible).set<"dataType">(derivedDataType(definition));
    return point;
}

std::string StateCodec::encode(const State& state) {
    StateWire result;
    auto& latest = result.ensure<"latest">();
    auto& windows = result.ensure<"windows">();
    latest.reserve(state.latest.size());
    windows.reserve(state.windows.size());
    for (const auto& [id, sample] : state.latest) {
        auto& point = latest.insert_or_assign(id);
        point.set<"value">(scalarToken(sample)).set<"unit">(sample.unit).set<"quality">(sample.quality).set<"sample_time_ms">(sample.at);
        if (sample.scalar) {
            point.set<"scalarType">(static_cast<std::uint64_t>(sample.scalar->index()));
        }
    }
    for (const auto& [id, window] : state.windows) {
        auto& encoded = windows.insert_or_assign(id);
        encoded.set<"unit">(window.unit).set<"overflowUntil">(window.overflowUntil);
        auto& samples = encoded.ensure<"samples">();
        samples.reserve(window.samples.size());
        for (const auto& [at, value] : window.samples) {
            samples.emplace_back().set<"sample_time_ms">(at).set<"value">(value);
        }
    }
    return ruvia::to_json(result);
}

namespace {
Sample readSample(const auto& point, std::int64_t timestamp, std::optional<std::int64_t> type) {
    const std::optional<ruvia::json_value>& raw = point.template get<"value">();
    Sample result;
    result.at = timestamp;
    if (raw) {
        if (const auto boolean = raw->get<bool>()) {
            result.value = *boolean ? 1 : 0;
            result.scalar = *boolean;
        } else if (const auto number = raw->get<double>(); number && std::isfinite(*number)) {
            result.value = *number;
            result.scalar = *number;
            if (type != 3) {
                if (const auto integer = raw->get<std::int64_t>(); integer && type != 2) {
                    result.scalar = *integer;
                } else if (const auto unsignedValue = raw->get<std::uint64_t>()) {
                    result.scalar = *unsignedValue;
                }
            }
        }
    }
    if (const auto& unit = point.template optional<"unit">()) {
        result.unit = unit->view();
    }
    if (const auto& quality = point.template optional<"quality">()) {
        result.quality = quality->view();
    } else if (result.value) {
        result.quality = "good";
    }
    return result;
}

Sample legacySample(const ruvia::json_value& value) {
    const auto record = common::derivedRecord<SampleRecord>(value);
    return readSample(record, record.get<"sample_time_ms">().value_or(0), record.get<"scalarType">());
}
} // namespace

Sample StateCodec::sample(const message::ReportedPoint& point, std::int64_t timestamp) {
    auto result = readSample(point, point.get<"sample_time_ms">().value_or(timestamp), {});
    const auto& raw = point.get<"value">();
    if (!raw || !raw->is_string()) {
        return result;
    }
    // BCD 按协议保留原始位宽；只在计算输入处转成数值，不能把 HEX 或文本编号当十进制。
    const auto& encoding = point.get<"type">();
    const auto& type = encoding ? encoding : point.get<"dataType">();
    if (!type || (type->view() != "BCD" && type->view() != "BCD_SIGNED")) {
        return result;
    }
    const auto text = raw->get<ruvia::model_string>().value();
    if (const auto number = ruvia::parse_finite_float<double>(text.view())) {
        result.value = *number;
        result.scalar = *number;
        if (!point.get<"quality">()) {
            result.quality = "good";
        }
    }
    return result;
}

State StateCodec::decode(std::string_view wire) {
    State state;
    if (wire.empty()) {
        return state;
    }
    const auto restoreSample = [](Window& window, std::int64_t at, const std::optional<double>& value) {
        if (!value) {
            return;
        }
        if (window.samples.size() == 4096) {
            throw std::runtime_error("derived window capacity exceeded");
        }
        window.samples.emplace_back(at, *value);
    };
    // 当前检查点直接按写入模型读取；窗口中的数值无需再为每个样本建立 JSON 文档。
    if (const auto current = ruvia::parse_json<StateWire>(wire)) {
        for (const auto& entry : current->get<"latest">()) {
            const auto& point = entry.value_;
            state.latest.emplace(entry.key_.view(), readSample(point, point.get<"sample_time_ms">(), point.get<"scalarType">()));
        }
        for (const auto& entry : current->get<"windows">()) {
            auto& window = state.windows[std::string(entry.key_.view())];
            window.unit = entry.value_.get<"unit">().view();
            window.overflowUntil = entry.value_.get<"overflowUntil">();
            for (const auto& point : entry.value_.get<"samples">()) {
                restoreSample(window, point.get<"sample_time_ms">(), point.get<"value">());
            }
        }
        return state;
    }
    // 老检查点可缺少记录或窗口属性，也可能保存未转换成 double 的布尔样本。
    const auto parsedValue = ruvia::json_value::parse(wire);
    if (!parsedValue.has_value()) {
        throw std::invalid_argument("invalid derived state");
    }
    const auto record = common::derivedRecord<StateRecordView>(*parsedValue);
    if (const auto& latest = record.get<"latest">()) {
        (void)latest->for_each_field([&](std::string_view id, const ruvia::json_value& raw) {
            state.latest[std::string(id)] = legacySample(raw);
            return true;
        });
    }
    if (const auto& windows = record.get<"windows">()) {
        (void)windows->for_each_field([&](std::string_view id, const ruvia::json_value& item) {
            const auto stored = common::derivedRecord<WindowRecord>(item);
            auto& window = state.windows[std::string(id)];
            if (const auto& unit = stored.get<"unit">()) {
                window.unit = unit->view();
            }
            if (const auto& overflow = stored.get<"overflowUntil">()) {
                window.overflowUntil = *overflow;
            }
            if (const auto& samples = stored.get<"samples">()) {
                for (const auto& point : *samples) {
                    const auto parsed = legacySample(point);
                    restoreSample(window, parsed.at, parsed.value);
                }
            }
            return true;
        });
    }
    return state;
}

} // namespace service::derived
