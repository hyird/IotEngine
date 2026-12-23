#include "service/features/derived/derived.processor.h"

#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>
#include <utility>

#include <ruvia/model_json.h>

#include "service/utils/crypto.h"

namespace service::derived {
namespace {
using Input = message::ParsedDeviceMessage;
using Samples = std::map<std::string, Sample>;
using Fields = ruvia::model_map<ruvia::json_value>;
using Trigger = persistence::Trigger;
RUVIA_MODEL(Plan, RUVIA_REQUIRED_FIELD(key, ruvia::model_string), RUVIA_REQUIRED_FIELD(separate, bool), RUVIA_REQUIRED_FIELD(derivedPoints, ruvia::model_array<common::DerivedPointConfig>));
RUVIA_MODEL(PlanHeader, RUVIA_REQUIRED_FIELD(key, ruvia::model_string), RUVIA_REQUIRED_FIELD(separate, bool));
RUVIA_MODEL(DerivedReport, RUVIA_REQUIRED_FIELD(values, Fields));

std::string derivedMessageId(std::string_view input, std::string_view stateKey) {
    const auto hash = utils::sha256Hex(std::string(input) + ':' + std::string(stateKey));
    return hash.substr(0, 8) + '-' + hash.substr(8, 4) + "-5" + hash.substr(13, 3) + "-8" + hash.substr(17, 3) + '-' + hash.substr(20, 12);
}

std::vector<ruvia::json_value> sourceValues(std::span<const std::string_view> sources) {
    std::vector<ruvia::json_value> result;
    result.reserve(sources.size());
    for (const auto source : sources) {
        auto value = ruvia::json_value::parse(source);
        if (!value || !value->is_object()) {
            throw std::invalid_argument("derived source configuration must be an object");
        }
        result.push_back(std::move(*value));
    }
    return result;
}

DeviceCalculation compile(std::string_view configuration, std::string key, bool separate, std::vector<common::DerivedPoint> definitions) {
    std::set<std::string, std::less<>> inputs;
    for (const auto& definition : definitions) {
        for (const auto& [alias, id] : definition.inputs) {
            inputs.insert(id);
        }
    }
    for (const auto& definition : definitions) {
        inputs.erase(definition.id);
    }
    return { std::string(configuration), std::move(key), Calculation(std::move(definitions)), std::move(inputs), separate };
}

std::shared_ptr<const DeviceCalculation> loadPlan(std::string_view wire) {
    const auto value = ruvia::json_value::parse(wire).value();
    const auto header = value.get<PlanHeader>().value();
    auto definitions = pointPort().decode(value);
    if (definitions.empty()) {
        throw std::invalid_argument("empty derived plan");
    }
    return std::make_shared<const DeviceCalculation>(compile(wire, std::string(header.get<"key">().view()), header.get<"separate">(), std::move(definitions)));
}

Samples inputSamples(const DeviceCalculation& device, const Input& input, Fields* envelope = nullptr, Fields* points = nullptr) {
    const auto root = ruvia::json_value::parse(input.valuesJson).value();
    const auto report = root.get<message::PointReport>().value();
    if (envelope) {
        (void)root.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
            if (key != "values") {
                envelope->insert_or_assign(key, value);
            }
            return true;
        });
    }
    Samples incoming;
    const auto at = message::effectiveObservedAt(input.observedAtMs, input.occurredAtMs);
    (void)report.get<"values">().for_each_field([&](std::string_view id, const ruvia::json_value& wire) {
        if (device.inputIds.contains(id)) {
            auto sample = StateCodec::sample(wire, at);
            sample.at = at;
            incoming.emplace(id, std::move(sample));
        }
        if (points) {
            points->insert_or_assign(id, wire);
        }
        return true;
    });
    return incoming;
}

void addPoints(Fields& fields, const DeviceCalculation& device, const Samples& values) {
    fields.reserve(fields.size() + device.calculation.definitions().size());
    for (const auto& definition : device.calculation.definitions()) {
        if (const auto output = values.find(definition.id); output != values.end()) {
            fields.insert_or_assign(definition.id, Calculation::pointValue(definition, output->second));
        }
    }
}

void setOutputs(Input& output, const DeviceCalculation& device, const Samples& values) {
    DerivedReport report;
    addPoints(report.ensure<"values">(), device, values);
    output.valuesJson = ruvia::to_json(report);
}

Input derivedMessage(const DeviceCalculation& device, const Input& input, const Samples& outputs, std::int64_t at) {
    Input result;
    result.messageId = derivedMessageId(input.messageId, device.stateKey);
    result.acquisitionId = result.messageId;
    result.causationId = input.messageId;
    result.configurationDigest = input.configurationDigest;
    result.linkId = input.linkId;
    result.deviceId = input.deviceId;
    result.deviceCode = input.deviceCode;
    result.protocol = input.protocol;
    result.connectionId = input.connectionId;
    result.sessionEpoch = input.sessionEpoch;
    result.historyOnly = input.historyOnly;
    result.storagePolicy = input.storagePolicy;
    result.storageIntervalSeconds = input.storageIntervalSeconds;
    result.onlineWindowMs = input.onlineWindowMs;
    result.source = "derived";
    result.observedAtMs = at;
    result.occurredAtMs = (std::max)(input.occurredAtMs, at);
    setOutputs(result, device, outputs);
    return result;
}

Trigger triggerFor(const Input& input, std::string_view key, std::int64_t at) {
    Trigger trigger;
    trigger.set<"device">(input.deviceId).set<"link">(input.linkId).set<"model">(input.modelId).set<"code">(input.deviceCode).set<"protocol">(input.protocol).set<"connection">(input.connectionId).set<"session">(input.sessionEpoch).set<"policy">(input.storagePolicy).set<"interval">(input.storageIntervalSeconds).set<"onlineWindow">(input.onlineWindowMs).set<"digest">(input.configurationDigest).set<"key">(key).set<"record">(input.messageId).set<"at">(at);
    return trigger;
}
} // namespace

std::string DerivedPointProcessor::identity(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources, std::string_view snapshotDigest) {
    std::string key(deviceId);
    const auto append = [&key](std::string_view value) {
        key += ':' + std::to_string(value.size()) + ':';
        key += value;
    };
    append(configuration);
    for (const auto source : sources) {
        append(source);
    }
    append(snapshotDigest);
    return utils::sha256Hex(key);
}

std::string DerivedPointProcessor::project(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources, std::string_view snapshotDigest) {
    const auto parsed = ruvia::json_value::parse(configuration);
    if (!parsed || !parsed->is_object()) {
        return {};
    }
    const auto documents = sourceValues(sources);
    std::map<std::string, common::DerivedPointConfig, std::less<>> byId;
    const auto collect = [&](const ruvia::json_value& document) {
        auto fields = document.get<common::DerivedElements>().value();
        if (auto points = std::move(fields).take<"derivedPoints">()) {
            for (auto& point : *points) {
                const auto& id = point.get<"id">();
                if (!id || id->empty()) {
                    throw std::invalid_argument("missing derived point id");
                }
                byId.emplace(std::string(id->view()), std::move(point));
            }
        }
    };
    collect(*parsed);
    for (const auto& document : documents) {
        collect(document);
    }
    if (byId.empty()) {
        return {};
    }
    // Parsing as DerivedPointConfig strips vendor fields even inside inputs and rules.
    Plan plan;
    plan.set<"key">(identity(deviceId, configuration, sources, snapshotDigest)).set<"separate">(!sources.empty() || !snapshotDigest.empty());
    auto& ordered = plan.ensure<"derivedPoints">();
    ordered.reserve(byId.size());
    for (const auto& point : orderDerivedPoints(*parsed, documents)) {
        ordered.push_back(std::move(byId.at(point.id)));
    }
    return ruvia::to_json(plan);
}

void Checkpoint::restore(std::string_view json) {
    *this = {};
    if (json.empty() || json == "{}") {
        return;
    }
    auto stored = ruvia::parse_json<persistence::StoredCalculation>(json).value();
    program_ = loadPlan(stored.get<"plan">().view());
    state_ = StateCodec::decode(stored.get<"state">().view());
    trigger_ = std::move(stored).take<"trigger">();
    due_ = program_->calculation.nextDeadline(state_, trigger_->get<"at">());
}

std::string Checkpoint::encode() const {
    if (!program_) {
        return "{}";
    }
    persistence::StoredCalculation stored;
    stored.set<"plan">(program_->configuration).set<"trigger">(trigger_->clone()).set<"state">(ruvia::json_value::parse(StateCodec::encode(state_)).value());
    return ruvia::to_json(stored);
}

std::optional<Input> Checkpoint::expire() {
    const auto at = due_.value();
    const auto outputs = program_->calculation.advance(state_, {}, at);
    due_ = program_->calculation.nextDeadline(state_, at);
    auto& trigger = *trigger_;
    trigger.set<"at">(at);
    if (outputs.empty()) {
        return std::nullopt;
    }
    Input output;
    output.source = "derived";
    output.causationId = derivedMessageId(trigger.get<"record">().view(), std::to_string(at));
    output.acquisitionId = output.messageId = derivedMessageId(output.causationId, program_->stateKey);
    output.deviceId = trigger.get<"device">().view();
    output.linkId = trigger.get<"link">().view();
    if (!program_->multipleSources) {
        output.modelId = trigger.get<"model">().view();
    }
    output.deviceCode = trigger.get<"code">().view();
    output.protocol = trigger.get<"protocol">().view();
    output.connectionId = trigger.get<"connection">().view();
    output.sessionEpoch = trigger.get<"session">();
    output.storagePolicy = trigger.get<"policy">().view();
    output.storageIntervalSeconds = trigger.get<"interval">();
    output.onlineWindowMs = trigger.get<"onlineWindow">();
    output.configurationDigest = trigger.get<"digest">().view();
    output.observedAtMs = output.occurredAtMs = at;
    setOutputs(output, *program_, outputs);
    return output;
}

std::optional<Input> Checkpoint::advance(Input& input) {
    if (input.source == "derived" || (!program_ && input.derivedJson.empty())) {
        return std::nullopt;
    }
    // 没有要素的 SL651 报文只表示设备活动，不移动窗口。
    if (input.protocol == "SL651") {
        const auto report = ruvia::parse_json<DerivedReport>(input.valuesJson).value();
        if (report.get<"values">().empty()) {
            return std::nullopt;
        }
    }
    if (input.derivedJson.empty()) {
        // Edge 命令回读只带标量，不代表采集计划已撤销；携带配置的样本才能停用派生。
        if (input.source != "edge" || !input.configurationDigest.empty()) {
            *this = {};
        }
        return std::nullopt;
    }
    // 计划文本包含配置标识，任何配置变化都会重新开窗。
    if (!program_ || program_->configuration != input.derivedJson) {
        *this = {};
        program_ = loadPlan(input.derivedJson);
    }
    const auto& device = *program_;
    Fields envelope;
    Fields points;
    const auto incoming = device.multipleSources ? inputSamples(device, input) : inputSamples(device, input, &envelope, &points);
    auto at = message::effectiveObservedAt(input.observedAtMs, input.occurredAtMs);
    if (trigger_) {
        at = (std::max)(at, trigger_->get<"at">());
    }
    const auto outputs = device.calculation.advance(state_, incoming, at);
    trigger_ = triggerFor(input, device.stateKey, at);
    due_ = device.calculation.nextDeadline(state_, at);
    if (device.multipleSources) {
        if (!outputs.empty()) {
            return derivedMessage(device, input, outputs, at);
        }
        return std::nullopt;
    }
    addPoints(points, device, state_.latest);
    envelope.insert_or_assign("values", ruvia::json_value::parse(ruvia::to_json(points)).value());
    input.valuesJson = ruvia::to_json(envelope);
    return std::nullopt;
}

} // namespace service::derived
