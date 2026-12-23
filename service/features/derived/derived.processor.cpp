#include "service/features/derived/derived.processor.h"

#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>
#include <utility>

#include <ruvia/model_json.h>

#include "service/features/ingest/telemetry.protocol.h"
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

std::string progress(const Trigger& trigger) {
    auto position = std::to_string(trigger.get<"epoch">()) + ':' + std::to_string(trigger.get<"at">()) + ':';
    position += trigger.get<"sequence">().view();
    return derivedMessageId(trigger.get<"record">().view(), position);
}

std::string expiryId(std::string_view position, std::int64_t at, std::string_view identity) {
    return derivedMessageId(position, std::to_string(at) + ':' + std::string(identity));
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
    telemetry::contract::normalize(output);
}

Input derivedMessage(const DeviceCalculation& device, const Input& input, const Samples& outputs, std::int64_t at) {
    Input result;
    result.messageId = derivedMessageId(input.messageId, device.stateKey);
    result.acquisitionId = result.messageId;
    result.causationId = input.messageId;
    result.configurationDigest = input.configurationDigest;
    result.configurationEpoch = input.configurationEpoch;
    result.linkId = input.linkId;
    result.deviceId = input.deviceId;
    result.deviceCode = input.deviceCode;
    result.protocol = input.protocol;
    result.connectionId = input.connectionId;
    result.storagePolicy = input.storagePolicy;
    result.storageIntervalSeconds = input.storageIntervalSeconds;
    result.onlineWindowMs = input.onlineWindowMs;
    result.source = "derived";
    result.sequence = input.sequence + ":1";
    result.observedAtMs = at;
    result.occurredAtMs = (std::max)(input.occurredAtMs, at);
    setOutputs(result, device, outputs);
    return result;
}

std::shared_ptr<const Trigger> triggerFor(const Input& input, std::string_view key, std::int64_t at) {
    auto trigger = std::make_shared<Trigger>();
    trigger->set<"device">(input.deviceId).set<"link">(input.linkId).set<"model">(input.modelId).set<"code">(input.deviceCode).set<"protocol">(input.protocol).set<"connection">(input.connectionId).set<"policy">(input.storagePolicy).set<"interval">(input.storageIntervalSeconds).set<"onlineWindow">(input.onlineWindowMs).set<"digest">(input.configurationDigest).set<"epoch">(input.configurationEpoch).set<"key">(key).set<"record">(input.messageId).set<"sequence">(input.sequence).set<"at">(at);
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

bool DerivedPointProcessor::matches(const Input& input, std::string_view key) {
    return input.messageId == expiryId(input.causationId, input.observedAtMs, key);
}

std::optional<DeviceCalculation> DerivedPointProcessor::prepare(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources, std::string_view snapshotDigest) {
    const auto parsed = ruvia::json_value::parse(configuration);
    if (!parsed) {
        return std::nullopt;
    }
    auto definitions = orderDerivedPoints(*parsed, sourceValues(sources));
    if (definitions.empty()) {
        return std::nullopt;
    }
    return compile(configuration, identity(deviceId, configuration, sources, snapshotDigest), !sources.empty() || !snapshotDigest.empty(), std::move(definitions));
}

std::string DerivedPointProcessor::project(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources, std::string_view snapshotDigest, std::shared_ptr<const DeviceCalculation>* prepared) {
    if (prepared) {
        prepared->reset();
    }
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
    auto key = identity(deviceId, configuration, sources, snapshotDigest);
    const bool separate = !sources.empty() || !snapshotDigest.empty();
    plan.set<"key">(key).set<"separate">(separate);
    auto& ordered = plan.ensure<"derivedPoints">();
    ordered.reserve(byId.size());
    auto definitions = orderDerivedPoints(*parsed, documents);
    for (const auto& point : definitions) {
        ordered.push_back(std::move(byId.at(point.id)));
    }
    auto wire = ruvia::to_json(plan);
    if (prepared) {
        *prepared = std::make_shared<const DeviceCalculation>(compile(wire, std::move(key), separate, std::move(definitions)));
    }
    return wire;
}

void Checkpoint::restore(std::string_view json) {
    if (json.empty() || json == "{}") {
        *this = {};
        return;
    }
    auto stored = ruvia::parse_json<persistence::StoredCalculation>(json).value();
    const auto plan = stored.get<"plan">().view();
    if (!program_ || program_->configuration != plan) {
        program_ = loadPlan(plan);
    }
    state_ = StateCodec::decode(stored.get<"state">().view());
    trigger_ = std::make_shared<const Trigger>(std::move(stored).take<"trigger">());
    due_ = program_->calculation.nextDeadline(state_, trigger_->get<"at">());
}

std::string Checkpoint::encode() const {
    if (!program_) {
        return "{}";
    }
    persistence::StoredCalculation stored;
    stored.set<"plan">(program_->configuration).set<"trigger">(*trigger_).set<"state">(ruvia::json_value::parse(StateCodec::encode(state_)).value());
    return ruvia::to_json(stored);
}

Input Checkpoint::expiry(const Trigger& trigger, std::int64_t due) {
    Input input;
    input.eventKind = "derived_expiry";
    input.source = "derived";
    input.causationId = progress(trigger);
    input.acquisitionId = input.messageId = expiryId(input.causationId, due, trigger.get<"key">().view());
    input.deviceId = trigger.get<"device">().view();
    input.linkId = trigger.get<"link">().view();
    input.modelId = trigger.get<"model">().view();
    input.deviceCode = trigger.get<"code">().view();
    input.protocol = trigger.get<"protocol">().view();
    input.connectionId = trigger.get<"connection">().view();
    input.storagePolicy = trigger.get<"policy">().view();
    input.storageIntervalSeconds = trigger.get<"interval">();
    input.onlineWindowMs = trigger.get<"onlineWindow">();
    input.configurationDigest = trigger.get<"digest">().view();
    input.configurationEpoch = trigger.get<"epoch">();
    input.observedAtMs = input.occurredAtMs = due;
    input.valuesJson = R"({"values":{}})";
    return input;
}

std::optional<Input> Checkpoint::advance(Input& input) {
    if (input.eventKind == "derived_expiry") {
        input.eventKind = "skip";
        if (!due_ || *due_ != input.observedAtMs || input.deviceId != trigger_->get<"device">().view() ||
            input.configurationEpoch != trigger_->get<"epoch">() || input.configurationDigest != trigger_->get<"digest">().view() ||
            input.causationId != progress(*trigger_) || !DerivedPointProcessor::matches(input, program_->stateKey)) {
            return std::nullopt;
        }
        if (input.derivedRevoked || input.historyOnly) {
            *this = {};
            return std::nullopt;
        }
        const auto at = *due_;
        const auto outputs = program_->calculation.advance(state_, {}, at);
        due_ = program_->calculation.nextDeadline(state_, at);
        auto advanced = std::make_shared<Trigger>(trigger_->clone());
        advanced->set<"at">(at);
        trigger_ = std::move(advanced);
        if (!outputs.empty()) {
            input.eventKind = "sample";
            input.causationId = derivedMessageId(trigger_->get<"record">().view(), std::to_string(at));
            input.acquisitionId = input.messageId = derivedMessageId(input.causationId, program_->stateKey);
            if (program_->multipleSources) {
                input.modelId.clear();
            }
            setOutputs(input, *program_, outputs);
        }
        return std::nullopt;
    }
    if (input.historyOnly || input.source == "derived" || (!program_ && input.derivedJson.empty())) {
        return std::nullopt;
    }
    if (trigger_ && ((!input.sequence.empty() && input.sequence <= trigger_->get<"sequence">().view()) || (input.configurationEpoch >= 0 && input.connectionId == trigger_->get<"connection">().view() && input.configurationEpoch < trigger_->get<"epoch">()))) {
        return std::nullopt;
    }
    if (input.protocol == "SL651") {
        const auto report = ruvia::parse_json<DerivedReport>(input.valuesJson).value();
        if (report.get<"values">().empty()) {
            return std::nullopt;
        }
    }
    if (input.derivedJson.empty()) {
        // An unversioned Edge readback reports scalars, not a replacement
        // acquisition plan. Only a configuration-bearing input can retire it.
        if (input.source != "edge" || input.configurationEpoch >= 0) {
            *this = {};
        }
        return std::nullopt;
    }
    const bool newProgram = !program_ || program_->configuration != input.derivedJson;
    if (newProgram) {
        program_ = loadPlan(input.derivedJson);
    }
    if (newProgram || (trigger_ && (input.configurationEpoch != trigger_->get<"epoch">() || input.configurationDigest != trigger_->get<"digest">().view()))) {
        trigger_.reset();
        state_ = {};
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
    } else {
        addPoints(points, device, state_.latest);
        envelope.insert_or_assign("values", ruvia::json_value::parse(ruvia::to_json(points)).value());
        input.valuesJson = ruvia::to_json(envelope);
        telemetry::contract::normalize(input);
    }
    return std::nullopt;
}

std::vector<Input> DerivedPointProcessor::replayHistory(const DeviceCalculation& device, const std::vector<Input>& inputs, State* persisted, const Input* preceding) {
    State fresh;
    auto& state = persisted ? *persisted : fresh;
    std::vector<Input> result;
    const auto precedingTime = preceding ? message::effectiveObservedAt(preceding->observedAtMs, preceding->occurredAtMs) : 0;
    std::optional<std::int64_t> deadline = preceding ? device.calculation.nextDeadline(state, precedingTime) : std::nullopt;
    const Input* previous = preceding;
    for (const auto& input : inputs) {
        const auto at = message::effectiveObservedAt(input.observedAtMs, input.occurredAtMs);
        while (previous && deadline && *deadline < at) {
            const auto expiredAt = *deadline;
            const auto outputs = device.calculation.advance(state, {}, expiredAt);
            if (!outputs.empty()) {
                auto output = derivedMessage(device, *previous, outputs, expiredAt);
                output.causationId = derivedMessageId(previous->messageId, std::to_string(expiredAt));
                output.acquisitionId = output.messageId = derivedMessageId(output.causationId, device.stateKey);
                output.historyOnly = true;
                result.push_back(std::move(output));
            }
            deadline = device.calculation.nextDeadline(state, expiredAt);
        }
        const auto outputs = device.calculation.advance(state, inputSamples(device, input), at);
        if (!outputs.empty()) {
            auto output = derivedMessage(device, input, outputs, at);
            output.historyOnly = true;
            result.push_back(std::move(output));
        }
        deadline = device.calculation.nextDeadline(state, at);
        previous = &input;
    }
    return result;
}

} // namespace service::derived
