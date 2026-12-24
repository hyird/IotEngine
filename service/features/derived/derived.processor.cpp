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
using message::DeviceCalculation;
using Trigger = persistence::Trigger;
RUVIA_MODEL(Plan, RUVIA_REQUIRED_FIELD(key, ruvia::model_string), RUVIA_REQUIRED_FIELD(separate, bool), RUVIA_REQUIRED_FIELD(derivedPoints, ruvia::model_array<common::DerivedPointConfig>));
RUVIA_MODEL(PlanHeader, RUVIA_REQUIRED_FIELD(key, ruvia::model_string), RUVIA_REQUIRED_FIELD(separate, bool));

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

message::CalculationPlan compile(std::string configuration, std::string key, bool separate, std::vector<common::DerivedPoint> definitions, std::string_view snapshotContent) {
    std::set<std::string, std::less<>> inputs;
    for (const auto& definition : definitions) {
        for (const auto& [alias, id] : definition.inputs) {
            inputs.insert(id);
        }
    }
    for (const auto& definition : definitions) {
        inputs.erase(definition.id);
    }
    return std::make_shared<const DeviceCalculation>(std::move(configuration), std::move(key), Calculation(std::move(definitions)), std::move(inputs), separate, std::string(snapshotContent));
}

message::CalculationPlan loadPlan(std::string_view wire, std::string_view snapshotContent) {
    const auto value = ruvia::json_value::parse(wire).value();
    const auto header = value.get<PlanHeader>().value();
    auto definitions = pointPort().decode(value);
    if (definitions.empty()) {
        throw std::invalid_argument("empty derived plan");
    }
    return compile(std::string(wire), std::string(header.get<"key">().view()), header.get<"separate">(), std::move(definitions), snapshotContent);
}

void addPoints(message::ReportedPoints& fields, const DeviceCalculation& device, const Samples& values) {
    fields.reserve(fields.size() + device.calculation.definitions().size());
    for (const auto& definition : device.calculation.definitions()) {
        if (const auto output = values.find(definition.id); output != values.end()) {
            fields.insert_or_assign(definition.id, Calculation::pointValue(definition, output->second));
        }
    }
}

void setOutputs(Input& output, const DeviceCalculation& device, const Samples& values) {
    auto report = std::make_shared<message::PointReport>();
    addPoints(report->ensure<"values">(), device, values);
    output.report = std::move(report);
}

Input derivedMessage(const DeviceCalculation& device, const Input& input, const Samples& outputs, std::int64_t at) {
    Input result;
    result.acquisitionId = derivedMessageId(input.acquisitionId, device.stateKey);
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

Trigger triggerFor(const Input& input, const DeviceCalculation& device, std::int64_t at) {
    Trigger trigger;
    trigger.set<"device">(input.deviceId).set<"link">(input.linkId).set<"model">(input.modelId).set<"code">(input.deviceCode).set<"protocol">(input.protocol).set<"connection">(input.connectionId).set<"session">(input.sessionEpoch).set<"policy">(input.storagePolicy).set<"interval">(input.storageIntervalSeconds).set<"onlineWindow">(input.onlineWindowMs).set<"digest">(input.configurationDigest).set<"key">(device.stateKey).set<"record">(input.acquisitionId).set<"at">(at);
    if (!device.snapshotContent.empty()) {
        trigger.set<"content">(device.snapshotContent);
    }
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

message::CalculationPlan DerivedPointProcessor::project(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources, std::string_view snapshotDigest) {
    const auto parsed = ruvia::json_value::parse(configuration);
    if (!parsed || !parsed->is_object()) {
        return {};
    }
    const auto documents = sourceValues(sources);
    std::map<std::string, common::DerivedPointConfig, std::less<>> byId;
    const auto collect = [&](const ruvia::json_value& document) {
        auto fields = document.get<common::DerivedElements>();
        if (!fields) {
            throw std::invalid_argument("malformed derived points");
        }
        if (auto points = std::move(*fields).take<"derivedPoints">()) {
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
    return compile(ruvia::to_json(plan), std::move(key), separate, std::move(definitions), snapshotDigest);
}

void Checkpoint::restore(std::string_view json) {
    *this = {};
    if (json.empty() || json == "{}") {
        return;
    }
    auto stored = ruvia::parse_json<persistence::StoredCalculation>(json).value();
    const auto& content = stored.get<"trigger">().get<"content">();
    program_ = loadPlan(stored.get<"plan">().view(), content ? content->view() : std::string_view{});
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
    const auto expiryId = derivedMessageId(trigger.get<"record">().view(), std::to_string(at));
    output.acquisitionId = derivedMessageId(expiryId, program_->stateKey);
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
    if (input.source == "derived" || (!program_ && !input.plan)) {
        return std::nullopt;
    }
    // 没有要素的 SL651 报文只表示设备活动，不移动窗口。
    const bool sl651 = input.protocol == "SL651";
    if (sl651 && input.report->get<"values">().empty()) {
        return std::nullopt;
    }
    if (!input.plan) {
        // Edge 命令回读只带标量，不代表采集计划已撤销；携带配置的样本才能停用派生。
        if (input.source != "edge" || !input.configurationDigest.empty()) {
            *this = {};
        }
        return std::nullopt;
    }
    // 重连或从检查点恢复时对象地址会变化，配置身份不变就保留窗口。
    if (program_ != input.plan) {
        if (program_ && program_->stateKey != input.plan->stateKey) {
            // 升级前仅有报文摘要。只有同一节点、同一设备、同一不可变快照可原地迁移。
            const bool sameLegacySnapshot = !trigger_->get<"content">() && !input.plan->snapshotContent.empty() && !input.configurationDigest.empty() &&
                trigger_->get<"digest">().view() == input.configurationDigest && trigger_->get<"device">().view() == input.deviceId &&
                trigger_->get<"connection">().view() == input.connectionId;
            if (!sameLegacySnapshot) {
                *this = {};
            }
        }
        program_ = input.plan;
    }
    const auto& device = *program_;
    const auto observedAt = message::effectiveObservedAt(input.observedAtMs, input.occurredAtMs);
    auto now = observedAt;
    Samples incoming;
    for (const auto& [id, point] : input.report->get<"values">()) {
        if (!device.inputIds.contains(id.view())) {
            continue;
        }
        auto sample = StateCodec::sample(point, observedAt);
        if (sl651) {
            // Edge 离线解码时还没有平台接收时间。在此排除快钟，不用接收秒替代发报秒。
            if (input.occurredAtMs > 0 && sample.at > input.occurredAtMs) {
                sample.at = observedAt;
            }
            now = (std::max)(now, sample.at);
        }
        incoming.emplace(id.view(), std::move(sample));
    }
    const bool refinedTime = now > observedAt;
    if (trigger_) {
        now = (std::max)(now, trigger_->get<"at">());
    }
    const auto outputs = device.calculation.advance(state_, incoming, now);
    trigger_ = triggerFor(input, device, now);
    due_ = device.calculation.nextDeadline(state_, now);
    if (device.multipleSources) {
        if (!outputs.empty()) {
            return derivedMessage(device, input, outputs, refinedTime ? observedAt : now);
        }
        return std::nullopt;
    }
    auto report = std::make_shared<message::PointReport>(input.report->clone());
    addPoints(report->ensure<"values">(), device, state_.latest);
    input.report = std::move(report);
    return std::nullopt;
}

} // namespace service::derived
