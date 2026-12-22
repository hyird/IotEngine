#include "service/features/derived/derived.processor.h"

#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>

#include <ruvia/model_json.h>

#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/features/derived/derived.entity.h"
#include "service/infra/redis/commands.h"

namespace service::derived {

namespace {
using PointValues = ruvia::model_map<ruvia::json_value>;
RUVIA_MODEL(DerivedReport, RUVIA_REQUIRED_FIELD(values, PointValues));

std::string derivedMessageId(std::string_view input, std::string_view stateKey) {
    const auto hash = utils::sha256Hex(std::string(input) + ':' + std::string(stateKey));
    return hash.substr(0, 8) + '-' + hash.substr(8, 4) + "-5" + hash.substr(13, 3) + "-8" + hash.substr(17, 3) + '-' + hash.substr(20, 12);
}

std::map<std::string, Sample> inputSamples(const DeviceCalculation& device, const message::ParsedDeviceMessage& message, bool expiration = false) {
    const auto parsedRoot = ruvia::json_value::parse(message.valuesJson);
    if (!parsedRoot.has_value()) {
        throw std::runtime_error("invalid telemetry values");
    }
    const auto& root = parsedRoot.value();
    const auto values = root.get<ruvia::json_value>("values").take_value();
    if (!values || !values->is_object()) {
        throw std::runtime_error("sample has no values");
    }
    std::map<std::string, Sample> incoming;
    if (!expiration) {
        const auto at = message::effectiveObservedAt(message.observedAtMs, message.occurredAtMs);
        (void)values->for_each_field([&](std::string_view id, const ruvia::json_value& wire) {
            if (device.inputIds.contains(id)) {
                auto sample = StateCodec::sample(wire, at);
                sample.at = at;
                incoming.emplace(id, std::move(sample));
            }
            return true;
        });
    }
    return incoming;
}

message::ParsedDeviceMessage derivedMessage(const DeviceCalculation& device, const message::ParsedDeviceMessage& input, const std::map<std::string, Sample>& outputs, std::int64_t at) {
    auto result = input;
    result.messageId = derivedMessageId(input.messageId, device.stateKey);
    result.acquisitionId = result.messageId;
    result.causationId = input.messageId;
    result.modelId.clear();
    result.source = "derived";
    result.observedAtMs = at;
    result.occurredAtMs = (std::max)(input.occurredAtMs, at);
    result.rawPayloads.clear();
    result.rawPacketIds.clear();
    DerivedReport report;
    auto& points = report.ensure<"values">();
    points.reserve(outputs.size());
    for (const auto& definition : device.calculation.definitions()) {
        const auto output = outputs.find(definition.id);
        if (output == outputs.end()) {
            continue;
        }
        points.insert_or_assign(definition.id, Calculation::pointValue(definition, output->second));
    }
    result.valuesJson = ruvia::to_json(report);
    return result;
}

template <typename PrepareFn, typename DuplicateDeadlineFn, typename FinishFn>
ruvia::task<Result> runCasTransition(
    const ruvia::redis_executor& redis,
    std::string_view stateKey,
    const ruvia::redis_script& script,
    std::span<const std::string_view> keys,
    PrepareFn&& prepare,
    DuplicateDeadlineFn&& duplicateDeadline,
    FinishFn&& finish
) {
    for (unsigned attempt = 0; attempt < 8; ++attempt) {
        const auto before = (co_await redis.get(stateKey)).value_or(std::string{});
        auto state = StateCodec::decode(before);
        std::vector<std::string> store;
        const auto nextDeadline = prepare(before, state, store);
        const std::vector<std::string_view> args(store.begin(), store.end());
        const auto reply = co_await redis.eval_script(script, keys, args);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            infra::redis::throwReplyError("derived state CAS", reply);
        }
        if (reply.integer() == 0) {
            continue;
        }
        if (reply.integer() == 2) {
            co_return finish(duplicateDeadline(StateCodec::decode(before)), false);
        }
        co_return finish(nextDeadline, true);
    }
    throw std::runtime_error("derived state contention");
}

ruvia::task<Result> appendMultipleSources(const ruvia::redis_executor& redis, const service::message::RedisChannelScope& scope, const DeviceCalculation& device, message::ParsedDeviceMessage& message, bool expiration, bool deduplicate) {
    const auto incoming = inputSamples(device, message, expiration);
    const auto stream = message::parsedStream();
    const auto inputChannel = message::consumer::inputChannel(scope, stream);
    const auto receipt = message::telemetry::derivedReceiptKey(message.messageId);
    std::vector<std::string_view> keys{ device.stateKey, stream, inputChannel };
    if (deduplicate) {
        keys.push_back(receipt);
    }
    bool hasOutputs = false;
    std::int64_t evaluationTime = message::effectiveObservedAt(message.observedAtMs, message.occurredAtMs);
    static const ruvia::redis_script script{ kMultiSourceTransitionScript };
    co_return co_await runCasTransition(
        redis,
        device.stateKey,
        script,
        keys,
        [&](std::string_view before, State& state, std::vector<std::string>& store) {
            evaluationTime = message::effectiveObservedAt(message.observedAtMs, message.occurredAtMs);
            for (const auto& definition : device.calculation.definitions()) {
                if (const auto previousValue = state.latest.find(definition.id); previousValue != state.latest.end()) {
                    evaluationTime = (std::max)(evaluationTime, previousValue->second.at);
                }
            }
            const auto outputs = device.calculation.advance(state, incoming, evaluationTime);
            std::vector<std::vector<message::StreamField>> publications;
            if (!expiration) {
                publications.push_back(message::parsedFields(message));
            }
            if (!outputs.empty()) {
                const auto derived = derivedMessage(device, message, outputs, evaluationTime);
                publications.push_back(message::parsedFields(derived));
            }
            store.assign({ std::string(before), StateCodec::encode(state), std::to_string(publications.size()) });
            for (auto& publication : publications) {
                store.push_back(std::to_string(publication.size() * 2));
                for (auto& field : publication) {
                    store.push_back(std::move(field.name));
                    store.push_back(std::move(field.value));
                }
            }
            hasOutputs = !outputs.empty();
            return device.calculation.nextDeadline(state, evaluationTime);
        },
        [&](const State& decodedBefore) {
            return device.calculation.nextDeadline(decodedBefore, evaluationTime);
        },
        [&](std::optional<std::int64_t> deadline, bool committed) {
            return Result{ deadline, committed && hasOutputs, true };
        }
    );
}
} // namespace

std::optional<DeviceCalculation> DerivedPointProcessor::prepare(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources, std::string_view snapshotDigest) {
    const auto parsed = ruvia::json_value::parse(configuration);
    if (!parsed.has_value()) {
        return std::nullopt;
    }

    std::vector<ruvia::json_value> sourceValues;
    sourceValues.reserve(sources.size());
    for (const auto source : sources) {
        auto value = ruvia::json_value::parse(source);
        if (!value.has_value() || !value.value().is_object()) {
            throw std::invalid_argument("derived source configuration must be an object");
        }
        sourceValues.push_back(std::move(value).value());
    }
    auto definitions = orderDerivedPoints(parsed.value(), sourceValues);
    if (definitions.empty()) {
        return std::nullopt;
    }
    std::set<std::string, std::less<>> inputIds;
    for (const auto& definition : definitions) {
        for (const auto& [alias, id] : definition.inputs) {
            inputIds.insert(id);
        }
    }
    return DeviceCalculation{
        .configuration = std::string(configuration),
        .stateKey = StateRecord::key(deviceId, configuration, sources, snapshotDigest),
        .calculation = Calculation(std::move(definitions)),
        .inputIds = std::move(inputIds),
        .multipleSources = !sources.empty() || !snapshotDigest.empty(),
    };
}

ruvia::task<Result> DerivedPointProcessor::append(const ruvia::redis_executor& redis, const service::message::RedisChannelScope& scope, const DeviceCalculation& device, message::ParsedDeviceMessage& message, bool expiration, bool deduplicate) {
    if (device.multipleSources) {
        co_return co_await appendMultipleSources(redis, scope, device, message, expiration, deduplicate);
    }
    const auto& calculation = device.calculation;
    const auto& definitions = calculation.definitions();
    std::map<std::string, Sample> incoming;
    const auto parsedRoot = ruvia::json_value::parse(message.valuesJson);
    if (!parsedRoot.has_value()) {
        throw std::runtime_error("invalid telemetry values");
    }
    const auto& root = parsedRoot.value();
    const auto values = root.get<ruvia::json_value>("values").take_value();
    if (!values || !values->is_object()) {
        throw std::runtime_error("sample has no values");
    }
    ruvia::model_map<ruvia::json_value> envelope;
    (void)root.for_each_field([&](std::string_view name, const ruvia::json_value& raw) {
        if (name != "values") {
            envelope.insert_or_assign(name, raw.clone());
        }
        return true;
    });
    DerivedReport report;
    auto& fields = report.ensure<"values">();
    if (!expiration) {
        (void)values->for_each_field([&](std::string_view id, const ruvia::json_value& wire) {
            if (device.inputIds.contains(id)) {
                // 输入与本次计算使用同一设备事件时间，避免传输延迟使输入落在计算时间之后。
                incoming[std::string(id)] = StateCodec::sample(wire, message.occurredAtMs);
            }
            fields.insert_or_assign(id, wire.clone());
            return true;
        });
    }
    fields.reserve(fields.size() + definitions.size());
    const auto stream = message::parsedStream();
    const auto receipt = message::telemetry::derivedReceiptKey(message.messageId);
    const auto inputChannel = message::consumer::inputChannel(scope, stream);
    std::vector<std::string_view> keys{ device.stateKey, stream, inputChannel };
    if (deduplicate) {
        keys.push_back(receipt);
    }
    bool hasOutputs = false;
    std::optional<std::string> emittedValuesJson;
    static const ruvia::redis_script script{ kStateTransitionScript };
    co_return co_await runCasTransition(
        redis,
        device.stateKey,
        script,
        keys,
        [&](std::string_view before, State& state, std::vector<std::string>& store) {
            const auto outputs = calculation.advance(state, incoming, message.occurredAtMs);
            const auto after = StateCodec::encode(state);
            for (const auto& definition : definitions) {
                const auto value = state.latest.find(definition.id);
                if (value != state.latest.end() && (!expiration || outputs.contains(definition.id))) {
                    fields.insert_or_assign(definition.id, Calculation::pointValue(definition, value->second));
                } else {
                    // CAS 冲突后上次尝试的结果不属于本次发布。
                    fields.erase(definition.id);
                }
            }
            std::string valuesJson;
            if (envelope.empty()) {
                valuesJson = ruvia::to_json(report);
            } else {
                const ruvia::json_value derived(report);
                envelope.insert_or_assign("values", derived.get<ruvia::json_value>("values").take_value().value());
                valuesJson = ruvia::to_json(envelope);
            }
            store.assign({ std::string(before), after, !expiration || !outputs.empty() ? "1" : "0" });
            // 只替换值字段编码派生样本，不复制原始报文。
            std::swap(message.valuesJson, valuesJson);
            auto publication = message::parsedFields(message);
            std::swap(message.valuesJson, valuesJson);
            store.reserve(store.size() + publication.size() * 2);
            for (auto& field : publication) {
                store.push_back(std::move(field.name));
                store.push_back(std::move(field.value));
            }
            hasOutputs = !outputs.empty();
            emittedValuesJson = std::move(valuesJson);
            return calculation.nextDeadline(state, message.occurredAtMs);
        },
        [&](const State& decodedBefore) {
            return calculation.nextDeadline(decodedBefore, message.occurredAtMs);
        },
        [&](std::optional<std::int64_t> deadline, bool committed) {
            if (committed && emittedValuesJson) {
                message.valuesJson = std::move(*emittedValuesJson);
            }
            return Result{ deadline, committed && hasOutputs, true };
        }
    );
}

std::vector<message::ParsedDeviceMessage> DerivedPointProcessor::replayHistory(const DeviceCalculation& device, const std::vector<message::ParsedDeviceMessage>& inputs, State* persisted, const message::ParsedDeviceMessage* preceding) {
    State fresh;
    auto& state = persisted ? *persisted : fresh;
    std::vector<message::ParsedDeviceMessage> result;
    const auto precedingTime = preceding ? message::effectiveObservedAt(preceding->observedAtMs, preceding->occurredAtMs) : 0;
    std::optional<std::int64_t> deadline = preceding ? device.calculation.nextDeadline(state, precedingTime) : std::nullopt;
    const message::ParsedDeviceMessage* previous = preceding;
    for (const auto& input : inputs) {
        const auto at = message::effectiveObservedAt(input.observedAtMs, input.occurredAtMs);
        while (previous && deadline && *deadline < at) {
            const auto expiredAt = *deadline;
            const auto outputs = device.calculation.advance(state, {}, expiredAt);
            if (!outputs.empty()) {
                auto cause = *previous;
                cause.messageId = derivedMessageId(previous->messageId, std::to_string(expiredAt));
                auto output = derivedMessage(device, cause, outputs, expiredAt);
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
