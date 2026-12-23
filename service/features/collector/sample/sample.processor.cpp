#include "service/features/collector/sample/sample.processor.h"

#include <algorithm>
#include <exception>
#include <span>
#include <utility>
#include <vector>

#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/types/uuid.h"
#include "service/features/collector/sample/sample.entity.h"
#include "service/features/collector/sample/sample.types.h"
#include "service/features/derived/derived.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::collector {

CollectorDerivedProcessor::CollectorDerivedProcessor(ruvia::redis_executor redis, service::common::UuidV7State& uuidState, const common::WorkerIdentity& identity)
    : redis_(std::move(redis)), uuidState_(uuidState), identity_(identity) {}

void CollectorDerivedProcessor::reload(const RuntimeSnapshot& snapshot) {
    std::map<std::string, Entry, std::less<>> next;
    for (const auto& device : snapshot.devices) {
        if (device.calculationConfig.empty()) {
            continue;
        }
        if (const auto previous = calculations_.find(device.id);
            previous != calculations_.end() && previous->second.calculation->configuration == device.calculationConfig) {
            next.insert_or_assign(device.id, previous->second);
            continue;
        }
        try {
            if (auto prepared = service::derived::DerivedPointProcessor::prepare(device.id, device.calculationConfig)) {
                next.insert_or_assign(device.id, Entry{ std::make_shared<const service::derived::DeviceCalculation>(std::move(*prepared)), ++revision_ });
            }
        } catch (const std::exception& error) {
            LOG_WARN << "[Collector] derived_config_invalid: device_id=" << device.id << " " << error.what();
        }
    }
    calculations_ = std::move(next);
}

ruvia::task<CollectorDerivedProcessor::Outcome> CollectorDerivedProcessor::append(message::ParsedDeviceMessage& parsed, bool deduplicate) {
    const auto current = calculations_.find(parsed.deviceId);
    if (current == calculations_.end()) {
        const auto stream = message::parsedStream();
        const auto channel = message::consumer::inputChannel(identity_.channels, stream);
        const auto receipt = deduplicate ? message::telemetry::derivedReceiptKey(parsed.messageId) : std::string{};
        const std::string_view keys[]{ stream, channel, receipt };
        const auto fields = message::parsedFields(parsed);
        std::vector<std::string_view> args;
        args.reserve(fields.size() * 2);
        for (const auto& field : fields) {
            args.emplace_back(field.name);
            args.emplace_back(field.value);
        }
        static const ruvia::redis_script script{ kAppendSample };
        const auto reply = co_await redis_.eval_script(script, std::span(keys).first(deduplicate ? 3 : 2), args);
        if (!reply.is_integer()) {
            infra::redis::throwReplyError("append collector sample", reply);
        }
        co_return Outcome{};
    }
    // 持有本次使用的解析结果；等待 Redis 期间快照更新不会使其失效。
    const auto entry = current->second;
    const auto result = co_await service::derived::DerivedPointProcessor::append(redis_, identity_.channels, *entry.calculation, parsed, false, deduplicate);
    const auto latest = calculations_.find(parsed.deviceId);
    if (latest == calculations_.end() || latest->second.revision != entry.revision) {
        co_return Outcome{};
    }
    co_return Outcome{ result.nextDeadline, entry.revision };
}

ruvia::task<CollectorDerivedProcessor::Outcome> CollectorDerivedProcessor::expire(const DeviceDefinition& device, std::string_view connectionId, std::optional<std::uint64_t> revision) {
    const auto current = calculations_.find(device.id);
    if (current == calculations_.end() || (revision && current->second.revision != *revision)) {
        co_return Outcome{};
    }
    const auto entry = current->second;
    message::ParsedDeviceMessage parsed;
    parsed.messageId = service::infra::nextUuidV7(uuidState_);
    parsed.acquisitionId = parsed.messageId;
    parsed.causationId = parsed.messageId;
    parsed.linkId = device.linkId;
    parsed.deviceId = device.id;
    parsed.modelId = device.modelId;
    parsed.deviceCode = device.code;
    parsed.protocol = device.protocol;
    parsed.connectionId = connectionId;
    parsed.observedAtMs = parsed.occurredAtMs = message::utcNowMilliseconds();
    parsed.storagePolicy = device.storagePolicy;
    parsed.storageIntervalSeconds = device.storageIntervalSeconds;
    parsed.onlineWindowMs = std::clamp<std::int64_t>(device.onlineTimeout, 1, 86400) * 1000;
    parsed.source = "derived";
    AcquisitionSummary summary;
    summary.set<"values">(ruvia::model_map<ruvia::json_value>{});
    parsed.valuesJson = ruvia::to_json(summary);
    Outcome outcome{ .revision = entry.revision };
    try {
        const auto result = co_await service::derived::DerivedPointProcessor::append(redis_, identity_.channels, *entry.calculation, parsed, true);
        outcome.nextDeadline = result.nextDeadline;
    } catch (const std::exception& error) {
        LOG_WARN << "[Collector] derived_expiry_failed: " << error.what();
        outcome.nextDeadline = message::utcNowMilliseconds() + 1000;
    }
    const auto latest = calculations_.find(parsed.deviceId);
    if (latest == calculations_.end() || latest->second.revision != entry.revision) {
        co_return Outcome{};
    }
    co_return outcome;
}

} // namespace service::collector
