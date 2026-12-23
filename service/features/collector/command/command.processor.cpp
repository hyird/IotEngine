#include "service/features/collector/command/command.processor.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <utility>

#include "service/common/collector/collector.message.h"
#include "service/common/collector/protocol_task.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/uuid.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/features/packet_log/packet_log.transport.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::collector {

bool retryableFailure(std::string_view reason) {
    static constexpr std::array<std::string_view, 12> permanentMarkers{
        "invalid",
        "required",
        "not_supported",
        "mismatch",
        "conflict",
        "queue_full",
        "busy",
        "negative_ack",
        "protocol_route_mismatch",
        "stale_session_epoch",
        "readback",
        "write_ack_missing"
    };
    const auto contains = [reason](std::string_view marker) {
        return reason.find(marker) != std::string_view::npos;
    };
    if (std::any_of(permanentMarkers.begin(), permanentMarkers.end(), contains)) {
        return false;
    }
    return contains("timeout") || contains("temporarily_unavailable") || contains("redis");
}

namespace {

static constexpr std::size_t kCommandStreamCapacity = 10000;
static constexpr std::size_t kCommandResultCapacity = 10000;
constexpr std::size_t kDeadLetterCapacity = 1000;

// 死信条目保留原消息字段，并追加来源条目、失败原因与所属 Worker。
[[nodiscard]] std::vector<message::StreamField> deadLetterFields(
    std::vector<message::StreamField> fields,
    std::string_view sourceEntryId,
    std::string_view reason,
    std::string_view detail,
    std::size_t workerIndex
) {
    fields.push_back({ "source_entry_id", std::string(sourceEntryId) });
    fields.push_back({ "failure_reason", std::string(reason) });
    fields.push_back({ "failure_detail", std::string(detail) });
    fields.push_back({ "worker_id", std::to_string(workerIndex) });
    fields.push_back({ "failed_at_ms", std::to_string(message::utcNowMilliseconds()) });
    return fields;
}

} // namespace

ruvia::task<void> CollectorCommandProcessor::rejectMessage(const message::StreamMessage& message, std::string_view reason, std::string_view detail, std::string_view inputStream) {
    auto fields = deadLetterFields(message.fields, message.id, reason, detail, identity_.index);
    (void)co_await service::messaging::stream::publishAndAcknowledge(redis_, identity_.channels, deadLetterStream_, fields, kDeadLetterCapacity, inputStream, group_, consumer_, message.id);
}

CollectorCommandProcessor::CollectorCommandProcessor(ruvia::redis_executor redis, service::common::UuidV7State& uuidState, const service::common::WorkerIdentity& identity, std::string group, std::string consumer, std::string deadLetterStream)
    : redis_(std::move(redis)), uuidState_(uuidState), identity_(identity),
      group_(std::move(group)), consumer_(std::move(consumer)),
      deadLetterStream_(std::move(deadLetterStream)) {}

ruvia::task<TransmissionReservation> CollectorCommandProcessor::reserveTransmission(
    const ruvia::redis_executor& redis,
    const message::ProtocolTask& task,
    std::int64_t nowMs
) {
    if (task.createdAtMs <= nowMs - message::kCommandLifetimeMs) {
        co_return TransmissionReservation::Expired;
    }
    // 发送前的幂等认领锁：保留一天，避免同一命令被重复发送。
    const auto key = message::collector::commandSentKey(task.messageId);
    const auto claimed = co_await redis.set(key, "1", { .condition_ = ruvia::redis_set_condition::if_absent, .expiration_ = ruvia::redis_set_expiration::expires_after(std::chrono::hours(24)) });
    co_return claimed.applied() ? TransmissionReservation::Reserved : TransmissionReservation::Duplicate;
}

const message::ProtocolTask* CollectorCommandProcessor::taskForCausation(std::string_view causationId) const noexcept {
    auto current = pending_.find(causationId);
    if (current != pending_.end()) {
        return &current->second.task;
    }
    const auto child = broadcastParents_.find(causationId);
    if (child == broadcastParents_.end()) {
        return nullptr;
    }
    current = pending_.find(child->second);
    return current == pending_.end() ? nullptr : &current->second.task;
}

void CollectorCommandProcessor::track(std::string_view stream, std::string_view entryId, const message::ProtocolTask& task) {
    pending_.insert_or_assign(task.messageId, Pending{ std::string(stream), std::string(entryId), task });
}

void CollectorCommandProcessor::startBroadcast(std::string_view stream, std::string_view entryId, const message::ProtocolTask& task, std::size_t targets) {
    track(stream, entryId, task);
    broadcasts_.insert_or_assign(task.messageId, Broadcast{ .remaining = targets });
}

void CollectorCommandProcessor::addBroadcastTarget(std::string childId, std::string_view parentId) {
    broadcastParents_.insert_or_assign(std::move(childId), std::string(parentId));
}

std::vector<std::string> CollectorCommandProcessor::pendingForConnection(std::string_view connectionId) const {
    std::vector<std::string> commandIds;
    for (const auto& [commandId, pending] : pending_) {
        if (pending.task.connectionId == connectionId) {
            commandIds.push_back(commandId);
        }
    }
    return commandIds;
}

ruvia::task<void> CollectorCommandProcessor::finish(std::string_view commandId, bool success, std::string_view reason, std::string_view remoteAddress) {
    if (commandId.empty()) {
        co_return;
    }
    const auto child = broadcastParents_.find(commandId);
    if (child != broadcastParents_.end()) {
        const auto parentId = child->second;
        broadcastParents_.erase(child);
        const auto broadcast = broadcasts_.find(parentId);
        if (broadcast == broadcasts_.end()) {
            co_return;
        }
        service::packet_log::Context childContext;
        childContext.workerIndex = identity_.index;
        childContext.operation = "broadcast";
        childContext.messageId = commandId;
        childContext.causationId = parentId;
        service::packet_log::write(
            success ? service::packet_log::Level::Debug : service::packet_log::Level::Warn,
            success ? "BROADCAST_TARGET_SUCCESS" : "BROADCAST_TARGET_FAILED",
            childContext,
            {},
            reason
        );
        broadcast->second.anySuccess = broadcast->second.anySuccess || success;
        if (!reason.empty()) {
            broadcast->second.reason = reason;
        }
        if (--broadcast->second.remaining != 0) {
            co_return;
        }
        const auto aggregateSuccess = broadcast->second.anySuccess;
        const auto aggregateReason = broadcast->second.reason.empty()
            ? std::string("discovery_window_closed")
            : broadcast->second.reason;
        broadcasts_.erase(broadcast);
        service::packet_log::Context aggregateContext;
        aggregateContext.workerIndex = identity_.index;
        aggregateContext.operation = "broadcast";
        aggregateContext.messageId = parentId;
        service::packet_log::write(
            aggregateSuccess ? service::packet_log::Level::Info : service::packet_log::Level::Warn,
            aggregateSuccess ? "BROADCAST_COMPLETED" : "BROADCAST_FAILED",
            aggregateContext,
            {},
            aggregateReason
        );
        co_await finish(parentId, aggregateSuccess, aggregateReason, {});
        co_return;
    }
    const auto current = pending_.find(commandId);
    if (current == pending_.end()) {
        co_return;
    }
    const auto pending = current->second;
    const std::string id(commandId);
    if (!success && co_await retry(pending.stream, pending.entryId, pending.task, reason, remoteAddress)) {
        pending_.erase(id);
        co_return;
    }
    service::packet_log::write(
        success ? service::packet_log::Level::Info : service::packet_log::Level::Warn,
        pending.task.kind == "discovery"
            ? (success ? "DISCOVERY_RESULT" : "DISCOVERY_FAILED")
            : (success ? "COMMAND_RESULT" : "COMMAND_FAILED"),
        logContext(pending.task, remoteAddress),
        {},
        reason
    );
    co_await finalize(pending.stream, pending.entryId, id, pending.task, success, reason, remoteAddress);
    pending_.erase(id);
}

ruvia::task<void> CollectorCommandProcessor::failUndeliverable(std::string_view stream, std::string_view entryId, const message::ProtocolTask& task, std::string_view reason, std::string_view remoteAddress) {
    if (co_await retry(stream, entryId, task, reason, remoteAddress)) {
        co_return;
    }
    co_await finalize(stream, entryId, task.messageId, task, false, reason, remoteAddress);
}

service::packet_log::Context CollectorCommandProcessor::logContext(const message::ProtocolTask& task, std::string_view remoteAddress) const noexcept {
    service::packet_log::Context context;
    context.workerIndex = identity_.index;
    context.operation = task.kind;
    context.protocol = task.protocol;
    context.linkId = task.linkId;
    context.deviceId = task.deviceId;
    context.deviceCode = task.deviceCode;
    context.connectionId = task.connectionId;
    context.remoteAddress = remoteAddress;
    context.messageId = task.messageId;
    context.causationId = task.causationId;
    context.sessionEpoch = task.sessionEpoch;
    return context;
}

ruvia::task<bool> CollectorCommandProcessor::retry(std::string_view stream, std::string_view entryId, message::ProtocolTask task, std::string_view reason, std::string_view remoteAddress) {
    if (!retryableFailure(reason) || task.attempt >= task.maxAttempts) {
        co_return false;
    }
    ++task.attempt;
    const auto retryReason = "attempt=" + std::to_string(task.attempt) + " reason=" + std::string(reason);
    service::packet_log::write(
        service::packet_log::Level::Warn,
        task.kind == "discovery" ? "DISCOVERY_RETRY" : "COMMAND_RETRY",
        logContext(task, remoteAddress),
        {},
        retryReason
    );
    (void)co_await service::messaging::stream::publishAndAcknowledge(
        redis_,
        identity_.channels,
        stream,
        message::protocolTaskFields(task),
        kCommandStreamCapacity,
        stream,
        group_,
        consumer_,
        entryId
    );
    co_return true;
}

std::vector<message::StreamField> CollectorCommandProcessor::resultFields(std::string_view commandId, const message::ProtocolTask& task, bool success, std::string_view reason) {
    const auto completedAt = std::to_string(message::utcNowMilliseconds());
    return { { "message_id", service::infra::nextUuidV7(uuidState_) },
             { "causation_id", std::string(commandId) },
             { "command_id", std::string(commandId) },
             { "device_id", task.deviceId },
             { "device_code", task.deviceCode },
             { "protocol", task.protocol },
             { "attempt", std::to_string(task.attempt) },
             { "success", success ? "1" : "0" },
             { "reason", std::string(reason) },
             { "worker_id", std::to_string(identity_.index) },
             { "created_at_ms", completedAt },
             { "completed_at_ms", completedAt } };
}

ruvia::task<void> CollectorCommandProcessor::finalize(std::string_view inputStream, std::string_view inputEntryId, std::string_view commandId, const message::ProtocolTask& task, bool success, std::string_view reason, std::string_view remoteAddress) {
    auto results = resultFields(commandId, task, success, reason);
    const auto resultStream = message::commandResultStream();
    if (success) {
        (void)co_await service::messaging::stream::publishAndAcknowledge(
            redis_,
            identity_.channels,
            resultStream,
            results,
            kCommandResultCapacity,
            inputStream,
            group_,
            consumer_,
            inputEntryId
        );
        co_return;
    }

    service::packet_log::write(
        service::packet_log::Level::Error,
        "DEAD_LETTER",
        logContext(task, remoteAddress),
        {},
        reason
    );
    auto deadFields = deadLetterFields(message::protocolTaskFields(task), inputEntryId, reason, {}, identity_.index);
    const std::array publications{
        service::messaging::stream::StreamPublication{ deadLetterStream_, deadFields, kDeadLetterCapacity },
        service::messaging::stream::StreamPublication{ resultStream, results, kCommandResultCapacity }
    };
    (void)co_await service::messaging::stream::publishAllAndAcknowledge(
        redis_,
        identity_.channels,
        publications,
        inputStream,
        group_,
        consumer_,
        inputEntryId
    );
}

} // namespace service::collector
