#include "service/features/collector/command/command.processor.h"

#include <utility>

#include "service/features/packet_log/packet_log.transport.h"

namespace service::collector {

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

void CollectorCommandProcessor::track(message::ProtocolTask&& task) {
    pending_.try_emplace(task.messageId, std::move(task));
}

bool CollectorCommandProcessor::startSend(std::string_view commandId, std::int64_t nowMs, CommandStep step) {
    auto current = pending_.find(commandId);
    if (current == pending_.end()) {
        const auto* broadcast = taskForCausation(commandId);
        return broadcast && !broadcast->expired(nowMs);
    }
    auto& pending = current->second;
    if (step == CommandStep::Continuation) {
        return pending.started;
    }
    if (pending.started || pending.task.expired(nowMs)) {
        return false;
    }
    pending.started = step == CommandStep::Request;
    return true;
}

void CollectorCommandProcessor::startBroadcast(const message::ProtocolTask& task, std::size_t targets) {
    pending_.try_emplace(task.messageId, task);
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

void CollectorCommandProcessor::finish(std::string_view commandId, bool success, std::string_view reason, std::string_view remoteAddress) {
    if (commandId.empty()) {
        return;
    }
    const auto child = broadcastParents_.find(commandId);
    if (child != broadcastParents_.end()) {
        const auto parentId = child->second;
        broadcastParents_.erase(child);
        const auto broadcast = broadcasts_.find(parentId);
        if (broadcast == broadcasts_.end()) {
            return;
        }
        service::packet_log::Context childContext;
        childContext.workerIndex = workerIndex_;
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
            return;
        }
        const auto aggregateSuccess = broadcast->second.anySuccess;
        const auto aggregateReason = broadcast->second.reason.empty()
            ? std::string("discovery_window_closed")
            : broadcast->second.reason;
        broadcasts_.erase(broadcast);
        service::packet_log::Context aggregateContext;
        aggregateContext.workerIndex = workerIndex_;
        aggregateContext.operation = "broadcast";
        aggregateContext.messageId = parentId;
        service::packet_log::write(
            aggregateSuccess ? service::packet_log::Level::Info : service::packet_log::Level::Warn,
            aggregateSuccess ? "BROADCAST_COMPLETED" : "BROADCAST_FAILED",
            aggregateContext,
            {},
            aggregateReason
        );
        finish(parentId, aggregateSuccess, aggregateReason, {});
        return;
    }
    const auto current = pending_.find(commandId);
    if (current == pending_.end()) {
        return;
    }
    auto& task = current->second.task;
    if (current->second.started && !success) {
        // 拒绝的是后续确认或回读，不代表最初的写入没有生效。
        if (reason == "stale_session_epoch") {
            reason = "connection_lost_after_send";
        } else if (reason == "queue_capacity_exceeded" || reason == "dispatch_deadline_expired") {
            reason = "response_incomplete_after_send";
        }
    }
    service::packet_log::write(
        success ? service::packet_log::Level::Info : service::packet_log::Level::Warn,
        task.kind == "discovery"
            ? (success ? "DISCOVERY_RESULT" : "DISCOVERY_FAILED")
            : (success ? "COMMAND_RESULT" : "COMMAND_FAILED"),
        logContext(task, remoteAddress),
        {},
        reason
    );
    commands_.complete(workerIndex_, std::move(task), success, reason);
    pending_.erase(current);
}

void CollectorCommandProcessor::failUndeliverable(message::ProtocolTask&& task, std::string_view reason, std::string_view remoteAddress) {
    service::packet_log::write(service::packet_log::Level::Warn, "COMMAND_FAILED", logContext(task, remoteAddress), {}, reason);
    commands_.complete(workerIndex_, std::move(task), false, reason);
}

service::packet_log::Context CollectorCommandProcessor::logContext(const message::ProtocolTask& task, std::string_view remoteAddress) const noexcept {
    service::packet_log::Context context;
    context.workerIndex = workerIndex_;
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

} // namespace service::collector
