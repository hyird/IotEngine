#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/collector/protocol_task.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/collector.types.h"
#include "service/features/packet_log/packet_log.types.h"

namespace service::collector {

[[nodiscard]] bool retryableFailure(std::string_view reason);

// 命令生命周期：登记本 Worker 已认领的命令与广播子任务，按失败原因决定重试，
// 终结时发布结果或死信并确认输入条目。实例归所属 Collector Worker，借用其稳定身份（Worker 必须活得更久），不持有连接或协议会话；
// Worker 只负责消费命令、驱动协议引擎并把引擎结果交给本服务。
class CollectorCommandProcessor final {
  public:
    ruvia::task<void> rejectMessage(const message::StreamMessage& message, std::string_view reason, std::string_view detail, std::string_view inputStream);

    CollectorCommandProcessor(ruvia::redis_executor redis, service::common::UuidV7State& uuidState, const service::common::WorkerIdentity& identity, std::string group, std::string consumer, std::string deadLetterStream);

    CollectorCommandProcessor(const CollectorCommandProcessor&) = delete;
    CollectorCommandProcessor& operator=(const CollectorCommandProcessor&) = delete;

    static ruvia::task<TransmissionReservation> reserveTransmission(
        const ruvia::redis_executor& redis,
        const message::ProtocolTask& task,
        std::int64_t nowMs
    );

    // 广播子任务返回其父命令。
    [[nodiscard]] const message::ProtocolTask* taskForCausation(std::string_view causationId) const noexcept;

    void track(std::string_view stream, std::string_view entryId, const message::ProtocolTask& task);

    void startBroadcast(std::string_view stream, std::string_view entryId, const message::ProtocolTask& task, std::size_t targets);

    void addBroadcastTarget(std::string childId, std::string_view parentId);

    [[nodiscard]] std::vector<std::string> pendingForConnection(std::string_view connectionId) const;

    // 广播子任务全部结束后聚合父命令；可重试的失败重新入队，其余发布结果并确认输入条目。
    ruvia::task<void> finish(std::string_view commandId, bool success, std::string_view reason, std::string_view remoteAddress);

    // 未能交给协议会话的命令：可重试则重新入队，否则直接终结。
    ruvia::task<void> failUndeliverable(std::string_view stream, std::string_view entryId, const message::ProtocolTask& task, std::string_view reason, std::string_view remoteAddress);

  private:
    struct Pending {
        std::string stream;
        std::string entryId;
        message::ProtocolTask task;
    };

    struct Broadcast {
        std::size_t remaining = 0;
        bool anySuccess = false;
        std::string reason;
    };

    [[nodiscard]] service::packet_log::Context logContext(const message::ProtocolTask& task, std::string_view remoteAddress) const noexcept;

    ruvia::task<bool> retry(std::string_view stream, std::string_view entryId, message::ProtocolTask task, std::string_view reason, std::string_view remoteAddress);

    [[nodiscard]] std::vector<message::StreamField> resultFields(std::string_view commandId, const message::ProtocolTask& task, bool success, std::string_view reason);

    ruvia::task<void> finalize(std::string_view inputStream, std::string_view inputEntryId, std::string_view commandId, const message::ProtocolTask& task, bool success, std::string_view reason, std::string_view remoteAddress);

    ruvia::redis_executor redis_;
    service::common::UuidV7State& uuidState_;
    const service::common::WorkerIdentity& identity_;
    std::string group_;
    std::string consumer_;
    std::string deadLetterStream_;
    std::map<std::string, Pending, std::less<>> pending_;
    std::map<std::string, Broadcast, std::less<>> broadcasts_;
    std::map<std::string, std::string, std::less<>> broadcastParents_;
};

} // namespace service::collector
