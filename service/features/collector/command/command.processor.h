#pragma once

#include <cstddef>
#include <map>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/collector/protocol_task.h"
#include "service/features/collector/collector.types.h"
#include "service/features/collector/command/inbox.h"
#include "service/features/packet_log/packet_log.types.h"

namespace service::collector {

// 协议会话只回传命令 ID；接入 Worker 持有任务直到首次终结，绝不重发写入。
class CollectorCommandProcessor final {
  public:
    CollectorCommandProcessor(Commands& commands, std::size_t workerIndex) : commands_(commands), workerIndex_(workerIndex) {}

    CollectorCommandProcessor(const CollectorCommandProcessor&) = delete;
    CollectorCommandProcessor& operator=(const CollectorCommandProcessor&) = delete;

    // 广播子任务返回其父命令。
    [[nodiscard]] const message::ProtocolTask* taskForCausation(std::string_view causationId) const noexcept;

    void track(message::ProtocolTask&& task);

    // 协议队列可能排在长轮询之后；时限只约束第一次写入，不阻止后续回读。
    [[nodiscard]] bool startSend(std::string_view commandId, std::int64_t nowMs, CommandStep step);

    void startBroadcast(const message::ProtocolTask& task, std::size_t targets);

    void addBroadcastTarget(std::string childId, std::string_view parentId);

    [[nodiscard]] std::vector<std::string> pendingForConnection(std::string_view connectionId) const;

    void finish(std::string_view commandId, bool success, std::string_view reason, std::string_view remoteAddress);
    void failUndeliverable(message::ProtocolTask&& task, std::string_view reason, std::string_view remoteAddress);

  private:
    struct Broadcast {
        std::size_t remaining = 0;
        bool anySuccess = false;
        std::string reason;
    };

    [[nodiscard]] service::packet_log::Context logContext(const message::ProtocolTask& task, std::string_view remoteAddress) const noexcept;

    Commands& commands_;
    std::size_t workerIndex_;

    struct Pending {
        message::ProtocolTask task;
        bool started = false;
    };

    std::map<std::string, Pending, std::less<>> pending_;
    std::map<std::string, Broadcast, std::less<>> broadcasts_;
    std::map<std::string, std::string, std::less<>> broadcastParents_;
};

} // namespace service::collector
