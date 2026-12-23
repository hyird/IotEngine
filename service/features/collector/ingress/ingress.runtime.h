#pragma once

#include <cstddef>
#include <deque>
#include <functional>
#include <map>
#include <string>
#include <variant>

#include <ruvia/task.h>
#include <ruvia/task_group.h>

#include "service/features/collector/engine/engine.types.h"

namespace service::collector {

// 每条连接只运行一个消费者；某条连接等待 Redis 时，同 Worker 上的其他连接仍能推进。
// 网络输入同时受单连接和 Worker 两级限制。控制事件来自有界命令批次、在途写和已注册的
// 定时器，不占用网络输入额度；过载时断开和清理也必须排在已接收的字节之后。
class IngressQueue final {
  public:
    struct ConnectionEvent {
        bool connected;
        ProtocolConnectionInfo info;
        std::string reason;
    };

    using PacketHandler = std::function<ruvia::task<void>(IngressPacket)>;
    using EventHandler = std::function<ruvia::task<void>(ConnectionEvent)>;
    IngressQueue(ruvia::task_group& scope, PacketHandler consume, EventHandler event, std::size_t capacity = 100000, std::size_t connectionCapacity = 256);
    IngressQueue(const IngressQueue&) = delete;
    IngressQueue& operator=(const IngressQueue&) = delete;

    [[nodiscard]] bool push(IngressPacket&& packet);
    void push(ConnectionEvent event);
    void post(const std::string& connectionId, ruvia::task<void> operation);
    // 只供队列外的调用方等待自己的操作，失败传回调用方（例如命令流的 PEL 恢复）。
    [[nodiscard]] ruvia::task<void> run(const ruvia::worker_ref& worker, const std::string& connectionId, ruvia::task<void> operation);

    void stop() noexcept { stopped_ = true; }

  private:
    struct Completion;

    struct Operation {
        ruvia::task<void> task;
        Completion* completion = nullptr;
    };

    using Work = std::variant<IngressPacket, ConnectionEvent, Operation>;

    struct Lane {
        std::deque<Work> pending;
        std::size_t packets = 0;
    };

    using Lanes = std::map<std::string, Lane, std::less<>>;

    void enqueue(Lanes::iterator lane, bool inserted, Work work);
    ruvia::task<void> drain(Lanes::iterator lane, Work first);

    ruvia::task_group& scope_;
    PacketHandler consume_;
    EventHandler event_;
    const std::size_t capacity_;
    const std::size_t connectionCapacity_;
    Lanes lanes_;
    std::size_t queuedPackets_ = 0;
    bool stopped_ = false;
};

} // namespace service::collector
