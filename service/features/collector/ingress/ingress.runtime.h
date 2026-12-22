#pragma once

#include <cstddef>
#include <deque>
#include <functional>
#include <string>
#include <variant>

#include <ruvia/lane_lease.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>

#include "service/features/collector/engine/engine.types.h"

namespace service::collector {

// 一条 FIFO 保证连接、字节、断开事件的顺序。只有字节受容量限制；
// 过载关闭产生的断开事件仍必须交给协议引擎清理。
class IngressQueue final {
  public:
    struct ConnectionEvent {
        bool connected;
        ProtocolConnectionInfo info;
        std::string reason;
    };

    using PacketHandler = std::function<ruvia::task<void>(IngressPacket)>;
    using EventHandler = std::function<ruvia::task<void>(ConnectionEvent)>;
    IngressQueue(ruvia::task_group& scope, PacketHandler consume, EventHandler event, std::size_t capacity = 100000);
    IngressQueue(const IngressQueue&) = delete;
    IngressQueue& operator=(const IngressQueue&) = delete;

    [[nodiscard]] bool push(IngressPacket&& packet);
    void push(ConnectionEvent event);
    void stop() noexcept;

  private:
    void startDrain();
    ruvia::task<void> drain(ruvia::lane_lease lease);

    ruvia::task_group& scope_;
    PacketHandler consume_;
    EventHandler event_;
    std::size_t capacity_;
    std::deque<std::variant<IngressPacket, ConnectionEvent>> work_;
    bool draining_ = false;
    bool stopped_ = false;
};

} // namespace service::collector
