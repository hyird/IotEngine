#pragma once

#include <array>
#include <cstddef>
#include <deque>
#include <memory>
#include <mutex>
#include <span>
#include <string_view>
#include <vector>

#include <ruvia/worker_ref.h>

#include "service/common/collector/protocol_task.h"
#include "service/infra/worker/wake.h"

namespace service::collector {

// 命令由唯一的派发 Worker 投递。接入 Worker 各自消费两条 FIFO，结果归派发方批量结算。
class Commands final {
  public:
    explicit Commands(std::size_t count) : targets_(count) {}

    void bind(std::size_t index, ruvia::worker_ref worker, std::weak_ptr<infra::WakeLatch> wake);
    void unbind(std::size_t index);
    // 空原因表示准入成功。失败时调用方仍持有任务。
    [[nodiscard]] std::string_view enqueue(std::size_t index, bool high, message::ProtocolTask&& task, std::size_t maximum);
    [[nodiscard]] std::vector<message::ProtocolTask> take(std::size_t index, bool high, std::size_t count);
    void complete(message::ProtocolTask&& task, bool success, std::string_view reason);

    void bindDispatch(ruvia::worker_ref worker, std::weak_ptr<infra::WakeLatch> wake);
    void unbindDispatch();
    void notifyDispatch();
    [[nodiscard]] bool takeDispatchRequest();
    [[nodiscard]] std::vector<message::CommandResult> takeResults();
    void settled(std::span<const message::CommandResult> results);

  private:
    struct Receiver {
        ruvia::worker_ref worker;
        std::weak_ptr<infra::WakeLatch> wake;
        void notify() const;
    };

    struct Target {
        Receiver receiver;
        std::array<std::deque<message::ProtocolTask>, 2> queues;
    };

    std::mutex mutex_;
    std::vector<Target> targets_;
    Receiver dispatcher_;
    bool requested_{};
    std::deque<message::CommandResult> results_;
    // 接受时就为回执占位，取出命令、协议等待以及数据库失败重试都不能腾出名额。
    std::size_t reserved_{};
    std::size_t bytes_{};
};

} // namespace service::collector
