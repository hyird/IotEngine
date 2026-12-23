#pragma once

#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/model_json.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/telemetry/frame.message.h"
#include "service/features/sync/sync.types.h"

namespace service::sync {

// 归属 Worker 内的数据同步。提交后与上次同步值比较，越过死区的规则各留一个最新源值，
// 由独立任务下发；比较只是预筛，下发前在规则行锁内按库中状态复核。
class SynchronizationProcessor final {
  public:
    using Points = std::map<std::string, message::telemetry::Reading, std::less<>>;

    void invalidate() noexcept { stale_ = true; }

    // 设备重新认领后，上次同步值以库中为准。
    void forget(std::string_view deviceId);

    ruvia::task<void> load(ruvia::db_executor database);

    // 采集事务只写设备自己的候选，不在持有设备锁时等规则锁。
    struct Update final {
        std::string_view device;
        std::string_view rule;
        SourceQueue::Candidate candidate;
    };

    std::optional<ruvia::json_value> capture(std::string_view deviceId, const Points& points, std::span<const message::telemetry::Frame* const> updated, std::vector<Update>& updates) const;
    void committed(std::vector<Update>& updates);
    ruvia::task<void> recover(ruvia::db_executor database, std::function<bool(std::string_view)> owns);

    [[nodiscard]] bool pending() const noexcept { return !pending_.empty(); }

    // 下发全部待办。数据库故障时未完成的保留待办并抛出，由调用方退避重试。
    ruvia::task<void> submit(ruvia::web_worker_context& context, ruvia::stop_token stop);

  private:
    struct Route final {
        Rule rule;
        std::string updatedAt;
        double deadband{};
        SourceQueue values;
    };

    void compare(const std::shared_ptr<Route>& route, SourceQueue::Candidate value);

    bool stale_{ true };
    std::map<std::string, std::vector<std::shared_ptr<Route>>, std::less<>> routes_;
    std::map<std::string, std::shared_ptr<Route>, std::less<>> pending_;
};

} // namespace service::sync
