#pragma once

#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_transaction.h>
#include <ruvia/model_json.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/telemetry/frame.message.h"
#include "service/features/sync/sync.types.h"
#include "service/infra/worker/wake.h"

namespace service::sync {

// 共享只读路由。可变的比较基线和待办仅在接管设备的 Worker 上创建。
struct RouteDefinition final {
    Rule rule;
    std::string updatedAt;
    double deadband{};
};

using RouteCatalog = std::map<std::string, std::vector<std::shared_ptr<const RouteDefinition>>, std::less<>>;
using StoredSources = std::map<std::string, std::string, std::less<>>;

ruvia::task<std::shared_ptr<const RouteCatalog>> loadRoutes(ruvia::db_transaction& database);
ruvia::task<StoredSources> loadSources(ruvia::db_executor database, const RouteCatalog& routes);

// 归属 Worker 内的数据同步。提交后与上次同步值比较，越过死区的规则各留一个最新源值，
// 由独立任务下发；比较只是预筛，下发前在规则行锁内按库中状态复核。
class SynchronizationProcessor final {
  public:
    using Points = std::map<std::string, message::telemetry::Reading, std::less<>>;

    void bind(const std::shared_ptr<const RouteCatalog>& routes);
    void restore(const std::string& deviceId, const std::string& sources);

    // 采集事务只写设备自己的候选，不等规则锁。
    struct Update final {
        std::shared_ptr<const RouteDefinition> route;
        SourceQueue::Candidate candidate;
    };

    std::optional<ruvia::json_value> capture(std::string_view deviceId, const Points& points, std::span<const message::telemetry::Frame* const> updated, std::vector<Update>& updates) const;
    void committed(std::vector<Update>& updates);
    // 接管或提交失败后只查本批缺失状态的设备。
    ruvia::task<void> recover(ruvia::db_executor database, std::span<const std::string_view> ids);

    // 消费协程在两批之间交出源设备；已挂起的下发不能再取走或覆盖重新接入后的候选。
    void forget(std::string_view deviceId);

    // 新候选、目标释放或最近一次重试到期时推进；只在停止时等待所有在途事务。
    ruvia::task<void> submit(ruvia::web_worker_context& context, infra::WakeLatch& wake, ruvia::stop_token stop);

  private:
    struct Route final {
        std::shared_ptr<const RouteDefinition> definition;
        double deadband{};
        SourceQueue values;
        SubmissionWindow::Slot slot{ definition->rule };
    };

    void compare(const std::shared_ptr<const RouteDefinition>& definition, SourceQueue::Candidate value, SubmissionWindow::Time now);
    void replay(const std::string& deviceId, const std::string& sources);
    void retire(Route& route);
    [[nodiscard]] bool current(const Route& route) const;
    ruvia::task<bool> submitOne(ruvia::web_worker_context& context, Route& route, ruvia::stop_token stop);

    std::shared_ptr<const RouteCatalog> routes_;
    std::set<std::string_view> restored_;
    using LocalRoutes = std::map<std::string, std::shared_ptr<Route>, std::less<>>;
    LocalRoutes active_;
    SubmissionWindow window_;
    infra::WakeLatch* wake_{};
};

} // namespace service::sync
