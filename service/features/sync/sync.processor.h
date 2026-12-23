#pragma once

#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/sync/sync.port.h"
#include "service/features/ingest/telemetry.protocol.h"
#include "service/features/sync/sync.types.h"

namespace service::sync {

[[nodiscard]] common::SyncControlPort controlPort();

// 认领带回发布代次。仅换代时重建只读路由，实际控制仍在行锁内复核。
class SynchronizationProcessor final {
  public:
    ruvia::task<void> load(ruvia::web_worker_context& context, std::string_view revision);

    [[nodiscard]] bool watches(std::string_view device) const { return rules_.contains(device); }

    ruvia::task<void> synchronize(ruvia::web_worker_context& context, std::span<const telemetry::contract::Observation* const> messages, ruvia::stop_token stop) const;

  private:
    std::optional<std::string> revision_;
    std::map<std::string, std::vector<Rule>, std::less<>> rules_;
};

} // namespace service::sync
