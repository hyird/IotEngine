#pragma once

#include <functional>
#include <map>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/features/collector/collector.types.h"

namespace service::collector::ownership {

ruvia::task<bool> retainTarget(const ruvia::redis_executor& redis, std::string_view linkId, std::string_view targetId, std::string_view owner);

ruvia::task<std::vector<bool>> renewTargetsBatch(
    const ruvia::redis_executor& redis,
    const std::vector<std::tuple<std::string, std::string, std::string>>& items
);

ruvia::task<void> releaseTarget(const ruvia::redis_executor& redis, std::string_view linkId, std::string_view targetId, std::string_view owner);

ruvia::task<OwnedSnapshot> retain(const ruvia::redis_executor& redis, RuntimeSnapshot snapshot, std::string_view instanceId, std::map<std::string, LinkLease, std::less<>>& leases);

} // namespace service::collector::ownership
