#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/features/collector/collector.types.h"

namespace service::collector::ownership {

ruvia::task<bool> retainTarget(const ruvia::redis_executor& redis, std::string_view linkId, std::string_view targetId, std::string_view owner);

struct TargetRenewal {
    ClientTargetKey target;
    std::string owner;
    std::uint64_t generation = 0;
};

ruvia::task<std::vector<bool>> renewTargetsBatch(
    const ruvia::redis_executor& redis,
    const std::vector<TargetRenewal>& items
);

ruvia::task<void> releaseTarget(const ruvia::redis_executor& redis, std::string_view linkId, std::string_view targetId, std::string_view owner);

ruvia::task<OwnedSnapshot> retain(const ruvia::redis_executor& redis, RuntimeSnapshot snapshot, std::string_view instanceId, std::map<std::string, LinkLease, std::less<>>& leases);

} // namespace service::collector::ownership
