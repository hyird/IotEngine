#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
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

// 仅当配置或归属变化时投影设备。持有全部链路时直接发布原不可变快照。
ruvia::task<OwnedSnapshot> retain(const ruvia::redis_executor& redis, std::shared_ptr<const RuntimeSnapshot> desired, std::string_view instanceId, std::map<std::string, LinkLease, std::less<>>& leases, std::shared_ptr<const RuntimeSnapshot> current = {});

} // namespace service::collector::ownership
