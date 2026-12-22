#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/features/collector/collector.types.h"

namespace service::collector {

struct DeviceRouteOwner final {
    std::string workerId;
    std::string connectionId;
    std::string instanceId;
};

class CollectorStateProcessor final {
  public:
    static ruvia::task<DeviceRouteOwner> bindRoute(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, const ProtocolAction& action, std::uint64_t sessionEpoch, std::size_t workerIndex, std::string_view workerInstanceId, std::string linkId, std::string_view instanceId);

    static ruvia::task<void> markDeviceOffline(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, std::string_view deviceId, std::string_view connectionId, std::uint64_t sessionEpoch, std::size_t workerIndex, std::string_view workerInstanceId, std::string_view reason, std::string_view instanceId);

    static ruvia::task<bool> renewRoute(const ruvia::redis_executor& redis, std::string_view deviceId, std::string_view connectionId, std::uint64_t sessionEpoch, std::size_t workerIndex, std::string_view workerInstanceId, std::string_view instanceId);

    static ruvia::task<void> storeLinkEvent(const ruvia::redis_executor& redis, const message::StreamMessage& event, std::size_t workerIndex, std::string_view instanceId);

    static ruvia::task<void> publishWorker(const ruvia::redis_executor& redis, std::size_t workerIndex, std::string_view workerInstanceId, std::string_view version, std::string_view instanceId);

    static ruvia::task<void> renewWorkerSnapshot(const ruvia::redis_executor& redis, std::size_t workerIndex, std::string_view workerInstanceId, std::string_view version, std::string_view instanceId);

    static ruvia::task<void> retainLinkSnapshot(const ruvia::redis_executor& redis, const message::StreamMessage& event, std::size_t workerIndex, std::string_view instanceId);

    static ruvia::task<void> retainLinkSnapshotsBatch(const ruvia::redis_executor& redis, const std::vector<message::StreamMessage>& events, std::size_t workerIndex, std::string_view instanceId);

    static ruvia::task<std::vector<bool>> renewRoutesBatch(
        const ruvia::redis_executor& redis,
        const std::vector<std::tuple<std::string, std::string, std::uint64_t>>& items,
        std::size_t workerIndex,
        std::string_view workerInstanceId,
        std::string_view instanceId
    );

    static ruvia::task<void> eraseWorker(const ruvia::redis_executor& redis, std::size_t index, std::string_view workerInstanceId, std::string_view instanceId);

    static ruvia::task<void> eraseLink(const ruvia::redis_executor& redis, std::string_view id, std::size_t index, std::string_view workerInstanceId, std::string_view instanceId);
};

} // namespace service::collector
