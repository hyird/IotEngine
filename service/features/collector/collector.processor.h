#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/types/uuid.h"
#include "service/features/collector/collector.types.h"

namespace service::collector::config {

inline constexpr std::int64_t kSnapshotGraceMilliseconds = 120000;

std::string metadataKey(std::string_view version);

std::string elementKey(std::string_view version, std::string_view deviceId, std::string_view elementId);

ruvia::task<void> eraseExpiredSnapshots(const ruvia::redis_executor& redis, std::int64_t nowMilliseconds, std::string_view preserveVersion);

ruvia::task<std::optional<std::string>> project(const ruvia::redis_executor& redis, const RuntimeSnapshot& snapshot, service::common::UuidV7State& uuidState, std::string_view expectedPublication);

ruvia::task<std::string> activeVersion(const ruvia::redis_executor& redis);

ruvia::task<RuntimeSnapshot> load(const ruvia::redis_executor& redis, std::string version, std::size_t workerIndex, std::size_t workerCount);

} // namespace service::collector::config
