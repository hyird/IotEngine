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

// 与发布串行执行；返回下次需要清理的时间，无旧版本时不设定时器。
ruvia::task<std::optional<std::int64_t>> eraseExpiredSnapshots(const ruvia::redis_executor& redis, std::int64_t nowMilliseconds);

ruvia::task<std::string> project(const ruvia::redis_executor& redis, const RuntimeSnapshot& snapshot, service::common::UuidV7State& uuidState);

ruvia::task<std::string> activeVersion(const ruvia::redis_executor& redis);

ruvia::task<RuntimeSnapshot> load(const ruvia::redis_executor& redis, std::string version, std::size_t workerIndex, std::size_t workerCount);

} // namespace service::collector::config
