#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/redis_scope.h"
#include "service/features/edge/metadata/metadata.types.h"

namespace service::edge::metadata {

ruvia::task<void> storeNode(const ruvia::redis_executor& redis, std::string_view nodeId, const NodeSnapshot& snapshot);

// Returns std::nullopt when the node hash does not exist.
ruvia::task<std::optional<NodeSnapshot>> loadNode(const ruvia::redis_executor& redis, std::string_view nodeId);

ruvia::task<NodeSnapshot> loadNodeFromDatabase(ruvia::db_executor database, std::string_view nodeId);

// Reloads one node's metadata into Redis and asks the Worker that holds the
// node session to refresh its in-memory catalog from that Redis snapshot.
ruvia::task<void> publishNode(ruvia::db_executor database, const ruvia::redis_executor& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId);

ruvia::task<Catalog> hydrate(ruvia::web_worker_context& context);

} // namespace service::edge::metadata
