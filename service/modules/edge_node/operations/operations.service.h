#pragma once

#include <cstddef>
#include <cstdint>
#include <google/protobuf/message_lite.h>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/common/live/change.port.h"
#include "service/infra/database/commit.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"

namespace service::edge_node {

class EdgeOperationService final {
  public:
    static std::string binary(const std::uint8_t* data, std::size_t size);

    static ruvia::task<void> queueControl(service::middleware::RequestContext& context, std::string_view nodeId, message::edge::NodeOperation operation, const google::protobuf::MessageLite& request, common::EdgeControlWindow* window = nullptr);

    static ruvia::task<std::optional<entities::NodeResultRecord>> requestNodeResult(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view session, message::edge::NodeOperation operation, const google::protobuf::MessageLite& request, const std::string& key);

    static ruvia::task<void> stageTask(service::middleware::RequestContext& c, ruvia::db_transaction& transaction, message::edge::NodeOperation operation, std::string_view nodeId, std::string_view taskId, std::string metadata, const google::protobuf::MessageLite& request);

    // The caller returns false only when a reusable file vanished before the
    // storage lock was acquired. No notification is needed for that rollback.
    template <typename Stage>
    static ruvia::task<bool> commitTask(service::middleware::RequestContext& c, std::string_view nodeId, Stage stage) {
        bool prepared = false;
        co_await infra::database::commitAndNotify(
            db(c),
            [&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
                prepared = co_await stage(transaction);
            },
            [&] {
                if (prepared) {
                    common::outboxReady(c);
                    common::changed(c, message::live::topic::kEdge, nodeId);
                }
            }
        );
        co_return prepared;
    }
};

} // namespace service::edge_node
