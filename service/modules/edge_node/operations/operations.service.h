#pragma once

#include <cstddef>
#include <cstdint>
#include <google/protobuf/message_lite.h>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/model_scalars.h>
#include <ruvia/task.h>

#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/entities/edge_node.entity.h"
#include "service/infra/database/commit.h"
#include "service/middleware/request_context.h"

namespace service::edge_node {

class EdgeOperationService final {
  public:
    static std::string binary(const std::uint8_t* data, std::size_t size);

    static ruvia::task<service::common::Result<void>> queueControl(service::middleware::RequestContext& context, std::string_view nodeId, message::edge::NodeOperation operation, const google::protobuf::MessageLite& request, common::EdgeControlWindow* window = nullptr);

    static ruvia::task<service::common::Result<std::optional<service::entities::NodeResultRecord>>> requestNodeResult(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view session, message::edge::NodeOperation operation, const google::protobuf::MessageLite& request, const std::string& key);

    static ruvia::task<service::common::Result<void>> stageTask(service::middleware::RequestContext& c, ruvia::db_transaction& transaction, message::edge::NodeOperation operation, std::string_view nodeId, std::string_view taskId, std::string metadata, const google::protobuf::MessageLite& request);

    // The caller returns false only when a reusable file vanished before the
    // storage lock was acquired. No notification is needed for that rollback.
    template <typename Stage>
    static ruvia::task<service::common::Result<bool>> commitTask(service::middleware::RequestContext& c, std::string_view nodeId, Stage stage) {
        // The immediate edge_task.node_id FK holds KEY SHARE on this node
        // through COMMIT, including when the client loses the commit reply.
        return infra::database::commitAndNotify(infra::database::onRow<service::entities::EdgeNodeEntity>(c, nodeId), std::move(stage), [&c, nodeId](bool prepared) {
            if (prepared) {
                // URL UUIDs can be uppercase; the session directory and live
                // views use the same canonical UUID text as PostgreSQL.
                std::string canonical;
                auto target = nodeId;
                if (nodeId.find_first_of("ABCDEF") != nodeId.npos) {
                    canonical = ruvia::uuid::try_parse(nodeId).value().to_string();
                    target = canonical;
                }
                if (const auto& edge = c.worker_state<common::EdgeNodePort>(); edge) {
                    edge.notifyTask(common::connectionContext(c), target);
                }
                common::changed(c, message::live::topic::kEdge, target);
            }
        });
    }
};

} // namespace service::edge_node
