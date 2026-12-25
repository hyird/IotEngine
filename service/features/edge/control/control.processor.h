#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/db_query.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/common/http/http.h"
#include "service/features/edge/gateway/gateway.types.h"

namespace service::edge {

// Only live request IDs cross Worker boundaries. No contexts, callbacks or
// queued work are retained, and no lock spans an await.
class ControlAdmissions final {
    friend class NodeCommandDispatcher;

    struct Permit final {
        std::uint64_t epoch;
        ruvia::operation_deadline deadline;
        ruvia::stop_token stop;
    };

    std::mutex mutex_;
    std::map<std::string, Permit, std::less<>> pending_;
};

class NodeCommandDispatcher final {
  public:
    static ruvia::task<std::optional<std::chrono::milliseconds>> expirePendingIo(ruvia::web_worker_context& context);

    static ruvia::task<common::Result<void>> executeOperation(ruvia::context& context, message::edge::NodeOperation operation, std::string_view nodeId, std::string_view requestPayload, common::EdgeControlWindow* window);

    [[nodiscard]] static bool admitControl(ruvia::upgraded_context& context, const ::iot::edge::v1::Envelope& envelope);

    static ruvia::task<bool> claimTask(ruvia::upgraded_context& context, const ruvia::db_query& update);

    static ruvia::task<std::optional<gateway::QueuedEnvelope>> takeDurableTask(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity);

    static ruvia::task<void> returnDurableTask(ruvia::web_worker_context& context, const gateway::ConnectionIdentity& identity, const ::iot::edge::v1::Envelope& envelope);
};

class SessionDirectory;
[[nodiscard]] common::EdgeNodePort nodePort(const std::shared_ptr<SessionDirectory>& sessions);

} // namespace service::edge
