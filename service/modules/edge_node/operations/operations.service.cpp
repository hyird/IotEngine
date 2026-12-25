#include "service/modules/edge_node/operations/operations.service.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/operation_options.h>
#include <ruvia/redis_executor.h>
#include <ruvia/worker_timer.h>

#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/common/http/http.h"
#include "service/common/live/live.port.h"
#include "service/common/messaging/envelope.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/wake.h"

namespace service::edge_node {

std::string EdgeOperationService::binary(const std::uint8_t* data, std::size_t size) {
    return { reinterpret_cast<const char*>(data), size };
}

namespace {

std::string encodeRequest(const google::protobuf::MessageLite& request) {
    std::string payload;
    if (!request.SerializeToString(&payload)) {
        common::fail(17010, "边缘命令编码失败", 500);
    }
    return payload;
}

} // namespace

ruvia::task<void> EdgeOperationService::queueControl(service::middleware::RequestContext& context, std::string_view nodeId, message::edge::NodeOperation operation, const google::protobuf::MessageLite& request, common::EdgeControlWindow* window) {
    const auto payload = encodeRequest(request);
    co_await common::requirePort<common::EdgeNodePort>(context, "Edge operation port is not registered")
        .executeNodeOperation(common::connectionContext(context), operation, nodeId, payload, window);
}

ruvia::task<void> EdgeOperationService::stageTask(service::middleware::RequestContext& c, ruvia::db_transaction& transaction, message::edge::NodeOperation operation, std::string_view nodeId, std::string_view taskId, std::string metadata, const google::protobuf::MessageLite& request) {
    const auto payload = encodeRequest(request);
    co_await common::requirePort<common::EdgeNodePort>(c, "Edge operation port is not registered")
        .stageTask(common::connectionContext(c), transaction, { operation, nodeId, taskId, c.userId, metadata, payload });
}

// Confirm the reply watcher on this Worker's LiveHub before sending the request.
// Lost notifications are recovered from the persisted result, never by
// issuing the control request twice.
ruvia::task<std::optional<entities::NodeResultRecord>> EdgeOperationService::requestNodeResult(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view session, message::edge::NodeOperation operation, const google::protobuf::MessageLite& request, const std::string& key) {
    const auto hub = c.worker_state<std::shared_ptr<service::common::LivePort>>();
    if (!hub) {
        throw std::runtime_error("edge node result watcher requires the Worker live port");
    }
    const auto startedAtMs = message::utcNowMilliseconds();
    const ruvia::operation_deadline deadline{ std::chrono::seconds(10) };
    common::EdgeControlWindow window(session, startedAtMs, deadline, c.stop_token());
    service::infra::WakeLatch wake(c.worker());
    service::infra::WakeLatch confirmWake(c.worker());
    const auto sessionKey = message::edge::sessionKey(nodeId);
    // 只监听本次请求和本节点的接管/离线；普通续约与其他节点的变化不唤醒等待者。
    const auto watcher = hub->watch(
        std::vector<std::string>{ key, sessionKey },
        [&wake](std::string_view, std::string_view) {
            wake.notify();
        },
        [&wake, &confirmWake](bool) {
            confirmWake.notify();
            wake.notify();
        }
    );
    // 结果就绪和接管通知可以乱序；初读、重连补读和最后一次补读都在同一租约下取值。
    const auto readResult = [&]() -> ruvia::task<std::optional<entities::NodeResultRecord>> {
        auto values = co_await redis(c).mget(sessionKey, key);
        if (!values[0] || *values[0] != session) {
            common::fail(17019, "节点连接已变更", 409);
        }
        if (!values[1]) {
            co_return std::nullopt;
        }
        co_return entities::NodeResultRecord{ std::move(*values[1]) };
    };
    bool requested = false;
    std::optional<entities::NodeResultRecord> result;
    while (!c.stop_token().stop_requested() && !deadline.expired()) {
        while (!watcher->confirmed() && !c.stop_token().stop_requested() && !deadline.expired()) {
            const auto status = co_await confirmWake.wait({ .timeout_ = deadline.timeout(), .stop_token_ = c.stop_token() });
            if (status != ruvia::wait_status::value) {
                break;
            }
        }
        if (!watcher->confirmed() || deadline.expired() || c.stop_token().stop_requested()) {
            break;
        }
        if (!requested) {
            co_await EdgeOperationService::queueControl(c, nodeId, operation, request, &window);
            requested = true;
        }
        while (!c.stop_token().stop_requested() && !deadline.expired() && watcher->confirmed()) {
            bool transientError = false;
            try {
                result = co_await readResult();
                if (result) {
                    break;
                }
            } catch (const ruvia::redis_error& error) {
                if (error.code() != ruvia::backend_error_code::io_error &&
                    error.code() != ruvia::backend_error_code::timeout) {
                    throw;
                }
                LOG_DEBUG << "edge node result read interrupted: " << error.what();
                transientError = true;
            }
            if (transientError) {
                (void)co_await ruvia::sleep_for(c.worker(), std::chrono::milliseconds(50), c.stop_token());
                continue;
            }
            const auto status = co_await wake.wait({ .timeout_ = deadline.timeout(), .stop_token_ = c.stop_token() });
            if (status != ruvia::wait_status::value) {
                break;
            }
        }
        if (result) {
            break;
        }
    }
    if (!c.stop_token().stop_requested()) {
        if (!result) {
            result = co_await readResult();
        }
        (void)co_await redis(c).del(key);
    }
    co_return result;
}

} // namespace service::edge_node
