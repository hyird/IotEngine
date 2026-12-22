#include "service/features/gb28181/control/command_dispatcher.h"

#include <chrono>
#include <exception>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/redis_subscription.h>
#include <ruvia/stop_token.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_timer.h>

#include "service/common/http/http.h"
#include "service/common/live/live.port.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/gb28181/control/control_stream.h"
#include "service/features/gb28181/gb28181.protocol.h"
#include "service/features/gb28181/query/status_query.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/infra/worker/wake.h"

namespace service::gb28181 {

namespace {

// The timer owns the absolute operation deadline, including subscribe,
// command publication, Redis reads and reconnects.
ruvia::task<void> cancelControlAtDeadline(
    const ruvia::worker_ref& worker,
    std::chrono::steady_clock::time_point deadline,
    ruvia::stop_source& expired,
    ruvia::stop_token stop
) {
    (void)co_await ruvia::sleep_until(worker, deadline, stop);
    if (!stop.stop_requested()) {
        expired.request_stop();
    }
}

ruvia::task<std::optional<ControlResultRecord>> readControlReply(
    ruvia::context& context,
    std::string_view topic,
    std::string_view resultKey,
    const std::string& controlKey,
    const std::string& ownerKey,
    std::string_view ownerToken,
    std::span<const service::message::StreamField> fields,
    ruvia::stop_token stop
) {
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    const auto hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    const auto& scope = context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
    if (hub) {
        service::infra::WakeLatch wake(context.worker());
        const auto watcher = hub->watch(
            std::vector<std::string>{ std::string(topic) },
            [&wake](std::string_view, std::string_view) {
                wake.notify();
            },
            [&wake](bool) {
                wake.notify();
            }
        );
        while (!watcher->confirmed() && !stop.stop_requested()) {
            const auto status = co_await wake.wait({ .stop_token_ = stop });
            if (status != ruvia::wait_status::value) {
                co_return std::nullopt;
            }
        }
        if (stop.stop_requested()) {
            co_return std::nullopt;
        }
        co_await ControlStream::publish(redis, scope, controlKey, ownerKey, ownerToken, fields);
        while (!stop.stop_requested()) {
            bool transientError = false;
            try {
                if (auto result = co_await ControlStream::result(redis, resultKey)) {
                    co_return result;
                }
            } catch (const ruvia::redis_error& error) {
                if (stop.stop_requested() || error.code() != ruvia::backend_error_code::io_error) {
                    throw;
                }
                transientError = true;
            }
            if (transientError) {
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(50), stop);
                continue;
            }
            const auto status = co_await wake.wait({ .stop_token_ = stop });
            if (status != ruvia::wait_status::value) {
                break;
            }
        }
        co_return std::nullopt;
    }
    const std::string_view channels[]{ topic };
    bool publishAttempted = false;
    bool published = false;
    while (!stop.stop_requested()) {
        try {
            auto notification = redis.subscription();
            co_await notification.subscribe(channels);
            bool confirmed = false;
            while (const auto event = co_await notification.read()) {
                if (const auto* confirmation = event->confirmation(); confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed && confirmation->name() == topic) {
                    confirmed = true;
                    break;
                }
            }
            if (!confirmed) {
                if (stop.stop_requested()) {
                    break;
                }
                throw ruvia::redis_error(ruvia::backend_error_code::io_error, "GB28181 reply subscription closed before confirmation");
            }
            if (!published) {
                // An uncertain XADD must never be retried: the caller
                // records cancellation and leaves execution owner fencing.
                publishAttempted = true;
                co_await ControlStream::publish(redis, scope, controlKey, ownerKey, ownerToken, fields);
                published = true;
            }
            while (!stop.stop_requested()) {
                if (auto result = co_await ControlStream::result(redis, resultKey)) {
                    co_return result;
                }
                const auto event = co_await notification.read();
                if (!event) {
                    break;
                }
                if (const auto* confirmation = event->confirmation(); confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::unsubscribed) {
                    break;
                }
            }
        } catch (const ruvia::redis_error& error) {
            if (stop.stop_requested()) {
                break;
            }
            if ((publishAttempted && !published) ||
                (error.code() != ruvia::backend_error_code::io_error &&
                 error.code() != ruvia::backend_error_code::connect_failed &&
                 error.code() != ruvia::backend_error_code::timeout)) {
                throw;
            }
            LOG_WARN << "GB28181 reply subscription " << topic << " reconnecting: " << error.what();
        }
        // No business polling: retry only a lost subscription, then
        // confirm it before reading the persisted result again.
        (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(50), stop);
    }
    co_return std::nullopt;
}

ruvia::task<std::string> dispatchToCollector(
    ruvia::context& context,
    std::string_view operation,
    std::string payload,
    const std::string& ownerKey,
    std::string_view ownerToken,
    ruvia::stop_token stop
) {
    const auto owner = control_protocol::stream::ownerIndex(ownerToken);
    const auto instance = control_protocol::stream::ownerInstance(ownerToken);
    if (!owner || !instance || !control_protocol::stream::completeOwnerToken(ownerToken)) {
        throw std::runtime_error("GB28181 owner token is invalid");
    }
    if (stop.stop_requested()) {
        throw std::runtime_error("GB28181 operation was cancelled");
    }
    const auto requestId = service::infra::nextUuidV7(context.worker_state<service::common::UuidV7State>());
    const auto replyTopic = control_protocol::stream::reply(context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, requestId);
    const auto resultKey = control_protocol::stream::result(requestId);
    const auto cancelKey = control_protocol::stream::cancel(requestId);
    const auto now = std::chrono::system_clock::now();
    const auto deadline = now + std::chrono::seconds(15);
    const auto monotonicDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    const auto deadlineMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                deadline.time_since_epoch()
    )
                                .count();
    const auto controlKey = control_protocol::stream::control(*owner, *instance);
    const service::message::StreamField fields[]{
        { "request_id", requestId },
        { "owner_key", ownerKey },
        { "owner_token", std::string(ownerToken) },
        { "operation", std::string(operation) },
        { "payload", std::move(payload) },
        { "reply_stream", replyTopic },
        { "result_key", resultKey },
        { "cancel_key", cancelKey },
        { "deadline_ms", std::to_string(deadlineMs) }
    };
    ruvia::stop_source expired;
    ruvia::task_group timer(context.worker());

    const ruvia::stop_group operationStop{ stop, expired.token() };
    const ruvia::stop_group deadlineStop{ stop, timer.token() };
    timer.spawn(cancelControlAtDeadline(context.worker(), monotonicDeadline, expired, deadlineStop.token()));
    std::optional<ControlResultRecord> response;
    std::exception_ptr failure;
    try {
        response = co_await readControlReply(context, replyTopic, resultKey, controlKey, ownerKey, ownerToken, fields, operationStop.token());
    } catch (...) {
        failure = std::current_exception();
    }
    timer.request_stop();
    co_await timer.join();
    if (failure || !response) {
        // Publication may have reached Redis even if its reply was lost.
        // Fence uncertain delivery and already-claimed execution alike.
        try {
            co_await ControlStream::cancel(ruvia::redis(context), cancelKey);
        } catch (const std::exception& error) {
            LOG_WARN << "GB28181 control " << requestId << " cancellation was not recorded: " << error.what();
        }
        if (failure) {
            std::rethrow_exception(failure);
        }
        throw std::runtime_error(stop.stop_requested() ? "GB28181 operation was cancelled" : "GB28181 Collector did not reply before deadline");
    }
    const auto& status = response->status;
    const auto& result = response->payload;
    if (status != "ok") {
        throw std::runtime_error(result.empty() ? "GB28181 Collector operation failed" : std::string(result));
    }
    co_return std::move(response->payload);
}

} // namespace

ruvia::task<std::string> CommandDispatcher::execute(
    ruvia::context& context,
    std::string_view operation,
    const service::message::gb28181::ControlRequest& input
) {
    std::string ownerKey;
    if (operation == control_protocol::kCatalogOperation ||
        operation == control_protocol::kRenameDeviceOperation ||
        operation == control_protocol::kRenameChannelOperation ||
        operation == control_protocol::kPreviewStartOperation ||
        operation == control_protocol::kPtzOperation ||
        operation == control_protocol::kPtzPositionOperation) {
        co_await StatusQuery::requireEnabled(context);
        const auto deviceId = control_protocol::requiredText(input.get<"deviceId">(), "设备编号不能为空");
        if (operation == control_protocol::kRenameDeviceOperation) {
            (void)control_protocol::requiredText(input.get<"name">(), "名称不能为空");
        }
        if (operation == control_protocol::kRenameChannelOperation) {
            (void)control_protocol::requiredText(input.get<"channelId">(), "通道编号不能为空");
            (void)control_protocol::requiredText(input.get<"name">(), "名称不能为空");
        }
        if (operation == control_protocol::kPreviewStartOperation ||
            operation == control_protocol::kPtzOperation ||
            operation == control_protocol::kPtzPositionOperation) {
            (void)control_protocol::requiredText(input.get<"channelId">(), "通道编号不能为空");
        }
        if (operation == control_protocol::kPtzOperation) {
            const auto action = control_protocol::requiredText(input.get<"action">(), "云台动作不能为空");
            control_protocol::requireAction(action);
            const auto speed = input.get<"speed">().value_or(80);
            if (speed < 0 || speed > 255) {
                service::common::fail(23001, "speed 必须是 0 - 255 的整数", 400);
            }
        }
        if (operation == control_protocol::kPtzPositionOperation) {
            (void)control_protocol::requiredFinite(input.get<"pan">(), "pan", 0.0, 360.0);
            (void)control_protocol::requiredFinite(input.get<"tilt">(), "tilt", -30.0, 90.0);
            (void)control_protocol::requiredFinite(input.get<"zoom">(), "zoom", 1.0, 1000.0);
        }
        ownerKey = control_protocol::stream::owner(deviceId);
    } else if (operation == control_protocol::kPreviewStopOperation ||
               operation == control_protocol::kPreviewHeartbeatOperation) {
        co_await StatusQuery::requireEnabled(context);
        const auto sessionId = control_protocol::requiredText(input.get<"sessionId">(), "会话编号不能为空");
        ownerKey = control_protocol::stream::sessionOwner(sessionId);
    } else if (operation == control_protocol::kRecordingOperation ||
               operation == control_protocol::kRecordingStartOperation ||
               operation == control_protocol::kRecordingStopOperation) {
        co_await StatusQuery::requireEnabled(context);
        const auto streamId = control_protocol::requiredText(input.get<"streamId">(), "流编号不能为空");
        ownerKey = co_await StatusQuery::recordingOwnerKey(context, streamId);
    } else {
        if (context.stop_token().stop_requested()) {
            service::common::fail(23005, "GB28181 operation cancelled", 503);
        }
        service::common::fail(23001, "不支持的 GB28181 操作", 400);
    }
    const auto token = co_await ruvia::redis(context).get(ownerKey);
    if (!token) {
        service::common::fail(23002, "GB28181 连接归属不存在或已过期", 404);
    }
    try {
        co_return co_await dispatchToCollector(context, operation, ruvia::to_json(input), ownerKey, *token, context.stop_token());
    } catch (const service::common::HttpError&) {
        throw;
    } catch (const std::exception& error) {
        service::common::fail(23004, error.what(), 502);
    }
}

} // namespace service::gb28181
