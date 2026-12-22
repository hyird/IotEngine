#pragma once

#include <algorithm>
#include <array>
#include <asio.hpp>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/access/access.message.h"
#include "service/common/http/http.h"
#include "service/common/messaging/stream.h"
#include "service/common/worker/identity.h"
#include "service/features/access/access.types.h"
#include "service/infra/worker/task_group.h"

namespace service::access {

class DeliveryClient;

namespace delivery {
struct DeliveryRetryRecord;
}

class WebhookDeliveryRuntime final {
  public:
    WebhookDeliveryRuntime() = default;
    WebhookDeliveryRuntime(const WebhookDeliveryRuntime&) = delete;
    WebhookDeliveryRuntime& operator=(const WebhookDeliveryRuntime&) = delete;

    ~WebhookDeliveryRuntime() { stop(); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    static constexpr std::string_view kGroup = "iot-engine:open-webhook";
    static constexpr std::size_t kBatchSize = 100;
    static constexpr std::size_t kEventConcurrency = 4;
    static constexpr std::size_t kTargetConcurrency = 4;

    using Delivery = delivery::Delivery;
    using Target = delivery::Target;
    using Catalog = delivery::Catalog;
    using RetryDeadline = std::optional<std::chrono::steady_clock::time_point>;

    enum class StreamKind {
        Catalog,
        Session,
        DeliveryResult,
        Audit,
        Event
    };

    ruvia::task<void> run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    struct DeliveryAttempt final {
        bool succeeded{ false };
        std::string error;
    };

    struct DeviceEventQueue final {
        std::vector<std::size_t> indexes;
        std::size_t next{ 0 };
        bool blocked{ false };
    };

    ruvia::task<void> deliverCaptured(
        ruvia::web_worker_context& context,
        const message::StreamMessage& message,
        const Catalog& catalog,
        const std::unordered_map<std::string, std::string>& realtimeMap,
        DeliveryClient& http,
        DeliveryAttempt& attempt,
        ruvia::stop_token stop
    );

    ruvia::task<void> deliverEvents(
        ruvia::web_worker_context& context,
        std::string_view sourceStream,
        const std::vector<message::StreamMessage>& messages,
        const delivery::BoundDevices& boundDevices,
        DeliveryClient& http,
        ruvia::stop_token stop
    );

    ruvia::task<void> deliver(
        ruvia::web_worker_context& context,
        const message::StreamMessage& message,
        const Catalog& catalog,
        const std::unordered_map<std::string, std::string>& realtimeMap,
        DeliveryClient& http,
        ruvia::stop_token stop
    );

    static void requireRunning(const ruvia::stop_token& stop);

    ruvia::task<void> attemptTarget(ruvia::web_worker_context& context, DeliveryClient& http, const Target& target, const Delivery& delivery, ruvia::stop_token stop, std::string_view token = {}, std::int64_t previousAttempts = 0);

    ruvia::task<RetryDeadline> runDueRetries(
        ruvia::web_worker_context& context,
        DeliveryClient& http,
        ruvia::stop_token stop
    );

    ruvia::task<void> retryTarget(
        ruvia::web_worker_context& context,
        const Catalog& catalog,
        DeliveryClient& http,
        const delivery::DeliveryRetryRecord& record,
        std::string_view token,
        ruvia::stop_token stop
    );

    static const Target* currentTarget(const Catalog& catalog, const delivery::DeliveryRetryRecord& record);

    static std::vector<std::pair<std::string, std::string>> parseHeaders(std::string_view json);

    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::access
