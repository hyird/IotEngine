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
#include <unordered_set>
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
#include "service/common/http.h"
#include "service/common/messaging/envelope.h"
#include "service/common/worker.h"
#include "service/features/access/access.types.h"
#include "service/utils/worker_task.h"

namespace service::access {

class DeliveryClient;

namespace delivery {
struct DeliveryRetryRecord;
}

class DeliveryRuntime final {
  public:
    DeliveryRuntime() = default;
    DeliveryRuntime(const DeliveryRuntime&) = delete;
    DeliveryRuntime& operator=(const DeliveryRuntime&) = delete;

    ~DeliveryRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker);

    void stop() noexcept;

  private:
    static constexpr std::string_view kGroup = "iot-engine:open-webhook";
    static constexpr std::size_t kBatchSize = 100;
    static constexpr std::size_t kEventConcurrency = 4;
    static constexpr std::size_t kTargetConcurrency = 4;

    using Delivery = delivery::Delivery;
    using Target = delivery::Target;
    using Catalog = delivery::Catalog;
    using DeviceCatalog = delivery::DeviceCatalog;

    enum class StreamKind {
        Catalog,
        Session,
        DeliveryResult,
        Audit,
        Event
    };

    ruvia::task<void> run(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop);

    struct DeliveryAttempt final {
        bool succeeded{ false };
        bool retryScheduled{ false };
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
        std::shared_ptr<const Catalog> catalog,
        const std::unordered_map<std::string, std::string>& realtimeMap,
        DeliveryClient& http,
        DeliveryAttempt& attempt,
        ruvia::stop_token stop
    );

    ruvia::task<bool> deliverEvents(
        ruvia::web_worker_context& context,
        std::string_view sourceStream,
        const std::vector<message::StreamMessage>& messages,
        const std::shared_ptr<const Catalog>& catalog,
        DeliveryClient& http,
        ruvia::stop_token stop
    );

    ruvia::task<bool> deliver(
        ruvia::web_worker_context& context,
        const message::StreamMessage& message,
        const Catalog& catalog,
        const std::unordered_map<std::string, std::string>& realtimeMap,
        DeliveryClient& http,
        ruvia::stop_token stop
    );

    static void requireRunning(const ruvia::stop_token& stop);

    // Attempts a target once and records the result; only a delivered target
    // is marked complete in the event's delivery progress.
    ruvia::task<bool> attemptTarget(ruvia::web_worker_context& context, DeliveryClient& http, const Target& target, const Delivery& delivery, ruvia::stop_token stop);

    // A failed target moves to the retry queue, so the event stream keeps flowing.
    ruvia::task<void> deliverTargetTracked(ruvia::web_worker_context& context, DeliveryClient& http, const Target& target, const Delivery& delivery, bool& retryScheduled, ruvia::stop_token stop);

    // Runs claimed due retries concurrently. Returns when to claim next: now
    // after any work (settled entries may be due before reported leases),
    // otherwise the nearest due time or none when the queue is empty.
    ruvia::task<std::optional<std::int64_t>> runDueRetries(
        ruvia::web_worker_context& context,
        const std::shared_ptr<const Catalog>& catalog,
        DeliveryClient& http,
        ruvia::stop_token stop
    );

    // Retries against the current catalog: a target that was removed, expired
    // or lost its device authorization drops the entry instead of delivering.
    ruvia::task<void> retryTarget(
        ruvia::web_worker_context& context,
        std::shared_ptr<const Catalog> catalog,
        DeliveryClient& http,
        const delivery::DeliveryRetryRecord& record,
        ruvia::stop_token stop
    );

    static const Target* currentTarget(const Catalog& catalog, const delivery::DeliveryRetryRecord& record);

    static std::vector<std::pair<std::string, std::string>> parseHeaders(std::string_view json);

    std::unique_ptr<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
};

} // namespace service::access
