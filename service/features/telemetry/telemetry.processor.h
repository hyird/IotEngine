#pragma once
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_scalars.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/http/http.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/common/worker/identity.h"
#include "service/features/ingest/telemetry.protocol.h"
#include "service/features/telemetry/latest/latest.entity.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/features/telemetry/telemetry.entity.h"
#include "service/infra/redis/commands.h"
#include "service/modules/device/device.tables.entity.h"

namespace service::telemetry {

enum class Consumer { History,
                      Latest };

class TelemetryProcessor {
  public:
    template <typename Redis>
    static ruvia::task<std::optional<std::int64_t>> retireExpiredFreshness(const Redis& redis, const service::message::RedisChannelScope& scope) {
        co_await latest::expireStale(redis, scope);
        co_await latest::expireConnections(redis, scope);
        co_return co_await latest::nextDeadline(redis);
    }

    template <typename Context>
    static ruvia::task<void> initializeDevice(Context& context, std::string_view id, std::string_view deviceCode) {
        if (!ruvia::uuid::try_parse(id)) {
            service::common::fail(10002, "Invalid telemetry object identifier", 400);
        }
        co_await latest::initializeDevice(
            ruvia::redis(context),
            context.template worker_state<std::optional<common::WorkerIdentity>>().value().channels,
            id,
            deviceCode
        );
        co_await latest::projectDevice(context, id);
    }

    template <typename Context>
    static ruvia::task<void> projectDevice(Context& context, std::string_view id) {
        if (!ruvia::uuid::try_parse(id)) {
            service::common::fail(10002, "Invalid telemetry object identifier", 400);
        }
        co_await latest::projectDevice(context, id);
    }

    template <typename Context>
    static ruvia::task<void> projectProtocol(Context& context, std::string_view id) {
        if (!ruvia::uuid::try_parse(id)) {
            service::common::fail(10002, "Invalid telemetry object identifier", 400);
        }
        co_await latest::projectProtocol(context, id);
    }

    template <typename Context>
    static ruvia::task<void> eraseDevice(Context& context, std::string_view id) {
        if (!ruvia::uuid::try_parse(id)) {
            service::common::fail(10002, "Invalid telemetry object identifier", 400);
        }
        co_await latest::eraseDevice(
            ruvia::redis(context),
            context.template worker_state<std::optional<common::WorkerIdentity>>().value().channels,
            id
        );
    }

    static ruvia::task<void> apply(ruvia::web_worker_context& context, Consumer consumer, const std::vector<message::StreamMessage>& messages);

  protected:
    using HistoryMessages = std::span<const message::ParsedDeviceMessage* const>;

    template <typename Database>
    static auto persistenceQuery(Database&& database, HistoryMessages messages, bool authoritativeDerivedHistory) {
        auto persistedBuilder = database.template repository<service::device::entities::DeviceDataEntity>().query_builder("update_barrier");
        const auto plan = appendStoragePolicy(persistedBuilder, messages, authoritativeDerivedHistory);

        auto insertedAcqBuilder = database.template repository<service::device::entities::DeviceDataAcquisitionEntity>().insert_builder();
        auto insertedBuilder = database.template repository<service::device::entities::DeviceDataEntity>().insert_builder();
        auto storedAnchorsBuilder = database.template repository<persistence::DeviceDataStorageStateEntity>().insert_builder();
        appendHistoryWrites(persistedBuilder, insertedAcqBuilder, insertedBuilder, storedAnchorsBuilder, plan);

        if (plan.hasObservations) {
            auto latestValuesBuilder = database.template repository<latest::persistence::DeviceLatestValueEntity>().insert_builder();
            auto stateUpdatedBuilder = database.template repository<persistence::DeviceDataIngestStateEntity>().update_builder("state");
            appendLatestWrites(persistedBuilder, latestValuesBuilder, stateUpdatedBuilder, plan);
        }
        persistedBuilder.select({ { "sample_count", ruvia::db_expr::count() } }).from_cte("ordered");
        return persistedBuilder;
    }

    // 同设备的样本一起提交，提交后通知历史读取方；只有整批成功才由 Runtime 确认。
    static ruvia::task<void> persist(ruvia::web_worker_context& context, const std::vector<message::ParsedDeviceMessage>& messages);

  public:
    // replace 删除指定毫秒起（含该毫秒的全部记录）的派生历史；未指定下界时替换全部。
    static ruvia::task<void> persistSnapshotDerived(ruvia::web_worker_context&, ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view digest, std::string_view deviceId, const std::vector<message::ParsedDeviceMessage>& messages, bool replace = false, std::optional<std::int64_t> lowerBoundMs = std::nullopt);

  private:
    struct HistoryPlan {
        bool filterHistory = false;
        bool hasObservations = false;
        bool singlePerDevice = true;
        bool hasPayload = false;
    };

    static HistoryPlan appendStoragePolicy(ruvia::db_query_builder<service::device::entities::DeviceDataEntity>& persistedBuilder, HistoryMessages messages, bool authoritativeDerivedHistory);

    static void appendHistoryWrites(ruvia::db_query_builder<service::device::entities::DeviceDataEntity>& persistedBuilder, ruvia::db_write_query_builder<service::device::entities::DeviceDataAcquisitionEntity>& insertedAcqBuilder, ruvia::db_write_query_builder<service::device::entities::DeviceDataEntity>& insertedBuilder, ruvia::db_write_query_builder<persistence::DeviceDataStorageStateEntity>& storedAnchorsBuilder, HistoryPlan plan);

    static void appendLatestWrites(ruvia::db_query_builder<service::device::entities::DeviceDataEntity>& persistedBuilder, ruvia::db_write_query_builder<latest::persistence::DeviceLatestValueEntity>& latestValuesBuilder, ruvia::db_write_query_builder<persistence::DeviceDataIngestStateEntity>& stateUpdatedBuilder, HistoryPlan plan);

    static ruvia::task<void> persistTransaction(ruvia::db_transaction& transaction, HistoryMessages messages, std::span<const std::string_view> deviceIds, bool authoritativeDerivedHistory = false);
};

[[nodiscard]] common::TelemetryPort projectionPort();

} // namespace service::telemetry
