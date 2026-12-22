#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_statement_runner.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/edge/snapshot.port.h"
#include "service/common/types/uuid.h"
#include "service/features/configuration/configuration.types.h"
#include "service/features/edge/config_snapshot/config_snapshot.entity.h"
#include "service/features/edge/config_snapshot/config_snapshot.types.h"
#include "service/features/edge/edge.protocol.h"

namespace service::edge {

// Stateless: every operation receives the Worker context it runs on.
class ConfigSnapshotPublisher final {
  public:
    static ruvia::task<std::string> stageSnapshot(ruvia::db_statement_runner database, service::common::UuidV7State& ids, std::string_view nodeId, std::string_view actorId, bool manual);

    template <typename Context>
    static ruvia::task<std::uint64_t> queueSnapshot(Context& c, std::string_view eventId);

  private:
    using Snapshot = AcquisitionSnapshot;

    struct Delivery final {
        std::string nodeId;
        std::uint64_t revision{};
        std::optional<Snapshot> snapshot;
        std::int64_t errorCode{};
        std::int64_t generation{};
        bool claimed{};
        bool published{};
    };

  public:
    // The report cursor and its recovery request commit together. Retrying a
    // committed report leaves its original event to the durable outbox.
    class Recovery final {
        friend class ConfigSnapshotPublisher;
        Delivery delivery;
        std::string eventId;
    };

    static ruvia::task<void> stageReportRecovery(ruvia::web_worker_context& c, ruvia::db_transaction& fence, std::string_view nodeId, Recovery& recovery);

    template <typename Context>
    static ruvia::task<void> finishRecovery(Context& c, const Recovery& recovery, bool changed);

    static ruvia::task<void> requeueIfStale(ruvia::upgraded_context& c, std::string_view nodeId, std::uint64_t reportedRevision);

    template <typename Database>
    static ruvia::task<std::optional<AcquisitionSnapshot>> loadSnapshotByDigest(Database& database, std::string_view nodeId, std::string_view digest);

    template <typename Database>
    static ruvia::task<std::vector<pb::ConfigItem>>
    loadItems(Database& database, std::string_view nodeId, std::map<std::string, service::configuration::DerivedConfiguration>* calculations = nullptr);

  private:
    static bool needsRecovery(const persistence::DesiredConfiguration& desired, std::uint64_t activeRevision);

    template <typename Context>
    static ruvia::task<void> stageRecovery(Context& c, ruvia::db_transaction& fence, std::string_view nodeId, const persistence::DesiredConfiguration& desired, Recovery& recovery);

    static ruvia::task<std::string> insertRequest(ruvia::db_statement_runner database, service::common::UuidV7State& ids, std::string_view nodeId, const SnapshotRequest& request);

    static void bindRevision(SnapshotRequest& request, const Delivery& delivery);

    template <typename Context>
    static ruvia::task<void> buildAndStore(Context& c, ruvia::db_transaction& fence, Delivery& delivery, std::optional<std::string_view> actorId);

    template <typename Context>
    static ruvia::task<void> prepare(Context& c, ruvia::db_transaction& fence, std::string_view eventId, Delivery& delivery);

    template <typename Context>
    static ruvia::task<void> deliver(Context& c, std::string_view eventId, const Delivery& delivery);

    static ruvia::task<Snapshot> loadSnapshotByRevision(ruvia::db_transaction& fence, std::string_view nodeId, std::uint64_t revision);

    template <typename Context>
    static ruvia::task<std::optional<Snapshot>> buildSnapshot(Context& c, ruvia::db_transaction& fence, std::string_view nodeId, std::uint64_t revision);

    template <typename Context>
    static ruvia::task<void> replaceQueue(Context& c, std::string_view eventId, const Delivery& delivery);
};

extern template ruvia::task<std::uint64_t> ConfigSnapshotPublisher::queueSnapshot(ruvia::context&, std::string_view);
extern template ruvia::task<std::uint64_t> ConfigSnapshotPublisher::queueSnapshot(ruvia::web_worker_context&, std::string_view);
extern template ruvia::task<void> ConfigSnapshotPublisher::finishRecovery(ruvia::web_worker_context&, const ConfigSnapshotPublisher::Recovery&, bool);
extern template ruvia::task<std::optional<AcquisitionSnapshot>> ConfigSnapshotPublisher::loadSnapshotByDigest(ruvia::db_executor&, std::string_view, std::string_view);
extern template ruvia::task<std::vector<pb::ConfigItem>> ConfigSnapshotPublisher::loadItems(ruvia::db_executor&, std::string_view, std::map<std::string, service::configuration::DerivedConfiguration>*);
extern template ruvia::task<std::optional<AcquisitionSnapshot>> ConfigSnapshotPublisher::loadSnapshotByDigest(ruvia::db_transaction&, std::string_view, std::string_view);
extern template ruvia::task<std::vector<pb::ConfigItem>> ConfigSnapshotPublisher::loadItems(ruvia::db_transaction&, std::string_view, std::map<std::string, service::configuration::DerivedConfiguration>*);

[[nodiscard]] common::EdgeSnapshotPort snapshotPort();

} // namespace service::edge
