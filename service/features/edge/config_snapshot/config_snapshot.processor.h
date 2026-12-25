#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_statement_runner.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/edge/snapshot.port.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/features/edge/config_snapshot/config_snapshot.types.h"

namespace service::edge {

// Stateless: every operation receives the Worker context it runs on.
class ConfigSnapshotPublisher final {
  public:
    static ruvia::task<common::Result<std::string>> stageSnapshot(ruvia::db_statement_runner database, service::common::UuidV7State& ids, std::string_view nodeId, std::string_view actorId, bool manual);

    template <typename Context>
    static ruvia::task<common::Result<std::uint64_t>> queueSnapshot(Context& c, std::string_view eventId);

    // 节点报告实际版本后调用：目标版本未送达时重发，内容过期时生成新版本。
    // current 只用来判断是否需要恢复，生成时在事务内重新读取。返回是否发现偏差。
    static ruvia::task<bool> recover(ruvia::upgraded_context& c, std::string_view nodeId, std::uint64_t epoch, const NodeConfiguration& current);

    // 在同一只读快照中核对候选、节点拒绝回执及必要的恢复版本。
    static ruvia::task<DecoderConfiguration> currentConfiguration(ruvia::upgraded_context& c, std::string_view nodeId, bool hasDecoder);

    static ruvia::task<std::optional<AcquisitionSnapshot>> loadSnapshotByDigest(ruvia::db_executor database, std::string_view nodeId, std::string_view digest);

  private:
    struct Delivery final {
        std::string nodeId;
        std::uint64_t revision{};
        std::optional<AcquisitionSnapshot> snapshot;
        std::int64_t errorCode{};
        std::int64_t generation{};
        bool claimed{};
        bool published{};
        bool revisionChanged{};
    };

    static ruvia::task<void> lockNode(ruvia::db_transaction& transaction, std::string_view nodeId);

    static ruvia::task<NodeConfiguration> loadConfiguration(ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view capability);

    static ruvia::task<common::Result<std::string>> insertRequest(ruvia::db_statement_runner database, service::common::UuidV7State& ids, std::string_view nodeId, const SnapshotRequest& request);

    static void bindRevision(SnapshotRequest& request, const Delivery& delivery);

    template <typename Context>
    static ruvia::task<void> createRevision(Context& c, ruvia::db_transaction& transaction, Delivery& delivery, NodeConfiguration configuration, std::optional<std::string_view> actorId);

    template <typename Context>
    static ruvia::task<void> prepare(Context& c, ruvia::db_transaction& transaction, std::string_view eventId, Delivery& delivery);

    static ruvia::task<std::string> prepareRecovery(ruvia::upgraded_context& c, ruvia::db_transaction& transaction, Delivery& delivery, std::uint64_t epoch);

    template <typename Context>
    static ruvia::task<void> deliver(Context& c, std::string_view eventId, const Delivery& delivery);

    static ruvia::task<AcquisitionSnapshot> loadSnapshotByRevision(ruvia::db_transaction& transaction, std::string_view nodeId, std::uint64_t revision);

    template <typename Context>
    static AcquisitionSnapshot buildSnapshot(Context& c, std::string_view nodeId, std::uint64_t revision, NodeConfiguration configuration);

    template <typename Context>
    static ruvia::task<void> replaceQueue(Context& c, std::string_view eventId, const Delivery& delivery);
};

extern template ruvia::task<common::Result<std::uint64_t>> ConfigSnapshotPublisher::queueSnapshot(ruvia::context&, std::string_view);
extern template ruvia::task<common::Result<std::uint64_t>> ConfigSnapshotPublisher::queueSnapshot(ruvia::web_worker_context&, std::string_view);

[[nodiscard]] common::EdgeSnapshotPort snapshotPort();

} // namespace service::edge
