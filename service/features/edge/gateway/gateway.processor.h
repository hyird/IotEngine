#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/edge/acquisition/acquisition.processor.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/gateway/gateway.types.h"
#include "service/features/edge/projection/projection.types.h"
#include "service/features/edge/session/session.processor.h"

namespace service::edge::gateway {

class GatewayProcessor final {
  public:
    static std::uint64_t newSessionEpoch();

    // The driver owns this scope on the accepting Worker. This resource only
    // registers its business delivery target; it owns no socket or running task.
    class ConnectionRegistration final {
      public:
        ConnectionRegistration(ruvia::upgraded_context& context, const ConnectionIdentity& identity);

        ruvia::task<void> bind(ruvia::upgraded_context& context, SessionCallbacks callbacks);

        ConnectionRegistration(const ConnectionRegistration&) = delete;
        ConnectionRegistration& operator=(const ConnectionRegistration&) = delete;

        ~ConnectionRegistration();

      private:
        SessionDispatcher& dispatcher_;
        const ConnectionIdentity& identity_;
    };

    // 优先使用 Hello 写回的注册状态；过时的 Hello 不会覆盖更新的节点快照。
    static ruvia::task<Enrollment> acceptHello(ruvia::upgraded_context& c, const pb::Hello& hello);

    static ruvia::task<Enrollment> loadEnrollment(ruvia::upgraded_context& c, std::string_view imei);

    [[nodiscard]] static ConnectionIdentity connectionIdentity(ruvia::upgraded_context& c, std::string nodeId, std::uint64_t epoch);

    static ruvia::task<void> openSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity);

    static ruvia::task<bool> renewSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity);

    static ruvia::task<void> closeSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity);

    // Transport acknowledgements are produced only after the corresponding
    // business operation has accepted the payload. A returned sample still
    // awaits its owner's commit.
    static ruvia::task<projection::Projected> acceptPayload(
        ruvia::upgraded_context& c,
        const ConnectionIdentity& identity,
        acquisition::NodeAcquisition& node,
        const pb::Envelope& input
    );

    static bool queuedEnvelopeIsCurrent(
        const pb::Envelope& envelope,
        const ConnectionIdentity& identity,
        std::uint64_t now
    );

    static EgressQueues egressQueues(std::string_view nodeId);

    enum class CommandHead { Empty,
                             Discarded,
                             Ready };
    static ruvia::task<CommandHead> commandHead(ruvia::upgraded_context& c, const ConnectionIdentity& identity, std::string_view key);

    // One pop per call preserves the bounded drain's treatment of invalid and
    // stale entries. Device commands claim their persisted attempt exactly once.
    static ruvia::task<std::optional<QueuedEnvelope>> takeQueuedEnvelope(
        ruvia::upgraded_context& c,
        const ConnectionIdentity& identity,
        std::string_view key,
        Queue queue
    );

    static ruvia::task<void> returnUndelivered(
        ruvia::upgraded_context& c,
        const ConnectionIdentity& identity,
        QueuedEnvelope item,
        bool writeStarted
    );

    static ruvia::task<pb::FirmwareChunk> firmwareChunk(
        ruvia::upgraded_context& c,
        const ConnectionIdentity& identity,
        FirmwareTransfer& transfer,
        const pb::FirmwareChunkRequest& request
    );

    static ruvia::task<std::int64_t> databaseTimeMilliseconds(ruvia::upgraded_context& context);

    static void applyCommandDeadline(pb::CommandRequest& request, std::optional<std::int64_t> deadlineMs);

    // Reads one bounded chunk of a stored firmware image for the node WebSocket.
    static FirmwareChunk readFirmwareChunk(const std::filesystem::path& path, std::uint64_t expectedSize, std::uint64_t offset);

    // Cleanup only touches files this service names: <uuid>.bin directly inside
    // the firmware directory. Both paths must already be absolute and normalized.
    static bool managedFirmwareFile(const std::filesystem::path& path, const std::filesystem::path& directory);

    static ruvia::task<std::optional<std::chrono::milliseconds>> cleanupFirmwares(
        ruvia::web_worker_context& context,
        const std::filesystem::path& directory
    );
};

// 一轮回收只用一份引用快照。事务内选择过期记录，提交后在阻塞池删文件并返回下次等待时间。
class FirmwareCleanup final {
  public:
    explicit FirmwareCleanup(std::filesystem::path directory) : directory_(std::move(directory)) {}

    [[nodiscard]] bool expire(const std::string& storagePath, bool active, std::chrono::milliseconds age);
    [[nodiscard]] std::optional<std::chrono::milliseconds> sweep();

  private:
    void schedule(std::chrono::milliseconds delay);

    std::filesystem::path directory_;
    std::vector<std::filesystem::path> expired_;
    std::unordered_set<std::filesystem::path> referenced_;
    std::optional<std::chrono::milliseconds> delay_;
};

} // namespace service::edge::gateway
