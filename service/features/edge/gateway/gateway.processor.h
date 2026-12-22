#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/blocking_pool.h>
#include <ruvia/context.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/task.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/web_worker.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/edge/operations.port.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/gateway/gateway.entity.h"
#include "service/features/edge/gateway/gateway.types.h"
#include "service/features/live/live.processor.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"

namespace service::edge {
class SessionDispatcher;
}

namespace service::edge::gateway {

class GatewayProcessor final {
  public:
    static std::uint64_t newSessionEpoch();

    // The driver owns this scope on the accepting Worker. This resource only
    // registers its business delivery target; it owns no socket or running task.
    class ConnectionRegistration final {
      public:
        ConnectionRegistration(
            ruvia::upgraded_context& context,
            const ConnectionIdentity& identity,
            std::function<void()> wake,
            std::function<void(std::string_view)> failure
        );

        ConnectionRegistration(const ConnectionRegistration&) = delete;
        ConnectionRegistration& operator=(const ConnectionRegistration&) = delete;

        ~ConnectionRegistration();

      private:
        SessionDispatcher& dispatcher_;
        std::string_view nodeId_;
        std::uint64_t epoch_;
    };

    // The hello is durably handed to this Worker's projector before enrollment
    // is consulted, including for nodes that are still pending approval.
    static ruvia::task<std::optional<Enrollment>> acceptHello(
        ruvia::upgraded_context& c,
        std::size_t workerIndex,
        std::string_view wire,
        std::string_view imei
    );

    static ruvia::task<IngressStatus> openSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity);

    static ruvia::task<bool> renewSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity);

    static ruvia::task<void> closeSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity);

    static ruvia::task<IngressStatus> acceptIngress(
        ruvia::upgraded_context& c,
        const ConnectionIdentity& identity,
        const pb::Envelope& envelope,
        std::string_view wire,
        bool freshTelemetry
    );

    // Transport acknowledgements are produced only after the corresponding
    // business operation has accepted the payload.
    static ruvia::task<void> acceptPayload(
        ruvia::upgraded_context& c,
        const ConnectionIdentity& identity,
        const pb::Envelope& input,
        bool capabilitySeen,
        std::uint64_t configSentAtMs
    );

    static bool queuedEnvelopeIsCurrent(
        const pb::Envelope& envelope,
        const ConnectionIdentity& identity,
        std::uint64_t now
    );

    static EgressQueues egressQueues(std::string_view nodeId);

    // One pop per call preserves the bounded drain's treatment of invalid and
    // stale entries. Device commands claim their persisted attempt exactly once.
    static ruvia::task<std::optional<QueuedEnvelope>> takeQueuedEnvelope(
        ruvia::upgraded_context& c,
        const ConnectionIdentity& identity,
        std::string_view key
    );

    static ruvia::task<void> returnUndelivered(
        ruvia::upgraded_context& c,
        std::string_view key,
        const QueuedEnvelope& item
    );

    static ruvia::task<pb::FirmwareChunk> firmwareChunk(
        ruvia::upgraded_context& c,
        std::string_view nodeId,
        FirmwareTransfer& transfer,
        const pb::FirmwareChunkRequest& request
    );

    static ruvia::task<Enrollment> loadEnrollment(ruvia::upgraded_context& c, std::string_view imei, std::string_view pendingNodeId = {});

    static ruvia::task<std::int64_t> databaseTimeMilliseconds(ruvia::upgraded_context& context);

    static void applyCommandDeadline(pb::CommandRequest& request, std::optional<std::int64_t> deadlineMs);

    // Reads one bounded chunk of a stored firmware image for the node WebSocket.
    static FirmwareChunk readFirmwareChunk(const std::filesystem::path& path, std::uint64_t expectedSize, std::uint64_t offset);

    // Cleanup only touches files this service names: <uuid>.bin directly inside
    // the firmware directory. Both paths must already be absolute and normalized.
    static bool managedFirmwareFile(const std::filesystem::path& path, const std::filesystem::path& directory);

    // Records older than the retention with no firmware task that is still running
    // or finished within the retention. Columns: id::text, storage_path.
    template <typename Database>
    static auto expiredFirmwareQuery(Database&& database) {
        using Firmware = service::edge_node::entities::EdgeFirmwareEntity;
        using Task = service::edge_node::entities::EdgeTaskEntity;
        using Type = ruvia::db_data_type;
        ruvia::db_query active;
        const auto cutoff = ruvia::db_expr::now() - ruvia::pg_expr::interval(kRetentionInterval);
        active.select(ruvia::db_expr::value(1)).from(Task::table_name(), "task").where(Task::column<"task_type">("task") == "firmware").and_where(ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "firmware_id") == Firmware::column<"id">("firmware").to_expr().cast(Type::text)).and_where(Task::column<"status">("task").not_in({ "succeeded", "failed" }) || (ruvia::db_expr::coalesce({ Task::column<"completed_at">("task").to_expr(), Task::column<"updated_at">("task").to_expr(), Task::column<"created_at">("task").to_expr() }) >= cutoff));
        auto candidatesBuilder = database.template repository<Firmware>().query_builder("firmware");
        candidatesBuilder.select({ Firmware::column<"id">("firmware").to_expr().cast(Type::text).as("id"), Firmware::column<"storage_path">("firmware").select() })
            .where(Firmware::column<"created_at">("firmware").to_expr() < cutoff)
            .and_where(ruvia::db_predicate::not_exists(active))
            .order_by(Firmware::column<"created_at">("firmware").asc());
        return candidatesBuilder;
    }

    template <typename Database>
    static auto firmwareRemovalQuery(Database&& database, std::string_view id) {
        using Firmware = service::edge_node::entities::EdgeFirmwareEntity;
        auto removalBuilder = database.template repository<Firmware>().delete_builder();
        removalBuilder.where(ruvia::db_expr::column(Firmware::column<"id">().name()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        return removalBuilder;
    }

    // One row per firmware record: storage_path, the number of its firmware tasks
    // that are not succeeded/failed, and the milliseconds (ceil, relative to the
    // database clock) until it becomes collectable: GREATEST(created_at, latest
    // COALESCE(completed_at, updated_at, created_at) of its tasks) + retention - now().
    template <typename Database>
    static auto firmwareCleanupScheduleQuery(Database&& database) {
        using Firmware = service::edge_node::entities::EdgeFirmwareEntity;
        using Task = service::edge_node::entities::EdgeTaskEntity;
        using Type = ruvia::db_data_type;
        const auto activeTasks = ruvia::pg_expr::filter(
            ruvia::db_expr::count(Task::column<"id">("task").to_expr()),
            Task::column<"status">("task").not_in({ "succeeded", "failed" })
        );
        const auto lastUse = (ruvia::db_expr::max)(ruvia::db_expr::coalesce({ Task::column<"completed_at">("task").to_expr(), Task::column<"updated_at">("task").to_expr(), Task::column<"created_at">("task").to_expr() }));
        const auto collectableAt = ruvia::db_expr::greatest({ Firmware::column<"created_at">("firmware").to_expr(), lastUse }) + ruvia::pg_expr::interval(kRetentionInterval);
        const auto delayMilliseconds = (ruvia::db_expr::call("ceil", { ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (collectableAt - ruvia::db_expr::now())) * ruvia::db_expr::value(std::int64_t{ 1000 }) })).cast(Type::big_int);
        auto scheduleBuilder = database.template repository<Firmware>().query_builder("firmware");
        scheduleBuilder.select({ Firmware::column<"storage_path">("firmware").select(), { "active_tasks", activeTasks }, { "delay_ms", delayMilliseconds } })
            .template join<Task>(ruvia::db_join_type::left, "task", (Task::column<"task_type">("task") == "firmware") && (ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "firmware_id") == Firmware::column<"id">("firmware").to_expr().cast(Type::text)))
            .group_by({ Firmware::column<"id">("firmware").to_expr(), Firmware::column<"storage_path">("firmware").to_expr(), Firmware::column<"created_at">("firmware").to_expr() });
        return scheduleBuilder;
    }

    // Deletes up to kFirmwareCleanupBatch expired records (commit first, then their
    // files), then up to kFirmwareCleanupBatch unreferenced owned files older than
    // the retention. Each phase runs only while its transaction holds the claim.
    template <typename Context, typename PgTransaction = ruvia::pg_transaction>
    static ruvia::task<FirmwareCleanupResult> cleanupFirmwares(Context& context, const std::filesystem::path& directory) {
        FirmwareCleanupResult result;
        std::vector<std::filesystem::path> removedPaths;
        result.claimed = co_await db(context).in_transaction([&directory, &removedPaths](auto& transaction) -> ruvia::task<bool> {
            if (!co_await claimFirmwareCleanup<PgTransaction>(transaction)) {
                co_return false;
            }
            const auto rows = co_await expiredFirmwareQuery(transaction).template get_many<service::edge_node::entities::EdgeFirmwareEntity>();
            for (const auto& row : rows) {
                if (removedPaths.size() == kFirmwareCleanupBatch) {
                    break;
                }
                auto path = storedFirmwarePath(row.template get<"storage_path">());
                if (!managedFirmwareFile(path, directory)) {
                    continue;
                }
                (void)co_await firmwareRemovalQuery(transaction, row.template get<"id">()).execute();
                removedPaths.push_back(std::move(path));
            }
            co_return true;
        });
        if (!result.claimed) {
            co_return result;
        }
        // 先提交删除记录；提交结果不确定时不删除文件，下一次按孤立文件回收。
        if (!removedPaths.empty()) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
        result.removedRecords = removedPaths.size();
        const bool hasRemovedPaths = !removedPaths.empty();
        auto removeExpiredFiles = [paths = std::move(removedPaths)]() {
            for (const auto& path : paths) {
                std::error_code error;
                const auto status = std::filesystem::symlink_status(path, error);
                if (error == std::errc::no_such_file_or_directory) {
                    continue;
                }
                if (error) {
                    throw std::filesystem::filesystem_error("inspect expired firmware", path, error);
                }
                if (std::filesystem::is_regular_file(status)) {
                    std::filesystem::remove(path);
                }
            }
        };
        if (hasRemovedPaths) {
            if constexpr (requires { context.worker(); }) {
                (co_await ruvia::run_blocking_joined(
                     context.worker(),
                     std::move(removeExpiredFiles),
                     { .stop_token_ = context.stop_token() }
                 ))
                    .take_value();
            } else {
                removeExpiredFiles();
            }
        }
        bool dirExists = false;
        if constexpr (requires { context.worker(); }) {
            dirExists = (co_await ruvia::run_blocking_joined(
                             context.worker(),
                             [directory]() {
                                 return firmwareDirectoryExists(directory);
                             },
                             { .stop_token_ = context.stop_token() }
                         ))
                            .take_value();
        } else {
            dirExists = firmwareDirectoryExists(directory);
        }
        if (!dirExists) {
            co_return result;
        }
        // 数据库未引用的最终文件来自中断/不确定的上传提交。只回收自有命名、
        // 超过保留期的普通文件；活动 .upload 文件仍由上传恢复锁保护。
        std::unordered_set<std::string> paths;
        const bool orphanClaimed = co_await db(context).in_transaction([&paths](auto& transaction) -> ruvia::task<bool> {
            if (!co_await claimFirmwareCleanup<PgTransaction>(transaction)) {
                co_return false;
            }
            using Firmware = service::edge_node::entities::EdgeFirmwareEntity;
            auto references = transaction.template repository<Firmware>().query_builder();
            references.select({ Firmware::column<"storage_path">().select() });
            const auto referenced = co_await references.template get_scalars<std::string>();
            paths.reserve(referenced.size());
            for (const auto& path : referenced) {
                paths.insert(storedFirmwarePath(path).string());
            }
            co_return true;
        });
        if (!orphanClaimed) {
            co_return result;
        }
        const auto oldest = std::filesystem::file_time_type::clock::now() - kFirmwareRetention;
        auto removeOrphanFiles = [directory, paths = std::move(paths), oldest]() -> std::size_t {
            std::size_t removedFiles = 0;
            for (const auto& entry : std::filesystem::directory_iterator(directory)) {
                const auto path = entry.path().lexically_normal();
                if (!managedFirmwareFile(path, directory) || paths.contains(path.string()) ||
                    !std::filesystem::is_regular_file(entry.symlink_status()) || entry.last_write_time() >= oldest) {
                    continue;
                }
                std::filesystem::remove(path);
                if (++removedFiles == kFirmwareCleanupBatch) {
                    break;
                }
            }
            return removedFiles;
        };
        if constexpr (requires { context.worker(); }) {
            result.removedFiles = (co_await ruvia::run_blocking_joined(
                                       context.worker(),
                                       std::move(removeOrphanFiles),
                                       { .stop_token_ = context.stop_token() }
                                   ))
                                      .take_value();
        } else {
            result.removedFiles = removeOrphanFiles();
        }
        co_return result;
    }

    // Time until the earliest cleanup this Worker can perform: the earliest
    // collectable owned record without an unfinished task, or the earliest
    // unreferenced owned file in the directory (mtime + retention). Empty when
    // nothing is pending; never negative.
    template <typename Context>
    static ruvia::task<std::optional<std::chrono::milliseconds>> nextFirmwareCleanupDelay(
        Context& context,
        const std::filesystem::path& directory
    ) {
        std::optional<std::chrono::milliseconds> delay;
        const auto consider = [&delay](std::chrono::milliseconds candidate) {
            candidate = std::max(candidate, std::chrono::milliseconds::zero());
            if (!delay || candidate < *delay) {
                delay = candidate;
            }
        };
        const auto rows = co_await firmwareCleanupScheduleQuery(db(context)).template get_many<persistence::FirmwareCleanupSchedule>();
        std::unordered_set<std::string> referenced;
        referenced.reserve(rows.size());
        for (const auto& row : rows) {
            const auto path = storedFirmwarePath(row.template get<"storage_path">());
            referenced.insert(path.string());
            if (row.template get<"active_tasks">() != 0 || !managedFirmwareFile(path, directory)) {
                continue;
            }
            consider(std::chrono::milliseconds(row.template get<"delay_ms">()));
        }
        auto scanDisk = [directory, referenced = std::move(referenced)]() -> std::optional<std::chrono::milliseconds> {
            if (!firmwareDirectoryExists(directory)) {
                return std::nullopt;
            }
            std::optional<std::chrono::milliseconds> earliest;
            const auto now = std::filesystem::file_time_type::clock::now();
            for (const auto& entry : std::filesystem::directory_iterator(directory)) {
                const auto path = entry.path().lexically_normal();
                if (!managedFirmwareFile(path, directory) || referenced.contains(path.string()) ||
                    !std::filesystem::is_regular_file(entry.symlink_status())) {
                    continue;
                }
                const auto candidate = ruvia::ceil_milliseconds(entry.last_write_time() + kFirmwareRetention - now);
                if (!earliest || candidate < *earliest) {
                    earliest = candidate;
                }
            }
            return earliest;
        };
        std::optional<std::chrono::milliseconds> diskDelay;
        if constexpr (requires { context.worker(); }) {
            diskDelay = (co_await ruvia::run_blocking_joined(context.worker(), std::move(scanDisk))).take_value();
        } else {
            diskDelay = scanDisk();
        }
        if (diskDelay) {
            consider(*diskDelay);
        }
        co_return delay;
    }

    template <typename Context>
    static ruvia::task<void> requestFirmwareCleanup(Context& context) {
        context.template worker_state<FirmwareCleanupSignal>().request();
        co_return;
    }

  private:
    static constexpr std::string_view kRetentionInterval{ "1 hour" };

    template <typename PgTransaction, typename Transaction>
    static ruvia::task<bool> claimFirmwareCleanup(Transaction& transaction) {
        if (co_await PgTransaction(transaction).try_advisory_lock(service::message::lock::kFirmwareStorageClass, service::message::lock::kFirmwareStorageObject)) {
            co_return true;
        }
        co_await transaction.rollback();
        co_return false;
    }

    // Stored paths are resolved like the upload path that wrote them; an
    // unresolvable value is treated as unowned and never deleted.
    static std::filesystem::path storedFirmwarePath(const std::string& value);

    static bool firmwareDirectoryExists(const std::filesystem::path& directory);
};

[[nodiscard]] common::EdgeFirmwarePort firmwarePort();

} // namespace service::edge::gateway
