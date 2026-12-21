#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/blocking_pool.h>
#include <ruvia/context.h>
#include <ruvia/crypto.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/message_live.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/features/command/command.entity.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/edge.service.h"
#include "service/features/edge/gateway/gateway.entity.h"
#include "service/features/edge/gateway/gateway.types.h"
#include "service/features/edge/projection/projection.entity.h"
#include "service/features/edge/serial_debug/serial_debug.service.h"
#include "service/features/edge/session/session.service.h"
#include "service/features/edge/terminal/terminal.service.h"
#include "service/features/live/live.service.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"

namespace service::edge::gateway {

inline constexpr std::string_view kSaveLogResultScript = R"lua(
redis.call('SET', KEYS[1], ARGV[1], 'EX', 60)
if ARGV[2] == '1' then
  redis.call('SET', KEYS[2], ARGV[1])
  redis.call('PUBLISH', KEYS[3], ARGV[3])
end
return redis.call('PUBLISH', KEYS[1], '')
)lua";

inline constexpr std::string_view kSaveNodeResultScript = R"lua(
redis.call('SET', KEYS[1], ARGV[1], 'EX', 60)
return redis.call('PUBLISH', KEYS[1], '')
)lua";

class GatewayService final {
  public:
    static std::uint64_t newSessionEpoch() {
        std::uint64_t value{};
        if (!ruvia::fill_random_bytes(std::as_writable_bytes(std::span(&value, 1)))) {
            throw std::runtime_error("edge session epoch generation failed");
        }
        return value == 0 ? 1 : value;
    }

    // The driver owns this scope on the accepting Worker. This resource only
    // registers its business delivery target; it owns no socket or running task.
    class ConnectionRegistration final {
      public:
        ConnectionRegistration(
            ruvia::upgraded_context& context,
            const ConnectionIdentity& identity,
            std::function<void()> wake,
            std::function<void(std::string_view)> failure
        ) : dispatcher_(context.worker_state<SessionDispatcher>()),
            nodeId_(identity.nodeId), epoch_(identity.epoch) {
            dispatcher_.registerSession(std::string(nodeId_), epoch_, std::move(wake), std::move(failure));
        }

        ConnectionRegistration(const ConnectionRegistration&) = delete;
        ConnectionRegistration& operator=(const ConnectionRegistration&) = delete;

        ~ConnectionRegistration() { dispatcher_.unregisterSession(nodeId_, epoch_); }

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
    ) {
        const auto& worker = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        if (!co_await projector_stream::publishIngress(
                ruvia::redis(c),
                worker.channels,
                workerIndex,
                wire,
                service::message::utcNowMilliseconds(),
                worker.instanceId
            )) {
            co_return std::nullopt;
        }
        co_return co_await loadEnrollment(c, imei);
    }

    static ruvia::task<IngressStatus> openSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity) {
        const auto& worker = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        if (!co_await session_state::claim(
                ruvia::redis(c),
                worker.channels,
                identity.nodeId,
                identity.epoch,
                identity.workerIndex,
                worker.instanceId
            )) {
            co_return IngressStatus::SessionReplaced;
        }
        // Metadata must precede all subsequent payloads on the same durable
        // Worker-isolated stream so reconnects rebuild the local projection.
        if (!co_await projector_stream::publishMetadata(ruvia::redis(c), worker.channels, identity.workerIndex, identity.nodeId, worker.instanceId)) {
            co_await closeSession(c, identity);
            co_return IngressStatus::WorkerLeaseLost;
        }
        co_return IngressStatus::Accepted;
    }

    static ruvia::task<bool> renewSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity) {
        const auto& worker = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        co_return co_await session_state::refresh(
            ruvia::redis(c),
            worker.channels,
            identity.nodeId,
            identity.epoch,
            identity.workerIndex,
            worker.instanceId
        );
    }

    static ruvia::task<void> closeSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity) {
        const auto& worker = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        (void)co_await session_state::release(
            ruvia::redis(c),
            worker.channels,
            identity.nodeId,
            identity.epoch,
            identity.workerIndex,
            worker.instanceId
        );
    }

    static ruvia::task<IngressStatus> acceptIngress(
        ruvia::upgraded_context& c,
        const ConnectionIdentity& identity,
        const pb::Envelope& envelope,
        std::string_view wire,
        bool freshTelemetry
    ) {
        const auto& worker = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        if (freshTelemetry && projectedPayload(envelope) &&
            !co_await projector_stream::publishIngress(
                ruvia::redis(c),
                c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                identity.workerIndex,
                wire,
                service::message::utcNowMilliseconds(),
                worker.instanceId
            )) {
            co_return IngressStatus::WorkerLeaseLost;
        }
        co_return IngressStatus::Accepted;
    }

    // Transport acknowledgements are produced only after the corresponding
    // business operation has accepted the payload.
    static ruvia::task<void> acceptPayload(
        ruvia::upgraded_context& c,
        const ConnectionIdentity& identity,
        const pb::Envelope& input,
        bool capabilitySeen,
        std::uint64_t configSentAtMs
    ) {
        const terminal_state::ConnectionIdentity terminalIdentity{
            identity.nodeId,
            identity.epoch,
            identity.workerIndex
        };
        switch (input.payload_case()) {
            case pb::Envelope::kHeartbeat: {
                constexpr std::uint64_t retryIntervalMs = 30000;
                const auto now = service::message::utcNowMilliseconds();
                if (capabilitySeen && (configSentAtMs == 0 || now - configSentAtMs >= retryIntervalMs)) {
                    (void)co_await ConfigService::requeueIfStale(
                        c,
                        identity.nodeId,
                        input.heartbeat().active_config_version()
                    );
                }
                break;
            }
            case pb::Envelope::kRawPacket:
                if (input.raw_packet().packet_id().size() == 16) {
                    co_await ConfigService::storeDebugPacket(c, identity.nodeId, input.raw_packet());
                }
                break;
            case pb::Envelope::kSerialDebugEvent:
                co_await serial_debug::Service::saveEvent(
                    c,
                    identity.nodeId,
                    session_state::value(identity.epoch, identity.workerIndex, c.worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId),
                    input.serial_debug_event()
                );
                break;
            case pb::Envelope::kTerminalData:
                co_await terminal_state::TerminalService::saveTerminalData(c, terminalIdentity, input.terminal_data());
                break;
            case pb::Envelope::kTerminalDataAck:
                co_await terminal_state::TerminalService::saveTerminalDataAck(c, terminalIdentity, input.terminal_data_ack());
                break;
            case pb::Envelope::kTerminalOpened:
                co_await terminal_state::TerminalService::saveTerminalOpened(c, terminalIdentity, input.terminal_opened());
                break;
            case pb::Envelope::kTerminalClose:
                co_await terminal_state::TerminalService::saveTerminalClose(c, terminalIdentity, input.terminal_close());
                break;
            case pb::Envelope::kLogResult:
                co_await saveLogResult(c, identity.nodeId, input.log_result());
                break;
            case pb::Envelope::kModbusGatewayResult:
                if (input.modbus_gateway_result().request_id().size() == 16) {
                    co_await saveNodeResult(c, service::message::edge::modbusGatewayResultKey(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, identity.nodeId, service::common::uuidText(input.modbus_gateway_result().request_id())), input.modbus_gateway_result());
                }
                break;
            case pb::Envelope::kLogLevelResult:
                if (input.log_level_result().request_id().size() == 16) {
                    co_await saveNodeResult(c, service::message::edge::logLevelResultKey(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::common::uuidText(input.log_level_result().request_id())), input.log_level_result());
                }
                break;
            default:
                break;
        }
    }

    static bool queuedEnvelopeIsCurrent(
        const pb::Envelope& envelope,
        const ConnectionIdentity& identity,
        std::uint64_t now
    ) {
        return !(envelope.has_serial_debug_request() || (envelope.has_command_request() && !envelope.command_request().node_io_channel().empty())) ||
            (envelope.session_epoch() == identity.epoch &&
             envelope.protocol_version() == service::message::edge::kProtocolVersion &&
             envelope.created_at_ms() <= now && now - envelope.created_at_ms() <= 15000);
    }

    static EgressQueues egressQueues(std::string_view nodeId) {
        return {
            service::message::edge::configKey(nodeId),
            service::message::terminal::terminalInputKey(nodeId),
            service::message::serial_debug::inputKey(nodeId),
            service::message::edge::commandQueueKey(nodeId),
            service::message::edge::vpnQueueKey(nodeId),
            service::message::edge::egressKey(nodeId),
        };
    }

    // One pop per call preserves the bounded drain's treatment of invalid and
    // stale entries. Device commands claim their persisted attempt exactly once.
    static ruvia::task<std::optional<QueuedEnvelope>> takeQueuedEnvelope(
        ruvia::upgraded_context& c,
        const ConnectionIdentity& identity,
        std::string_view key
    ) {
        auto wire = co_await ruvia::redis(c).lpop(key);
        if (!wire) {
            co_return std::nullopt;
        }
        QueuedEnvelope result{ std::move(*wire) };
        if (!protocol::decode(result.wire, result.envelope) ||
            !queuedEnvelopeIsCurrent(result.envelope, identity, service::message::utcNowMilliseconds())) {
            co_return result;
        }
        if (result.envelope.has_vpn_config_request()) {
            const auto& request = result.envelope.vpn_config_request();
            if (request.request_id().size() != 16) {
                co_return result;
            }
            using Task = persistence::EdgeTaskEntity;
            const auto id = service::common::uuidText(request.request_id());
            const auto epoch = std::to_string(identity.epoch);
            const auto version = std::to_string(request.config_version());
            const auto body = Task::column<"request">().to_expr();
            auto claim = ruvia::db(c).repository<Task>().update_builder();
            // An offline queue may contain superseded revisions. Record the session
            // that actually receives the request, not the one that scheduled it.
            claim.set(Task::column<"status">().set("running"))
                .set(Task::column<"updated_at">().set_now())
                .set(Task::column<"request">().set(ruvia::pg_expr::jsonb_set(body, { "sessionEpoch" }, ruvia::db_expr::call("to_jsonb", { ruvia::db_expr::value(epoch).cast(ruvia::db_data_type::text) }))))
                .where(Task::column<"id">() == id)
                .and_where(Task::column<"node_id">() == identity.nodeId)
                .and_where(Task::column<"task_type">() == "vpn")
                .and_where(ruvia::pg_expr::json_text_equals(body, "configVersion", version))
                .and_where((Task::column<"status">() == "pending") || ((Task::column<"status">() == "running") && (ruvia::pg_expr::json_get_text(body, "sessionEpoch") != ruvia::db_expr::value(epoch))));
            if (!(co_await claim.execute()).affected_rows()) {
                co_return result;
            }
        } else if (result.envelope.has_command_request() && !result.envelope.command_request().node_io_channel().empty()) {
            using Task = persistence::EdgeTaskEntity;
            auto claim = ruvia::db(c).repository<Task>().update_builder();
            const auto id = service::common::uuidText(result.envelope.command_request().command_id());
            const auto deadline = ruvia::pg_expr::json_get_text(Task::column<"request">().to_expr(), "startBeforeMs").cast(ruvia::db_data_type::big_int);
            const auto now = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp()) * ruvia::db_expr::value(std::int64_t{ 1000 });
            claim.set(Task::column<"status">().set("running")).set(Task::column<"updated_at">().set_now()).where((Task::column<"id">() == id && Task::column<"node_id">() == identity.nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() == std::string_view("pending"))).and_where(deadline > now);
            if (!(co_await claim.execute()).affected_rows()) {
                co_return result;
            }
            co_await service::live::notifyOutboxIfWorker(c);
        } else if (result.envelope.has_command_request()) {
            const auto id = service::common::uuidText(result.envelope.command_request().command_id());
            const auto deadlineMs = co_await claimCommand(c, id, identity.nodeId);
            if (!deadlineMs) {
                co_return result;
            }
            applyCommandDeadline(*result.envelope.mutable_command_request(), deadlineMs);
        }
        result.deliver = true;
        co_return result;
    }

    static ruvia::task<void> returnUndelivered(
        ruvia::upgraded_context& c,
        std::string_view key,
        const QueuedEnvelope& item
    ) {
        // Physical commands cannot be replayed after claiming transmission;
        // serial requests belong to a short-lived session. Other tasks retain
        // their existing reconnect/retry contract and original unbound bytes.
        if (!item.envelope.has_command_request() && !item.envelope.has_serial_debug_request()) {
            (void)co_await ruvia::redis(c).lpush(key, item.wire);
        }
    }

    static ruvia::task<pb::FirmwareChunk> firmwareChunk(
        ruvia::upgraded_context& c,
        std::string_view nodeId,
        FirmwareTransfer& transfer,
        const pb::FirmwareChunkRequest& request
    ) {
        const bool sameRequest = transfer.loaded &&
            std::memcmp(transfer.requestId.data(), request.request_id().data(), 16) == 0;
        if (!sameRequest) {
            transfer.loaded = false;
            transfer.path.clear();
            transfer.size = 0;
            const auto requestId = service::common::uuidText(request.request_id());
            if (const auto source = co_await loadFirmwareSource(c, requestId, nodeId)) {
                std::memcpy(transfer.requestId.data(), request.request_id().data(), 16);
                transfer.path = std::filesystem::path(source->storagePath);
                transfer.size = source->sizeBytes;
                transfer.loaded = true;
            }
        }
        pb::FirmwareChunk chunk;
        chunk.set_request_id(request.request_id());
        chunk.set_offset(request.offset());
        if (!transfer.loaded) {
            chunk.set_error("firmware transfer source is unavailable");
            co_return chunk;
        }
        auto value = (co_await c.run_blocking_joined(
                          [path = transfer.path, size = transfer.size, offset = request.offset()] {
                              return readFirmwareChunk(path, size, offset);
                          }
                      )).take_value();
        if (!value.error.empty()) {
            chunk.set_error(value.error);
        } else {
            chunk.set_data(std::move(value.data));
            chunk.set_eof(value.eof);
        }
        co_return chunk;
    }

    static ruvia::task<Enrollment> loadEnrollment(ruvia::upgraded_context& c, std::string_view imei, std::string_view pendingNodeId = {}) {
        const auto value = co_await ruvia::redis(c).get(service::message::edge::authKey(imei));
        if (value) {
            auto record = EnrollmentRecord::decode(std::string_view(value->data(), value->size()));
            if (record) {
                co_return Enrollment{ std::move(record->nodeId), record->status == "approved" };
            }
        }
        co_return Enrollment{ pendingNodeId.empty() ? service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()) : std::string(pendingNodeId), false };
    }

    static ruvia::task<void> saveLogResult(ruvia::upgraded_context& c, std::string_view nodeId, const pb::LogResult& result) {
        if (result.request_id().size() != 16) {
            co_return;
        }
        NodeResultRecord record;
        if (!result.SerializeToString(&record.protobufBytes)) {
            co_return;
        }
        const auto id = service::common::uuidText(result.request_id());
        const auto& scope = c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
        const auto key = service::message::edge::logResultKey(scope, id);
        const auto snapshot = service::message::edge::logSnapshotKey(nodeId);
        const auto channel = service::message::live::channel(scope, service::message::live::topic::kEdgeLogs);
        const std::string_view keys[]{ key, snapshot, channel };
        const std::string_view args[]{ record.protobufBytes, result.success() ? "1" : "0", nodeId };
        static const ruvia::redis_script script{ kSaveLogResultScript };
        const auto saved = co_await ruvia::redis(c).eval_script(script, keys, args);
        if (saved.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("persist edge log result", saved);
        }
    }

    template <typename Result>
    static ruvia::task<void> saveNodeResult(ruvia::upgraded_context& c, std::string key, const Result& result) {
        if (result.request_id().size() != 16) {
            co_return;
        }
        NodeResultRecord record;
        if (!result.SerializeToString(&record.protobufBytes)) {
            throw std::runtime_error("cannot serialize node control result");
        }
        const std::string_view keys[]{ key };
        const std::string_view args[]{ record.protobufBytes };
        static const ruvia::redis_script script{ kSaveNodeResultScript };
        const auto saved = co_await ruvia::redis(c).eval_script(script, keys, args);
        if (saved.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("persist edge control result", saved);
        }
    }

    template <typename Context>
    static ruvia::task<std::int64_t> databaseTimeMilliseconds(Context& context) {
        auto clock = db(context).template repository<persistence::EdgeNodeEntity>().query_builder();
        clock.from_nothing().select(epochMilliseconds(ruvia::pg_expr::clock_timestamp()), "now_ms");
        const auto milliseconds = co_await clock.template get_scalar<std::int64_t>();
        if (!milliseconds) {
            throw std::runtime_error("PostgreSQL clock sample is unavailable");
        }
        co_return *milliseconds;
    }

    template <typename Context>
    static ruvia::task<std::optional<std::int64_t>> claimCommand(
        Context& context,
        std::string_view operationId,
        std::string_view nodeId
    ) {
        using Attempt = service::command::persistence::CommandAttemptEntity;
        using Operation = service::command::persistence::CommandOperationEntity;
        const auto deadlineMs = epochMilliseconds(Attempt::column<"deadline">("a").to_expr());
        auto claimBuilder = db(context).template repository<Attempt>().update_builder("a");
        ruvia::pg_write_query_builder(claimBuilder.set(Attempt::column<"sent_at">().set_now())).template update_from<Operation>("o").builder().and_where(Attempt::column<"operation_id">("a").to_expr() == ruvia::db_expr::value(operationId).cast(ruvia::db_data_type::uuid)).and_where(Operation::column<"id">("o") == Attempt::column<"operation_id">("a")).and_where(Attempt::column<"node_id">("a").to_expr() == ruvia::db_expr::value(nodeId)).and_where(Attempt::column<"sent_at">("a").is_null()).and_where(Attempt::column<"deadline">("a").to_expr() > ruvia::db_expr::now()).and_where(Operation::column<"status">("o").in({ "DISPATCHING", "AWAITING_RESULT" })).returning({ { "deadline_ms", deadlineMs } });
        // get_scalars rejects a NULL deadline after sent_at commits. Only a
        // missing row means no claim; the sweep resolves a bad claim to UNKNOWN.
        const auto claimed = co_await claimBuilder.template get_scalars<std::int64_t>();
        if (claimed.empty()) {
            co_return std::nullopt;
        }
        co_return claimed.front();
    }

    static void applyCommandDeadline(pb::CommandRequest& request, std::optional<std::int64_t> deadlineMs) {
        if (request.has_start_before_ms()) {
            throw std::invalid_argument("command start deadline must come from its persisted attempt");
        }
        if (!deadlineMs) {
            throw std::invalid_argument("negotiated command start deadline is unavailable");
        }
        request.set_start_before_ms(*deadlineMs);
    }

    template <typename Context>
    static ruvia::task<std::optional<FirmwareSource>> loadFirmwareSource(
        Context& context,
        std::string_view requestId,
        std::string_view nodeId
    ) {
        using Firmware = service::edge::persistence::EdgeFirmwareEntity;
        using Task = service::edge::persistence::EdgeTaskEntity;
        using ruvia::db_data_type;
        using ruvia::db_expr;
        auto firmwareBuilder = db(context).template repository<Task>().query_builder("task");
        firmwareBuilder.select({ Firmware::column<"storage_path">("firmware").select(), Firmware::column<"size_bytes">("firmware").select() })
            .template join<Firmware>(ruvia::db_join_type::inner, "firmware", Firmware::column<"id">("firmware").to_expr().cast(db_data_type::text) == ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "firmware_id"))
            .and_where(Task::column<"id">("task").to_expr() == db_expr::value(requestId).cast(db_data_type::uuid))
            .and_where(Task::column<"node_id">("task").to_expr() == db_expr::value(nodeId).cast(db_data_type::uuid))
            .and_where(Task::column<"task_type">("task") == "firmware");
        auto row = co_await firmwareBuilder.template get_first<Firmware>();
        if (!row || row->template get<"storage_path">().empty() || row->template get<"size_bytes">() <= 0) {
            co_return std::nullopt;
        }
        FirmwareSource source;
        source.sizeBytes = static_cast<std::uint64_t>(row->template get<"size_bytes">());
        source.storagePath = std::move(*row).template take<"storage_path">();
        co_return source;
    }

    // Reads one bounded chunk of a stored firmware image for the node WebSocket.
    static FirmwareChunk readFirmwareChunk(const std::filesystem::path& path, std::uint64_t expectedSize, std::uint64_t offset) {
        FirmwareChunk result;
        std::error_code error;
        const auto actualSize = std::filesystem::file_size(path, error);
        if (error || actualSize != expectedSize) {
            result.error = "firmware storage size mismatch";
            return result;
        }
        if (offset >= expectedSize) {
            result.error = "firmware chunk offset is outside the image";
            return result;
        }
        const auto remaining = expectedSize - offset;
        const auto size = static_cast<std::size_t>(
            std::min<std::uint64_t>(remaining, kFirmwareChunkSize)
        );
        std::ifstream input(path, std::ios::binary);
        if (!input) {
            result.error = "firmware storage cannot be opened";
            return result;
        }
        input.seekg(static_cast<std::streamoff>(offset));
        result.data.resize(size);
        input.read(result.data.data(), static_cast<std::streamsize>(size));
        if (input.gcount() != static_cast<std::streamsize>(size)) {
            result.data.clear();
            result.error = "firmware storage read failed";
            return result;
        }
        result.eof = offset + size == expectedSize;
        return result;
    }

    // Cleanup only touches files this service names: <uuid>.bin directly inside
    // the firmware directory. Both paths must already be absolute and normalized.
    static bool managedFirmwareFile(const std::filesystem::path& path, const std::filesystem::path& directory) {
        return path.parent_path() == directory && path.extension() == ".bin" &&
            ruvia::uuid::try_parse(path.stem().string());
    }

    // Records older than the retention with no firmware task that is still running
    // or finished within the retention. Columns: id::text, storage_path.
    template <typename Database>
    static auto expiredFirmwareQuery(Database&& database) {
        using Firmware = service::edge::persistence::EdgeFirmwareEntity;
        using Task = service::edge::persistence::EdgeTaskEntity;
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
        using Firmware = service::edge::persistence::EdgeFirmwareEntity;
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
        using Firmware = service::edge::persistence::EdgeFirmwareEntity;
        using Task = service::edge::persistence::EdgeTaskEntity;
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
            const auto rows = co_await expiredFirmwareQuery(transaction).template get_many<persistence::EdgeFirmwareEntity>();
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
            using Firmware = persistence::EdgeFirmwareEntity;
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
    static bool projectedPayload(const pb::Envelope& input) {
        switch (input.payload_case()) {
            case pb::Envelope::kHeartbeat:
            case pb::Envelope::kCapabilityReport:
            case pb::Envelope::kNetworkConfigResult:
            case pb::Envelope::kVpnConfigResult:
            case pb::Envelope::kFirmwareUpdateResult:
            case pb::Envelope::kModemControlResult:
            case pb::Envelope::kPlatformConfigResult:
            case pb::Envelope::kConfigApplied:
            case pb::Envelope::kConfigRejected:
            case pb::Envelope::kTelemetryBatch:
            case pb::Envelope::kCommandResult:
            case pb::Envelope::kDeviceStatusReport:
            case pb::Envelope::kDtuStatus:
            case pb::Envelope::kExternalIoStatus:
                return true;
            default:
                return false;
        }
    }

    static constexpr std::string_view kRetentionInterval{ "1 hour" };

    template <typename PgTransaction, typename Transaction>
    static ruvia::task<bool> claimFirmwareCleanup(Transaction& transaction) {
        if (co_await PgTransaction(transaction).try_advisory_lock(service::message::lock::kFirmwareStorageClass, service::message::lock::kFirmwareStorageObject)) {
            co_return true;
        }
        co_await transaction.rollback();
        co_return false;
    }

    static ruvia::db_expr epochMilliseconds(const ruvia::db_expr& timestamp) {
        const auto seconds = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, timestamp);
        const auto milliseconds = seconds * ruvia::db_expr::value(std::int64_t{ 1000 });
        return ruvia::db_expr::call("floor", { milliseconds }).cast(ruvia::db_data_type::big_int);
    }

    // Stored paths are resolved like the upload path that wrote them; an
    // unresolvable value is treated as unowned and never deleted.
    static std::filesystem::path storedFirmwarePath(const std::string& value) {
        std::error_code error;
        auto path = std::filesystem::absolute(std::filesystem::path(value), error);
        if (error) {
            return {};
        }
        return path.lexically_normal();
    }

    static bool firmwareDirectoryExists(const std::filesystem::path& directory) {
        std::error_code error;
        if (std::filesystem::exists(directory, error)) {
            return true;
        }
        if (error) {
            throw std::filesystem::filesystem_error("inspect firmware directory", directory, error);
        }
        return false;
    }
};

} // namespace service::edge::gateway
