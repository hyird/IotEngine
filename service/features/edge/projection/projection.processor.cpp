#include "service/features/edge/projection/projection.processor.h"

#include <algorithm>
#include <exception>
#include <map>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>

#include <ruvia/decimal_text.h>

#include "service/common/edge/edge.message.h"
#include "service/common/live/live.port.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/edge/acquisition/acquisition.processor.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/metadata/metadata.processor.h"
#include "service/features/edge/node_snapshot/node_snapshot.processor.h"
#include "service/features/edge/projection/projection.entity.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/edge/stream.protocol.h"
#include "service/features/edge/task_result/task_result.processor.h"
#include "service/features/observability/observability.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/consumer_notifications.h"
#include "service/infra/redis/startup_barrier.h"
#include "service/infra/worker/wake.h"
#include "service/utils/number.h"

namespace service::edge::projection {
namespace {

constexpr auto kLeaseTtl = std::chrono::milliseconds(15000);

ruvia::task<bool> leaseScript(const ruvia::redis_executor& redis, const ruvia::redis_script& script, std::string_view key, std::string_view token, std::string_view operation) {
    static const auto ttl = std::to_string(kLeaseTtl.count());
    std::string stream(service::edge::projector_stream::kStreamPrefix);
    stream.append(key.substr(service::edge::projector_stream::kLeasePrefix.size()));
    const std::string_view keys[]{ key, service::edge::projector_stream::kRecoveryDeadlines };
    const std::string_view arguments[]{ token, ttl, stream };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError(operation, reply);
    }
    co_return reply.integer() == 1;
}

// Owner (instance, Worker index) encoded in a projector Stream name.
std::optional<std::pair<std::string, std::size_t>> ownerFromStream(std::string_view streamName) {
    if (!streamName.starts_with(service::edge::projector_stream::kStreamPrefix)) {
        return std::nullopt;
    }
    const auto suffix = streamName.substr(service::edge::projector_stream::kStreamPrefix.size());
    const auto separator = suffix.rfind(':');
    if (separator == std::string_view::npos || separator == 0 || separator + 1 >= suffix.size()) {
        return std::nullopt;
    }
    const auto instance = suffix.substr(0, separator);
    if (instance.find(':') != std::string_view::npos) {
        return std::nullopt;
    }
    const auto index = ruvia::parse_integer<std::size_t>(suffix.substr(separator + 1));
    if (!index) {
        return std::nullopt;
    }
    return std::pair{ std::string(instance), *index };
}

std::string recoveryToken(std::size_t workerIndex, std::string_view instance, const std::pair<std::string, std::size_t>& owner) {
    return std::string(instance) + ":recovery:" + std::to_string(workerIndex) + ":" +
        owner.first + ":" + std::to_string(owner.second);
}

// Makes `catalog` cover `deviceIds` of the node: in-memory first, then the
// shared Redis snapshot, then the database (which refreshes Redis).
ruvia::task<void> ensureMetadata(ruvia::web_worker_context& context, metadata::Catalog& catalog, std::string_view nodeId, std::span<const std::string> deviceIds) {
    const auto containsAll = [deviceIds](const metadata::NodeSnapshot& snapshot) {
        return std::all_of(deviceIds.begin(), deviceIds.end(), [&snapshot](const std::string& id) {
            return snapshot.contains(id);
        });
    };
    const auto existingNode = catalog.find(std::string(nodeId));
    if (existingNode != catalog.end() && containsAll(existingNode->second)) {
        co_return;
    }
    auto snapshot = co_await metadata::loadNode(ruvia::redis(context), nodeId);
    if (!snapshot || !containsAll(*snapshot)) {
        snapshot = co_await metadata::loadNodeFromDatabase(ruvia::db(context), nodeId);
        co_await metadata::storeNode(ruvia::redis(context), nodeId, *snapshot);
    }
    catalog[std::string(nodeId)] = std::move(*snapshot);
}

} // namespace

ruvia::task<void> ProjectorStreams::withNotifications(ruvia::web_worker_context& context, std::span<const std::string> streams, ruvia::stop_token stop, std::function<ruvia::task<void>(infra::WakeLatch&)> consume) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    return infra::withConsumerNotifications(ruvia::redis(context), identity.channels, context.worker(), context.worker_state<std::shared_ptr<common::LivePort>>(), streams, kIngressGroup, stop, std::move(consume));
}

ProjectorStreamOwner ProjectorStreams::current(std::size_t workerIndex, std::string_view instance) {
    return { service::edge::projector_stream::stream(workerIndex, instance),
             service::edge::projector_stream::leaseKey(workerIndex, instance),
             service::edge::projector_stream::ownerToken(workerIndex, instance) };
}

ruvia::task<bool> ProjectorStreams::claimLease(const ruvia::redis_executor& redis, std::string_view key, std::string_view token) {
    static const ruvia::redis_script script{ kClaimLeaseScript };
    return leaseScript(redis, script, key, token, "claim edge projector lease");
}

ruvia::task<bool> ProjectorStreams::renewLease(const ruvia::redis_executor& redis, std::string_view key, std::string_view token) {
    static const ruvia::redis_script script{ kRenewLeaseScript };
    return leaseScript(redis, script, key, token, "renew edge projector lease");
}

ruvia::task<bool> ProjectorStreams::leaseOwned(const ruvia::redis_executor& redis, std::string_view key, std::string_view token) {
    const auto owner = co_await redis.get(key);
    co_return owner && *owner == token;
}

ruvia::task<bool> ProjectorStreams::releaseLease(const ruvia::redis_executor& redis, std::string_view key, std::string_view token) {
    static const ruvia::redis_script script{ kReleaseLeaseScript };
    const std::string_view keys[]{ key };
    const std::string_view arguments[]{ token };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("release edge projector lease", reply);
    }
    co_return reply.integer() == 1;
}

ruvia::task<void> ProjectorStreams::registerStream(const ruvia::redis_executor& redis, std::string_view streamName) {
    (void)co_await redis.sadd(service::edge::projector_stream::kStreamRegistry, streamName);
}

// Drops registry members whose Stream no longer exists.
ruvia::task<void> ProjectorStreams::cleanupRegistry(const ruvia::redis_executor& redis) {
    constexpr auto registry = service::edge::projector_stream::kStreamRegistry;
    const auto streams = co_await redis.smembers(registry);
    for (const auto& streamName : streams) {
        const auto owner = ownerFromStream(streamName);
        if (!owner) {
            throw std::runtime_error("invalid registered edge projector stream");
        }
        const auto lease = service::edge::projector_stream::leaseKey(owner->second, owner->first);
        const std::string_view keys[]{ registry, streamName, lease, service::edge::projector_stream::kRecoveryDeadlines };
        static const ruvia::redis_script script{ kSeedRecoveryDeadlineScript };
        const auto removed = co_await redis.eval_script(script, keys);
        if (removed.kind() != ruvia::redis_value::kind_type::integer) {
            service::infra::redis::throwReplyError("clean edge projector registry", removed);
        }
    }
}

// Streams of expired owners whose recovery lease this Worker now holds.
ruvia::task<std::vector<ProjectorStreamOwner>> ProjectorStreams::discoverDeadStreams(const ruvia::redis_executor& redis, std::string_view currentStream, std::size_t workerIndex, std::string_view instance) {
    std::map<std::string, ProjectorStreamOwner, std::less<>> dead;
    const std::string_view keys[]{ service::edge::projector_stream::kRecoveryDeadlines };
    static const ruvia::redis_script script{ kDueRecoveryStreamsScript };
    const auto due = co_await redis.eval_script(script, keys);
    if (due.kind() != ruvia::redis_value::kind_type::array) {
        service::infra::redis::throwReplyError("find due edge projector recovery", due);
    }
    for (const auto& entry : due.array()) {
        if (!entry.is_string()) {
            throw std::runtime_error("invalid edge projector recovery deadline");
        }
        const std::string candidate(entry.string());
        if (candidate == currentStream) {
            continue;
        }
        const auto owner = ownerFromStream(candidate);
        if (!owner) {
            continue;
        }
        const auto lease = service::edge::projector_stream::leaseKey(owner->second, owner->first);
        const auto token = recoveryToken(workerIndex, instance, *owner);
        const auto current = co_await redis.get(lease);
        if (current) {
            // A non-expired owner or another recovery Worker still owns this
            // Stream; neither case is safe to steal. Seeing our own recovery
            // token is not enough either: the lease may expire before the
            // first read, so it must be renewed (token-checked) first.
            if (*current != token ||
                !co_await renewLease(redis, lease, token)) {
                continue;
            }
        } else if (!co_await claimLease(redis, lease, token)) {
            continue;
        }
        dead.emplace(candidate, ProjectorStreamOwner{ candidate, lease, token });
    }
    std::vector<ProjectorStreamOwner> result;
    result.reserve(dead.size());
    for (auto& [streamName, owner] : dead) {
        result.push_back(std::move(owner));
    }
    co_return result;
}

ruvia::task<bool> ProjectorStreams::eraseDeadStream(const ruvia::redis_executor& redis, const ProjectorStreamOwner& deadStream) {
    const std::string_view keys[]{ deadStream.lease, deadStream.stream, service::edge::projector_stream::kStreamRegistry, service::edge::projector_stream::kRecoveryDeadlines };
    const std::string_view arguments[]{ deadStream.token };
    static const ruvia::redis_script script{ kEraseDeadStreamScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("erase dead edge projector stream", reply);
    }
    co_return reply.integer() == 1;
}

ruvia::task<bool> ProjectorStreams::acknowledgeFenced(const ruvia::redis_executor& redis, const service::message::RedisChannelScope& scope, const ProjectorStreamOwner& owner, const std::vector<service::message::StreamMessage>& messages) {
    if (messages.empty()) {
        co_return true;
    }
    const auto deadline = service::message::consumer::deadlineKey(owner.stream, kIngressGroup);
    const auto channel = service::message::consumer::deadlineChannel(scope, owner.stream, kIngressGroup);
    const std::string_view keys[]{ owner.lease, owner.stream, deadline, channel };
    std::vector<std::string_view> arguments;
    arguments.reserve(messages.size() + 2);
    arguments.push_back(owner.token);
    arguments.push_back(kIngressGroup);
    for (const auto& message : messages) {
        arguments.push_back(message.id);
    }
    static const ruvia::redis_script script{ kAcknowledgeFencedScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("fenced edge projector acknowledgement", reply);
    }
    co_return reply.integer() == 1;
}

ruvia::task<std::chrono::milliseconds> ProjectorStreams::nextRecoveryDelay(const ruvia::redis_executor& redis) {
    const std::string_view keys[]{ service::edge::projector_stream::kRecoveryDeadlines };
    static const ruvia::redis_script script{ kNextRecoveryDeadlineScript };
    const auto reply = co_await redis.eval_script(script, keys);
    if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() <= 0) {
        throw std::runtime_error("edge projector recovery deadline missing");
    }
    co_return std::chrono::milliseconds(reply.integer());
}

ruvia::task<void> EdgeProjector::initialize(ruvia::web_worker_context& context) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    co_await service::infra::initializeOncePerInstance(
        context,
        identity.channels,
        "iot:v3:edge:projector:startup:" + identity.instanceId,
        [](ruvia::web_worker_context& owner) -> ruvia::task<void> {
            co_await ProjectorStreams::cleanupRegistry(ruvia::redis(owner));
            co_await NodeSnapshotProjection::hydrateAuth(owner);
            (void)co_await metadata::hydrate(owner);
        }
    );
}

void EdgeProjector::failWorker(ruvia::web_worker_context& context, observability::RuntimeDiagnostics& diagnostics) {
    try {
        diagnostics.setComponentStatus("edge-projector", observability::ComponentState::Failed, "worker lease lost");
    } catch (const std::exception& error) {
        LOG_ERROR << "edge projector status update failed: " << error.what();
    } catch (...) {
        LOG_ERROR << "edge projector status update failed: unknown error";
    }
    context.worker_state<SessionDispatcher>().failSessions("worker lease lost");
}

// Projects one ingress entry. Telemetry, completed uploads and raw-acquisition
// calculations are collected in `batch` and applied once per Stream batch.
ruvia::task<void> EdgeProjector::project(ruvia::web_worker_context& context, ProjectionState& state, std::string_view wire, std::string_view receivedAtText, ProjectionBatch& batch) {
    auto& catalog = state.catalog;
    pb::Envelope envelope;
    if (!protocol::decode(wire, envelope)) {
        co_return;
    }
    const auto receivedAt = service::utils::parseInt64(
        receivedAtText.empty() ? std::nullopt
                               : std::optional<std::string_view>(receivedAtText)
    );
    const auto receivedAtMs = receivedAt.value_or(service::message::utcNowMilliseconds());
    if (envelope.payload_case() == pb::Envelope::kHello) {
        co_await NodeSnapshotProjection::saveHello(context, envelope.hello(), receivedAtMs);
        co_return;
    }
    if (envelope.node_id().size() != 16) {
        co_return;
    }
    const auto nodeId = service::common::uuidText(envelope.node_id());
    // Only replaceable snapshots belong to the current connection. Historical
    // telemetry and command results must survive reconnects and stream adoption.
    if (envelope.has_heartbeat() || envelope.has_capability_report()) {
        const auto lease = co_await ruvia::redis(context).get(service::message::edge::sessionKey(nodeId));
        if (lease) {
            const auto session = session_state::parse(*lease);
            if (!session || session->epoch != envelope.session_epoch()) {
                co_return;
            }
        }
    }
    if (!catalog.contains(nodeId) && (envelope.has_telemetry_batch() || envelope.has_command_result())) {
        if (auto snapshot = co_await metadata::loadNode(ruvia::redis(context), nodeId)) {
            catalog[nodeId] = std::move(*snapshot);
        }
    }
    switch (envelope.payload_case()) {
        case pb::Envelope::kHeartbeat:
            co_await NodeSnapshotProjection::saveHeartbeat(context, nodeId, envelope.heartbeat(), receivedAtMs);
            break;
        case pb::Envelope::kDtuStatus:
            co_await NodeSnapshotProjection::saveDtuStatus(context, nodeId, envelope.dtu_status());
            break;
        case pb::Envelope::kCapabilityReport:
            co_await NodeSnapshotProjection::saveCapabilities(context, nodeId, envelope, receivedAtMs);
            break;
        case pb::Envelope::kExternalIoStatus:
            co_await NodeSnapshotProjection::saveIoState(context, nodeId, envelope.session_epoch(), envelope.sequence(), envelope.external_io_status());
            break;
        case pb::Envelope::kNetworkConfigResult:
            co_await TaskResultProjection::saveNetworkResult(context, nodeId, envelope.network_config_result());
            break;
        case pb::Envelope::kVpnConfigResult:
            co_await TaskResultProjection::saveVpnResult(context, nodeId, envelope.vpn_config_result());
            break;
        case pb::Envelope::kFirmwareUpdateResult:
            co_await TaskResultProjection::saveFirmwareResult(context, nodeId, envelope.firmware_update_result());
            break;
        case pb::Envelope::kModemControlResult:
            co_await TaskResultProjection::saveModemResult(context, nodeId, envelope.modem_control_result());
            break;
        case pb::Envelope::kPlatformConfigResult:
            co_await TaskResultProjection::savePlatformResult(context, nodeId, envelope.platform_config_result());
            break;
        case pb::Envelope::kConfigApplied:
            co_await TaskResultProjection::saveConfigApplied(context, nodeId, envelope.config_applied());
            break;
        case pb::Envelope::kConfigRejected:
            co_await TaskResultProjection::saveConfigRejected(context, nodeId, envelope.config_rejected());
            break;
        case pb::Envelope::kTelemetryBatch: {
            for (const auto& record : envelope.telemetry_batch().records()) {
                if (record.configuration_sha256().empty() && record.has_device_status() &&
                    record.device_status().device_id() == record.device_id()) {
                    pb::DeviceStatusReport report;
                    *report.add_devices() = record.device_status();
                    co_await NodeSnapshotProjection::saveDeviceStatus(context, nodeId, report);
                }
            }
            std::vector<std::string> deviceIds;
            for (const auto& record : envelope.telemetry_batch().records()) {
                if (record.device_id().size() == 16) {
                    deviceIds.push_back(service::common::uuidText(record.device_id()));
                }
            }
            co_await ensureMetadata(context, catalog, nodeId, deviceIds);
            co_await TelemetryProjection::project(context, state, nodeId, receivedAtMs, *envelope.mutable_telemetry_batch(), batch);
            break;
        }
        case pb::Envelope::kCommandResult:
            if (!envelope.command_result().node_io_channel().empty()) {
                co_await TaskResultProjection::saveIoResult(context, nodeId, envelope.command_result());
                break;
            }
            if (envelope.command_result().device_id().size() == 16) {
                const std::string deviceIds[]{ service::common::uuidText(envelope.command_result().device_id()) };
                co_await ensureMetadata(context, catalog, nodeId, deviceIds);
            }
            co_await TaskResultProjection::saveCommandResult(context, catalog, nodeId, receivedAtMs, envelope.command_result(), envelope.message_id(), batch.telemetry);
            break;
        case pb::Envelope::kDeviceStatusReport:
            co_await NodeSnapshotProjection::saveDeviceStatus(context, nodeId, envelope.device_status_report());
            break;
        default:
            break;
    }
}

// Applies a metadata change event: the publisher has already stored the
// node's Redis snapshot, so the database is read only when that hash is absent.
ruvia::task<void> EdgeProjector::refreshMetadata(ruvia::web_worker_context& context, ProjectionState& state, std::string_view nodeId) {
    state.acquisitionConfigurations.erase(std::string(nodeId));
    auto snapshot = co_await metadata::loadNode(ruvia::redis(context), nodeId);
    if (!snapshot) {
        snapshot = co_await metadata::loadNodeFromDatabase(ruvia::db(context), nodeId);
        co_await metadata::storeNode(ruvia::redis(context), nodeId, *snapshot);
    }
    state.catalog[std::string(nodeId)] = std::move(*snapshot);
}

} // namespace service::edge::projection
