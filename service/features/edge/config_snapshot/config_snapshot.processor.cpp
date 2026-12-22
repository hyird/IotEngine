#include "service/features/edge/config_snapshot/config_snapshot.processor.h"

#include <array>
#include <set>
#include <span>
#include <type_traits>
#include <utility>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/database/expression.h"
#include "service/common/edge/edge.message.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/http/http.h"
#include "service/common/messaging/envelope.h"
#include "service/common/worker/identity.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/derived/derived.protocol.h"
#include "service/features/edge/config_snapshot/config_snapshot.protocol.h"
#include "service/features/edge/config_snapshot/revision.processor.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/metadata/metadata.processor.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/live/live.processor.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"

namespace service::edge {

namespace {
using Outbox = service::system::entities::OutboxEventEntity;
} // namespace

bool config::detail::needsConfigurationReplay(std::uint64_t desiredRevision, std::uint64_t activeRevision, std::string_view state, std::string_view message) {
    if (desiredRevision == 0 || desiredRevision <= activeRevision) {
        return false;
    }
    if (state != "rejected") {
        return true;
    }
    std::string_view protocol;
    if (message.starts_with(kMissingProtocolCode)) {
        protocol = message.substr(kMissingProtocolCode.size());
    } else if (message.starts_with(kMissingProtocolMessage)) {
        protocol = message.substr(kMissingProtocolMessage.size());
    } else {
        return false;
    }
    return protocol == "MC" || protocol == "FINS" || protocol == "DLT645" || protocol == "ExternalIO";
}

ruvia::db_predicate config::detail::capabilityEnabled() {
    return booleanText(ruvia::pg_expr::json_get_text(service::edge_node::entities::EdgeNodeEntity::column<"capability">().to_expr(), "deviceConfig")).is_true();
}

ruvia::task<std::string> ConfigSnapshotPublisher::stageSnapshot(ruvia::db_transaction& transaction, service::common::UuidV7State& ids, std::string_view nodeId, std::string_view actorId, bool manual) {
    if (nodeId.empty()) {
        co_return std::string{};
    }
    if (!ruvia::uuid::try_parse(nodeId)) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    if (!ruvia::uuid::try_parse(actorId)) {
        service::common::fail(10002, "invalid edge snapshot actor", 400);
    }
    SnapshotRequest request;
    request.set<"actorId">(actorId).set<"manual">(manual);
    co_return co_await insertRequest(transaction, ids, nodeId, request);
}

template <typename Context>
ruvia::task<std::uint64_t> ConfigSnapshotPublisher::queueSnapshot(Context& c, std::string_view eventId) {
    Delivery delivery;
    co_await service::configuration::lockAcquisition(c, [&c, eventId, &delivery](ruvia::db_transaction& fence) {
        return prepare(c, fence, eventId, delivery);
    });
    if (!delivery.published) {
        co_await deliver(c, eventId, delivery);
    }
    if (delivery.errorCode != 0) {
        // Permanent build rejections are persisted outcomes, not transport
        // failures. The outbox owner can acknowledge them; HTTP still sees 409.
        if constexpr (std::is_same_v<Context, ruvia::web_worker_context>) {
            if (delivery.claimed) {
                co_return 0;
            }
        }
        if (delivery.errorCode == 17011) {
            service::common::fail(17011, "边缘节点未批准或不支持设备配置", 409);
        }
        service::common::fail(17012, "节点配置无法下发，请查看配置状态中的原因", 409);
    }
    co_return delivery.revision;
}

ruvia::task<void> ConfigSnapshotPublisher::stageReportRecovery(ruvia::web_worker_context& c, ruvia::db_transaction& fence, std::string_view nodeId, Recovery& recovery) {
    const auto desired = co_await config::detail::requeueDesiredQuery(fence, nodeId).get_first<persistence::DesiredConfiguration>();
    if (desired && needsRecovery(*desired, desired->get<"active_revision">())) {
        co_await stageRecovery(c, fence, nodeId, *desired, recovery);
    }
}

template <typename Context>
ruvia::task<void> ConfigSnapshotPublisher::finishRecovery(Context& c, const Recovery& recovery, bool changed) {
    if (changed || recovery.delivery.revision != 0) {
        co_await service::live::notifyOutboxIfWorker(c);
    }
    if (!recovery.eventId.empty()) {
        co_await deliver(c, recovery.eventId, recovery.delivery);
    }
}

ruvia::task<void> ConfigSnapshotPublisher::requeueIfStale(ruvia::upgraded_context& c, std::string_view nodeId, std::uint64_t reportedRevision) {
    // Current heartbeats need only the read, not an acquisition fence.
    const auto desired = co_await config::detail::requeueDesiredQuery(db(c), nodeId, reportedRevision).get_first<persistence::DesiredConfiguration>();
    if (!desired || !needsRecovery(*desired, reportedRevision)) {
        co_return;
    }
    Recovery recovery;
    co_await service::configuration::lockAcquisition(c, [&c, nodeId, &desired, &recovery](ruvia::db_transaction& fence) {
        return stageRecovery(c, fence, nodeId, *desired, recovery);
    });
    co_await finishRecovery(c, recovery, false);
}

bool ConfigSnapshotPublisher::needsRecovery(const persistence::DesiredConfiguration& desired, std::uint64_t activeRevision) {
    const auto revision = desired.get<"desired_revision">();
    if (desired.get<"stale_snapshot">()) {
        return activeRevision <= revision;
    }
    const auto& state = desired.get<"state">();
    return !(state == "rejected" && desired.get<"has_snapshot">()) &&
        config::detail::needsConfigurationReplay(revision, activeRevision, state, desired.get<"message">());
}

template <typename Context>
ruvia::task<void> ConfigSnapshotPublisher::stageRecovery(Context& c, ruvia::db_transaction& fence, std::string_view nodeId, const persistence::DesiredConfiguration& desired, Recovery& recovery) {
    auto& delivery = recovery.delivery;
    delivery.nodeId = nodeId;
    const auto revision = desired.get<"desired_revision">();
    if (desired.get<"has_snapshot">() && !desired.get<"stale_snapshot">()) {
        const auto updated = co_await config::detail::requeuePendingQuery(fence, nodeId, revision, desired.get<"state">(), desired.get<"message">()).execute();
        if (updated.affected_rows() == 0) {
            co_return;
        }
        delivery.revision = revision;
        delivery.snapshot = co_await loadSnapshotByRevision(fence, nodeId, revision);
        // Never upsert content on replay: only receipt state and the
        // delivery generation belong to this attempt.
        using Revision = persistence::EdgeConfigRevisionEntity;
        auto pending = fence.repository<Revision>().update_builder();
        pending.set(Revision::column<"status">().set("pending"))
            .set(Revision::column<"message">().set(""))
            .set(Revision::column<"completed_at">().set_null())
            .set(Revision::column<"delivery_generation">().increment(1))
            .where(Revision::column<"node_id">() == nodeId)
            .and_where(Revision::column<"revision">() == static_cast<std::int64_t>(revision))
            .returning({ Revision::column<"delivery_generation">().select() });
        delivery.generation = (co_await pending.get_scalar<std::int64_t>()).value();
    } else {
        // Legacy nodes can have a desired version without recoverable
        // frames. Build from today's rows only under a fresh version.
        const auto next = co_await config::detail::queueSnapshotQuery(fence, nodeId, revision).get_scalar<std::uint64_t>();
        if (!next) {
            co_return;
        }
        delivery.revision = *next;
        co_await buildAndStore(c, fence, delivery, std::nullopt);
        if (!delivery.snapshot) {
            co_return;
        }
    }
    SnapshotRequest request;
    bindRevision(request, delivery);
    recovery.eventId = co_await insertRequest(fence, c.template worker_state<service::common::UuidV7State>(), nodeId, request);
}

ruvia::task<std::string> ConfigSnapshotPublisher::insertRequest(ruvia::db_transaction& transaction, service::common::UuidV7State& ids, std::string_view nodeId, const SnapshotRequest& request) {
    using ruvia::db_data_type;
    using ruvia::db_expr;
    auto eventId = service::infra::nextUuidV7(ids);
    const auto payload = ruvia::to_json(request);
    // Give the synchronous path first delivery. The stored deadline also
    // covers a crash before that caller gets as far as acquiring the event.
    const std::array<ruvia::pg_named_argument, 1> delay{ { { "secs", db_expr::value(1) } } };
    const std::array<std::string_view, 8> columns{
        Outbox::column_name<"id">(),
        Outbox::column_name<"event_type">(),
        Outbox::column_name<"aggregate_type">(),
        Outbox::column_name<"aggregate_id">(),
        Outbox::column_name<"action">(),
        Outbox::column_name<"schema_version">(),
        Outbox::column_name<"payload">(),
        Outbox::column_name<"available_at">()
    };
    ruvia::db_values_builder values(columns);
    values.row({ db_expr::value(eventId).cast(db_data_type::uuid), db_expr::value(service::common::kEdgeSnapshotEvent), db_expr::value("edge_node"), db_expr::value(nodeId), db_expr::value("sync"), db_expr::value(1), db_expr::value(payload).cast(db_data_type::jsonb), ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, delay) });
    auto insert = transaction.repository<Outbox>().insert_builder();
    insert.insert_from(columns, values.query());
    (void)co_await insert.execute();
    co_return eventId;
}

void ConfigSnapshotPublisher::bindRevision(SnapshotRequest& request, const Delivery& delivery) {
    if (delivery.revision != 0) {
        request.set<"revision">(delivery.revision);
    }
    if (delivery.errorCode != 0) {
        request.set<"errorCode">(delivery.errorCode);
    } else if (delivery.snapshot) {
        request.set<"generation">(delivery.generation);
    }
}

template <typename Context>
ruvia::task<void> ConfigSnapshotPublisher::buildAndStore(Context& c, ruvia::db_transaction& fence, Delivery& delivery, std::optional<std::string_view> actorId) {
    delivery.snapshot = co_await buildSnapshot(c, fence, delivery.nodeId, delivery.revision);
    if (!delivery.snapshot) {
        delivery.errorCode = 17012;
        co_return;
    }
    const auto& snapshot = *delivery.snapshot;
    // Empty configurations share a digest across versions and therefore
    // live on the revision, not in the digest-keyed acquisition history.
    auto document = ConfigSnapshotCodec::snapshotDocument(snapshot);
    if (!snapshot.items.empty()) {
        using Entity = persistence::EdgeAcquisitionSnapshotEntity;
        Entity row;
        row.set<"node_id">(delivery.nodeId).set<"revision">(static_cast<std::int64_t>(delivery.revision)).set<"digest">(snapshot.digest);
        row.set<"payload">(std::move(document));
        (void)co_await fence.repository<Entity>().insert(row);
    }
    using Revision = persistence::EdgeConfigRevisionEntity;
    Revision row;
    row.set<"node_id">(delivery.nodeId).set<"revision">(static_cast<std::int64_t>(delivery.revision)).set<"sha256">(snapshot.digest).set<"item_count">(static_cast<std::int32_t>(snapshot.itemCount));
    if (actorId) {
        row.set<"created_by">(*actorId);
    }
    if (snapshot.items.empty()) {
        row.set<"empty_snapshot">(std::move(document));
    }
    (void)co_await fence.repository<Revision>().insert(row);
}

template <typename Context>
ruvia::task<void> ConfigSnapshotPublisher::prepare(Context& c, ruvia::db_transaction& fence, std::string_view eventId, Delivery& delivery) {
    // The synchronous caller and the outbox claimant may race. Lock the
    // event before reading the revision, then serialize writers per node.
    ruvia::db_find_options options;
    options.where_ = Outbox::column<"id">() == eventId && Outbox::column<"event_type">() == service::common::kEdgeSnapshotEvent &&
        Outbox::column<"aggregate_type">() == "edge_node" && Outbox::column<"schema_version">() == 1;
    options.lock_ = ruvia::db_lock_options{ .mode_ = ruvia::db_row_lock::update };
    const std::optional<Outbox> event = co_await fence.repository<Outbox>().find_first(options);
    if (!event || !event->is_null<"dead_lettered_at">()) {
        throw std::runtime_error("edge snapshot event unavailable");
    }
    auto request = std::move(ruvia::parse_json<SnapshotRequest>(event->get<"payload">())).value();
    delivery.nodeId = event->get<"aggregate_id">();
    delivery.revision = request.get<"revision">().value_or(0);
    delivery.generation = request.get<"generation">().value_or(0);
    delivery.claimed = !event->is_null<"claim_id">();
    delivery.published = !event->is_null<"published_at">();
    delivery.errorCode = request.get<"errorCode">().value_or(0);
    if (delivery.published || delivery.errorCode != 0 || request.get<"covered">().value_or(false)) {
        co_return;
    }
    using Node = service::edge_node::entities::EdgeNodeEntity;
    auto lock = fence.repository<Node>().query_builder();
    lock.select({ Node::column<"id">().select() }).where(Node::column<"id">() == delivery.nodeId).lock({ .mode_ = ruvia::db_row_lock::update });
    (void)co_await lock.get_scalar<std::string>();
    const std::optional<persistence::DesiredConfiguration> desired = co_await config::detail::requeueDesiredQuery(fence, delivery.nodeId).template get_first<persistence::DesiredConfiguration>();
    if (delivery.revision != 0) {
        // Never regenerate a snapshot from newer business rows on retry.
        if (!desired || desired->get<"desired_revision">() != delivery.revision ||
            desired->get<"active_revision">() >= delivery.revision || desired->get<"state">() == "rejected") {
            co_return;
        }
        if (!desired->is_null<"delivery_generation">() && desired->get<"delivery_generation">() > delivery.generation) {
            co_return;
        }
        const auto& empty = request.get<"emptySnapshot">();
        delivery.snapshot = co_await loadSnapshotByRevision(fence, delivery.nodeId, delivery.revision, empty ? empty->view() : std::string_view{});
        co_return;
    }

    const auto& actor = request.get<"actorId">();
    if (!actor || !ruvia::uuid::try_parse(actor->view())) {
        throw std::invalid_argument("invalid edge snapshot actor");
    }
    if (!desired) {
        delivery.errorCode = 17011;
    } else if (!request.get<"manual">().value_or(false) && desired->get<"has_snapshot">() && !desired->get<"stale_snapshot">()) {
        // Another writer or heartbeat already covered this acquisition epoch.
        delivery.revision = desired->get<"desired_revision">();
        request.set<"covered">(true);
    } else {
        const auto next = co_await config::detail::queueSnapshotQuery(fence, delivery.nodeId, std::nullopt).template get_scalar<std::uint64_t>();
        if (!next) {
            throw std::runtime_error("locked edge snapshot target unavailable");
        }
        delivery.revision = *next;
        co_await buildAndStore(c, fence, delivery, actor->view());
    }
    bindRevision(request, delivery);
    const auto payload = ruvia::to_json(request);
    auto update = fence.repository<Outbox>().update_builder();
    update.set(Outbox::column<"payload">().set(ruvia::db_expr::value(payload).cast(ruvia::db_data_type::jsonb)))
        .where(Outbox::column<"id">() == eventId);
    if ((co_await update.execute()).affected_rows() != 1) {
        throw std::runtime_error("edge snapshot event lost");
    }
}

template <typename Context>
ruvia::task<void> ConfigSnapshotPublisher::deliver(Context& c, std::string_view eventId, const Delivery& delivery) {
    if (delivery.snapshot) {
        co_await replaceQueue(c, eventId, delivery);
        co_await metadata::publishNode(db(c), redis(c), c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, delivery.nodeId);
    }
    // Claimed events are acknowledged exclusively by their lease owner.
    if (!delivery.claimed) {
        auto ack = db(c).template repository<Outbox>().update_builder();
        ack.set(Outbox::column<"published_at">().set_now())
            .set(Outbox::column<"attempts">().increment(1))
            .set(Outbox::column<"last_error">().set_null())
            .where(Outbox::column<"id">() == eventId)
            .and_where(Outbox::column<"claim_id">().is_null())
            .and_where(Outbox::column<"published_at">().is_null())
            .and_where(Outbox::column<"dead_lettered_at">().is_null());
        (void)co_await ack.execute();
    }
}

ruvia::task<ConfigSnapshotPublisher::Snapshot> ConfigSnapshotPublisher::loadSnapshotByRevision(ruvia::db_transaction& fence, std::string_view nodeId, std::uint64_t revision, std::string_view legacyEmpty) {
    using Revision = persistence::EdgeConfigRevisionEntity;
    using Entity = persistence::EdgeAcquisitionSnapshotEntity;
    using ruvia::db_expr;
    auto payload = db_expr::coalesce({ Revision::column<"empty_snapshot">("revision").to_expr(), Entity::column<"payload">("snapshot").to_expr() });
    if (!legacyEmpty.empty()) {
        // Even the sole surviving copy from a legacy event must match
        // the revision's stored digest before it can reach the queue.
        payload = db_expr::coalesce({ payload, db_expr::value(legacyEmpty).cast(ruvia::db_data_type::jsonb) });
    }
    auto query = fence.repository<Revision>().query_builder("revision");
    query.select({ Revision::column<"sha256">("revision").as("digest"), { "payload", payload } })
        .join<Entity>(ruvia::db_join_type::left, "snapshot", (Entity::column<"node_id">("snapshot") == Revision::column<"node_id">("revision")) && (Entity::column<"revision">("snapshot") == Revision::column<"revision">("revision")))
        .where(Revision::column<"node_id">("revision") == nodeId)
        .and_where(Revision::column<"revision">("revision") == static_cast<std::int64_t>(revision));
    const auto row = co_await query.get_first<Entity>();
    if (!row) {
        throw std::runtime_error("missing persisted edge snapshot");
    }
    co_return ConfigSnapshotCodec::decodeSnapshot(nodeId, revision, row->get<"digest">(), row->get<"payload">());
}

template <typename Context>
ruvia::task<std::optional<ConfigSnapshotPublisher::Snapshot>> ConfigSnapshotPublisher::buildSnapshot(Context& c, ruvia::db_transaction& fence, std::string_view nodeId, std::uint64_t revision) {
    const auto epoch = co_await service::configuration::acquisitionEpoch(fence, nodeId);
    std::map<std::string, service::configuration::DerivedConfiguration> calculations;
    std::vector<pb::ConfigItem> items;
    std::optional<std::string> unsupported;
    try {
        items = co_await loadItems(fence, nodeId, &calculations);
    } catch (const ConfigSnapshotCodec::DerivedFunctionsUnsupported& error) {
        unsupported = error.what();
    }
    if (unsupported) {
        (void)co_await config::detail::rejectBuildQuery(fence, *unsupported, nodeId, revision).execute();
        co_return std::nullopt;
    }
    std::set<std::string> requiredProtocols;
    for (const auto& item : items) {
        if (!item.has_device()) {
            continue;
        }
        switch (item.device().protocol()) {
            case pb::PROTOCOL_MC:
                requiredProtocols.emplace("MC");
                break;
            case pb::PROTOCOL_FINS:
                requiredProtocols.emplace("FINS");
                break;
            case pb::PROTOCOL_DLT645:
                requiredProtocols.emplace("DLT645");
                break;
            case pb::PROTOCOL_EXTERNAL_IO:
                requiredProtocols.emplace("ExternalIO");
                break;
            default:
                break;
        }
    }
    if (!requiredProtocols.empty()) {
        auto capabilityBuilder = fence.repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
        capabilityBuilder.select({ { "protocols", ruvia::pg_expr::json_get(service::edge_node::entities::EdgeNodeEntity::column<"capability">().to_expr(), "protocols").cast(ruvia::db_data_type::text) } })
            .where(service::edge_node::entities::EdgeNodeEntity::column<"id">().to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid));
        const auto protocols = co_await capabilityBuilder.template get_scalar<std::string>();
        std::set<std::string, std::less<>> declared;
        if (protocols) {
            if (const auto parsed = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(*protocols); parsed.has_value()) {
                for (const auto& entry : parsed.value()) {
                    declared.emplace(entry.view());
                }
            }
        }
        for (const auto& name : requiredProtocols) {
            if (!declared.contains(name)) {
                (void)co_await config::detail::rejectBuildQuery(fence, std::string(config::detail::kMissingProtocolMessage) + name, nodeId, revision).execute();
                co_return std::nullopt;
            }
        }
    }
    if (items.size() > 512) {
        (void)co_await config::detail::rejectBuildQuery(fence, "配置条目超过 nanopb v1 的 512 条上限", nodeId, revision).execute();
        co_return std::nullopt;
    }

    ruvia::sha256 itemDigests;
    for (std::size_t index = 0; index < items.size(); ++index) {
        auto& item = items[index];
        item.set_revision(revision);
        item.set_index(static_cast<std::uint32_t>(index));
        std::string canonical;
        if (!ConfigSnapshotCodec::encodeItem(item, canonical)) {
            throw std::runtime_error("cannot encode edge config item");
        }
        const auto digest = ConfigSnapshotCodec::itemDigest(canonical);
        item.set_sha256(ruvia::as_chars(digest));
        itemDigests.update(digest);
    }
    const auto snapshotDigest = itemDigests.finish();
    Snapshot snapshot;
    snapshot.revision = revision;
    snapshot.epoch = epoch;
    snapshot.digest = ruvia::encode_lower_hex(snapshotDigest);
    snapshot.itemCount = items.size();
    snapshot.calculations = std::move(calculations);
    snapshot.wires.reserve(items.size() + 2);

    auto begin = service::edge::protocol::outbound(service::infra::nextUuidV7(c.template worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), c.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
    auto* configBegin = begin.mutable_config_begin();
    configBegin->set_revision(revision);
    configBegin->set_item_count(static_cast<std::uint32_t>(items.size()));
    configBegin->set_sha256(ruvia::as_chars(snapshotDigest));
    ConfigSnapshotCodec::appendWire(snapshot.wires, begin);
    for (const auto& item : items) {
        auto envelope = service::edge::protocol::outbound(service::infra::nextUuidV7(c.template worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), c.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
        *envelope.mutable_config_item() = item;
        ConfigSnapshotCodec::appendWire(snapshot.wires, envelope);
    }
    auto commit = service::edge::protocol::outbound(service::infra::nextUuidV7(c.template worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), c.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
    auto* configCommit = commit.mutable_config_commit();
    configCommit->set_revision(revision);
    configCommit->set_sha256(ruvia::as_chars(snapshotDigest));
    ConfigSnapshotCodec::appendWire(snapshot.wires, commit);
    snapshot.items = std::move(items);
    co_return snapshot;
}

template <typename Context>
ruvia::task<void> ConfigSnapshotPublisher::replaceQueue(Context& c, std::string_view eventId, const Delivery& delivery) {
    const auto& nodeId = delivery.nodeId;
    const auto& wires = delivery.snapshot->wires;
    const std::string key = service::message::edge::configKey(nodeId);
    const std::string revisionKey = service::message::edge::configRevisionKey(nodeId);
    const std::string deliveryKey = service::message::edge::configDeliveryKey(nodeId);
    const auto generationKey = service::message::edge::configGenerationKey(nodeId);
    const std::array<std::string_view, 4> keys{ key, revisionKey, deliveryKey, generationKey };
    const auto revisionText = std::to_string(delivery.revision);
    const auto generation = std::to_string(delivery.generation);
    std::vector<std::string_view> values;
    values.reserve(wires.size() + 3);
    values.push_back(revisionText);
    values.push_back(eventId);
    values.push_back(generation);
    for (const auto& wire : wires) {
        values.push_back(wire);
    }
    static const ruvia::redis_script script{ persistence::kReplaceQueueScript };
    const auto reply = co_await redis(c).eval_script(script, keys, values);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("replace edge configuration queue", reply);
    }
    if (reply.integer() > 0) {
        co_await dispatch::notifyNode(redis(c), c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, nodeId);
    }
}

template <typename Database>
ruvia::task<std::optional<AcquisitionSnapshot>> ConfigSnapshotPublisher::loadSnapshotByDigest(Database& database, std::string_view nodeId, std::string_view digest) {
    using Entity = persistence::EdgeAcquisitionSnapshotEntity;
    ruvia::db_find_options options;
    options.where_ = (Entity::column<"node_id">() == nodeId) && (Entity::column<"digest">() == digest);
    const auto row = co_await database.template repository<Entity>().find_first(options);
    if (!row) {
        co_return std::nullopt;
    }
    const auto revision = row->template get<"revision">();
    if (revision <= 0) {
        throw std::runtime_error("invalid edge acquisition snapshot revision");
    }
    co_return ConfigSnapshotCodec::decodeSnapshot(nodeId, static_cast<std::uint64_t>(revision), digest, row->template get<"payload">());
}

template <typename Database>
ruvia::task<std::vector<pb::ConfigItem>>
ConfigSnapshotPublisher::loadItems(Database& database, std::string_view nodeId, std::map<std::string, service::configuration::DerivedConfiguration>* calculations) {
    std::vector<pb::ConfigItem> items;
    using Node = service::edge_node::entities::EdgeNodeEntity;
    auto capabilityBuilder = database.template repository<Node>().query_builder();
    capabilityBuilder.select({ Node::column<"capability">().select() }).where(Node::column<"id">().to_expr() == service::common::database::uuid(nodeId));
    const auto supported = co_await capabilityBuilder.template get_scalar<std::string>();
    const auto parsedCapability = ruvia::json_value::parse(supported ? std::string_view(*supported) : std::string_view("{}"));
    if (!parsedCapability.has_value()) {
        throw std::runtime_error("invalid edge capability");
    }
    const auto& capabilityJson = parsedCapability.value();
    const auto dtuSupported = capabilityJson.template get<bool>("dtu").take_value();
    const unsigned derivedFunctionLevel = supported ? service::derived::derivedFunctionLevel(capabilityJson) : 0U;
    const bool derivedOutputTypes = capabilityJson.template get<bool>("derivedOutputTypes").take_value().value_or(false);
    const auto externalIo = capabilityJson.template get<ruvia::json_value>("externalIo").take_value();
    const auto externalIoSupportedValue = externalIo ? externalIo->template get<bool>("supported").take_value() : std::nullopt;
    const bool externalIoSupported = externalIoSupportedValue.value_or(false);
    using Dtu = service::edge_node::entities::EdgeDtuEntity;
    auto dtuBuilder = database.template repository<Dtu>().query_builder();
    dtuBuilder.select({ Dtu::column<"wire_hex">().select() })
        .where(Dtu::column<"node_id">().to_expr() == service::common::database::uuid(nodeId))
        .order_by(Dtu::column<"channel_id">().asc());
    const auto channels = co_await dtuBuilder.template get_scalars<std::string>();
    if (!channels.empty() && !dtuSupported.value_or(false)) {
        throw std::runtime_error("边缘固件尚未声明支持 DTU 透传，不能下发透传配置");
    }
    for (std::string_view encoded : channels) {
        // 历史 DTU 记录只消费完整字节，末尾孤立的半字节不参与解码。
        encoded.remove_suffix(encoded.size() % 2);
        std::string wire(encoded.size() / 2, '\0');
        if (!ruvia::decode_hex(encoded, ruvia::as_mutable_bytes(std::span(wire)))) {
            throw std::runtime_error("invalid DTU configuration encoding");
        }
        pb::ConfigItem item;
        item.set_kind(pb::CONFIG_ITEM_DTU);
        if (!item.mutable_dtu()->ParseFromString(wire)) {
            throw std::runtime_error("invalid DTU configuration");
        }
        items.push_back(std::move(item));
    }
    using Link = service::link::entities::LinkEntity;
    using Model = service::device::entities::DeviceModelEntity;
    auto selection = service::configuration::deviceModelsQuery(database);
    selection.and_where(Link::column<"execution">("l") == "edge")
        .and_where(Link::column<"edge_node_id">("l").to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid))
        .and_where(Link::column<"deleted_at">("l").is_null())
        .and_where(Model::column<"deleted_at">("p").is_null());
    const auto devices = co_await service::configuration::loadDeviceModels(database, selection);
    if (calculations) {
        for (const auto& model : devices) {
            (*calculations)[model.device.id] = externalIoSupported ? model.calculation : service::configuration::DerivedConfiguration{ model.device.calculationConfig, {} };
        }
    }
    ConfigSnapshotCodec::appendConfiguredDevices(items, devices, derivedFunctionLevel, externalIoSupported, derivedOutputTypes);

    co_return items;
}

template ruvia::task<std::uint64_t> ConfigSnapshotPublisher::queueSnapshot(ruvia::context&, std::string_view);
template ruvia::task<std::uint64_t> ConfigSnapshotPublisher::queueSnapshot(ruvia::web_worker_context&, std::string_view);
template ruvia::task<void> ConfigSnapshotPublisher::finishRecovery(ruvia::web_worker_context&, const ConfigSnapshotPublisher::Recovery&, bool);
template ruvia::task<std::optional<AcquisitionSnapshot>> ConfigSnapshotPublisher::loadSnapshotByDigest(ruvia::db_executor&, std::string_view, std::string_view);
template ruvia::task<std::vector<pb::ConfigItem>> ConfigSnapshotPublisher::loadItems(ruvia::db_executor&, std::string_view, std::map<std::string, service::configuration::DerivedConfiguration>*);
template ruvia::task<std::optional<AcquisitionSnapshot>> ConfigSnapshotPublisher::loadSnapshotByDigest(ruvia::db_transaction&, std::string_view, std::string_view);
template ruvia::task<std::vector<pb::ConfigItem>> ConfigSnapshotPublisher::loadItems(ruvia::db_transaction&, std::string_view, std::map<std::string, service::configuration::DerivedConfiguration>*);

common::EdgeSnapshotPort snapshotPort() {
    return common::EdgeSnapshotPort{
        .stageSnapshot = &ConfigSnapshotPublisher::stageSnapshot,
        .queueSnapshot = &ConfigSnapshotPublisher::queueSnapshot<ruvia::context>,
        .queueSnapshotFromWorker = &ConfigSnapshotPublisher::queueSnapshot<ruvia::web_worker_context>,
    };
}

} // namespace service::edge
