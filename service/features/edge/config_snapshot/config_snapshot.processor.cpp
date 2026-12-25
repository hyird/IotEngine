#include "service/features/edge/config_snapshot/config_snapshot.processor.h"

#include <array>
#include <exception>
#include <type_traits>
#include <utility>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/edge/edge.message.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/messaging/envelope.h"
#include "service/entities/device.entity.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/link.entity.h"
#include "service/entities/outbox.entity.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/edge/config_snapshot/config_snapshot.protocol.h"
#include "service/features/edge/config_snapshot/revision.processor.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/node_snapshot/node_snapshot.entity.h"
#include "service/features/edge/session/session.processor.h"
#include "service/infra/database/commit.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::edge {

namespace {
using Outbox = service::entities::OutboxEventEntity;
using Revision = service::entities::EdgeConfigRevisionEntity;

// 同一节点的生成者先锁节点行。快照早于上一个已提交生成者时加锁会报序列化冲突并重试，
// 因此版本号较大的快照内容不会更旧。
ruvia::db_transaction_options snapshotTransaction() {
    return { .isolation_ = ruvia::db_transaction_isolation::repeatable_read, .max_retries_ = 8 };
}
} // namespace

config::detail::Recovery config::detail::planRecovery(const persistence::DesiredConfiguration& desired, const NodeConfiguration& current) {
    const auto revision = desired.get<"desired_revision">();
    const auto active = desired.get<"active_revision">();
    if (revision == 0 || active > revision) {
        return Recovery::None;
    }
    if (desired.is_null<"content_sha256">()) {
        return active < revision && current.rejection.empty() ? Recovery::Rebuild : Recovery::None;
    }
    if (desired.get<"content_sha256">() != current.content) {
        return Recovery::Rebuild;
    }
    return active < revision && desired.get<"state">() != "rejected" ? Recovery::Redeliver : Recovery::None;
}

ruvia::db_predicate config::detail::capabilityEnabled() {
    return booleanText(ruvia::pg_expr::json_get_text(service::entities::EdgeNodeEntity::column<"capability">().to_expr(), "deviceConfig")).is_true();
}

ruvia::db_expr config::detail::withConfig(const ruvia::db_expr& status, const ruvia::db_expr& fields) {
    const auto config = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(status, "config"), ruvia::db_expr::value(ruvia::json_object{}.take_string()).cast(ruvia::db_data_type::jsonb) });
    return ruvia::pg_expr::jsonb_set(status, { "config" }, ruvia::pg_expr::json_concat(config, fields));
}

ruvia::task<common::Result<std::string>> ConfigSnapshotPublisher::stageSnapshot(ruvia::db_statement_runner database, service::common::UuidV7State& ids, std::string_view nodeId, std::string_view actorId, bool manual) {
    if (nodeId.empty()) {
        co_return std::string{};
    }
    if (!ruvia::uuid::try_parse(nodeId)) {
        co_return service::common::err(17001, "边缘节点不存在", 404);
    }
    if (!ruvia::uuid::try_parse(actorId)) {
        co_return service::common::err(10002, "invalid edge snapshot actor", 400);
    }
    SnapshotRequest request;
    request.set<"actorId">(actorId).set<"manual">(manual);
    co_return co_await insertRequest(std::move(database), ids, nodeId, request);
}

template <typename Context>
ruvia::task<common::Result<std::uint64_t>> ConfigSnapshotPublisher::queueSnapshot(Context& c, std::string_view eventId) {
    Delivery delivery;
    co_await infra::database::commitAndNotify(
        infra::database::onRow<Outbox>(c, eventId),
        [&c, eventId, &delivery](ruvia::db_transaction& transaction) {
            return prepare(c, transaction, eventId, delivery);
        },
        [&] {
            if (delivery.revisionChanged) {
                common::changed(c, message::live::topic::kEdge, delivery.nodeId);
            }
        },
        snapshotTransaction()
    );
    if (!delivery.published) {
        co_await deliver(c, eventId, delivery);
    }
    if (delivery.errorCode != 0) {
        // Permanent build rejections are persisted outcomes, not transport
        // failures. The outbox owner can acknowledge them; HTTP still sees 409.
        if constexpr (std::is_same_v<Context, ruvia::web_worker_context>) {
            if (delivery.claimed) {
                co_return std::uint64_t{ 0 };
            }
        }
        if (delivery.errorCode == 17011) {
            co_return service::common::err(17011, "边缘节点未批准或不支持设备配置", 409);
        }
        co_return service::common::err(17012, "节点配置无法下发，请查看配置状态中的原因", 409);
    }
    co_return delivery.revision;
}

ruvia::task<bool> ConfigSnapshotPublisher::recover(ruvia::upgraded_context& c, std::string_view nodeId, std::uint64_t epoch, const NodeConfiguration& current) {
    using config::detail::Recovery;
    const auto desired = co_await config::detail::desiredQuery(db(c), nodeId).get_first<persistence::DesiredConfiguration>();
    if (!desired || config::detail::planRecovery(*desired, current) == Recovery::None) {
        co_return false;
    }
    Delivery delivery;
    std::string eventId;
    co_await infra::database::commitAndNotify(
        infra::database::onRow<service::entities::EdgeNodeEntity>(c, nodeId),
        [&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            delivery = {};
            delivery.nodeId = nodeId;
            eventId.clear();
            eventId = co_await prepareRecovery(c, transaction, delivery, epoch);
        },
        [&] {
            if (delivery.revisionChanged) {
                common::changed(c, message::live::topic::kEdge, delivery.nodeId);
            }
            if (!eventId.empty()) {
                common::outboxReady(c);
            }
        },
        snapshotTransaction()
    );
    if (!eventId.empty()) {
        co_await deliver(c, eventId, delivery);
    }
    co_return true;
}

ruvia::task<std::string> ConfigSnapshotPublisher::prepareRecovery(ruvia::upgraded_context& c, ruvia::db_transaction& transaction, Delivery& delivery, std::uint64_t epoch) {
    using config::detail::Recovery;
    co_await lockNode(transaction, delivery.nodeId);
    auto query = config::detail::desiredQuery(transaction, delivery.nodeId);
    query.and_where(persistence::helloEpoch(epoch, "node"));
    const auto desired = co_await query.get_first<persistence::DesiredConfiguration>();
    if (!desired) {
        co_return std::string{};
    }
    auto configuration = co_await loadConfiguration(transaction, delivery.nodeId, desired->get<"capability">());
    const auto plan = config::detail::planRecovery(*desired, configuration);
    if (plan == Recovery::None) {
        co_return std::string{};
    }
    if (plan == Recovery::Redeliver) {
        delivery.revision = desired->get<"desired_revision">();
        (void)co_await config::detail::configStateQuery(transaction, delivery.nodeId, "pending", {}).execute();
        // Never upsert content on replay: only receipt state and the
        // delivery generation belong to this attempt.
        auto pending = transaction.repository<Revision>().update_builder();
        pending.set(Revision::column<"status">().set("pending"))
            .set(Revision::column<"message">().set(""))
            .set(Revision::column<"completed_at">().set_null())
            .set(Revision::column<"delivery_generation">().increment(1))
            .where(Revision::column<"node_id">() == std::string_view(delivery.nodeId))
            .and_where(Revision::column<"revision">() == static_cast<std::int64_t>(delivery.revision))
            .returning({ Revision::column<"delivery_generation">().select() });
        delivery.generation = (co_await pending.get_scalar<std::int64_t>()).value();
        delivery.revisionChanged = true;
        delivery.snapshot = co_await loadSnapshotByRevision(transaction, delivery.nodeId, delivery.revision);
    } else {
        co_await createRevision(c, transaction, delivery, std::move(configuration), std::nullopt);
        if (!delivery.snapshot) {
            co_return std::string{};
        }
    }
    SnapshotRequest request;
    bindRevision(request, delivery);
    auto eventId = co_await insertRequest(ruvia::db_statement_runner(transaction), c.worker_state<service::common::UuidV7State>(), delivery.nodeId, request);
    if (!eventId) {
        co_return std::string{};
    }
    co_return std::move(*eventId);
}

ruvia::task<common::Result<std::string>> ConfigSnapshotPublisher::insertRequest(ruvia::db_statement_runner database, service::common::UuidV7State& ids, std::string_view nodeId, const SnapshotRequest& request) {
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
    ruvia::db_query source;
    source.select({ db_expr::value(eventId).cast(db_data_type::uuid), db_expr::value(service::common::kEdgeSnapshotEvent), db_expr::value("edge_node"), db_expr::value(nodeId), db_expr::value("sync"), db_expr::value(1), db_expr::value(payload).cast(db_data_type::jsonb), ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, delay) });
    if (request.get<"manual">().value_or(false)) {
        // 手动请求只有这一条 INSERT。用节点行作为提交回包丢失时的复查屏障。
        using Node = service::entities::EdgeNodeEntity;
        source.from(Node::table_name()).where(Node::column<"id">() == nodeId).lock({ .mode_ = ruvia::db_row_lock::share });
    }
    ruvia::db_query insert;
    insert.insert_into(Outbox::table_name(), columns).insert_from(std::move(source));
    if (!(co_await database.execute(insert)).affected_rows()) {
        co_return service::common::err(17001, "边缘节点不存在", 404);
    }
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

ruvia::task<void> ConfigSnapshotPublisher::lockNode(ruvia::db_transaction& transaction, std::string_view nodeId) {
    using Node = service::entities::EdgeNodeEntity;
    auto lock = transaction.repository<Node>().query_builder();
    lock.select({ Node::column<"id">().select() }).where(Node::column<"id">() == nodeId).lock({ .mode_ = ruvia::db_row_lock::update });
    (void)co_await lock.get_scalar<std::string>();
}

template <typename Context>
ruvia::task<void> ConfigSnapshotPublisher::createRevision(Context& c, ruvia::db_transaction& transaction, Delivery& delivery, NodeConfiguration configuration, std::optional<std::string_view> actorId) {
    delivery.revision = (co_await config::detail::nextRevisionQuery(transaction, delivery.nodeId).template get_scalar<std::uint64_t>()).value();
    delivery.revisionChanged = true;
    if (!configuration.rejection.empty()) {
        (void)co_await config::detail::configStateQuery(transaction, delivery.nodeId, "rejected", configuration.rejection).execute();
        delivery.errorCode = 17012;
        co_return;
    }
    delivery.snapshot = buildSnapshot(c, delivery.nodeId, delivery.revision, std::move(configuration));
    const auto& snapshot = *delivery.snapshot;
    Revision row;
    row.set<"node_id">(delivery.nodeId)
        .set<"revision">(static_cast<std::int64_t>(delivery.revision))
        .set<"sha256">(snapshot.digest)
        .set<"content_sha256">(snapshot.configuration.content)
        .set<"item_count">(static_cast<std::int32_t>(snapshot.configuration.items.size()))
        .set<"payload">(ConfigSnapshotCodec::snapshotDocument(snapshot));
    if (actorId) {
        row.set<"created_by">(*actorId);
    }
    (void)co_await transaction.repository<Revision>().insert(row);
}

template <typename Context>
ruvia::task<void> ConfigSnapshotPublisher::prepare(Context& c, ruvia::db_transaction& transaction, std::string_view eventId, Delivery& delivery) {
    delivery = {};
    // The synchronous caller and the outbox claimant may race. Lock the
    // event before reading the revision, then serialize writers per node.
    ruvia::db_find_options options;
    options.where_ = Outbox::column<"id">() == eventId && Outbox::column<"event_type">() == service::common::kEdgeSnapshotEvent &&
        Outbox::column<"aggregate_type">() == "edge_node" && Outbox::column<"schema_version">() == 1;
    options.lock_ = ruvia::db_lock_options{ .mode_ = ruvia::db_row_lock::update };
    const std::optional<Outbox> event = co_await transaction.repository<Outbox>().find_first(options);
    if (!event || !event->is_null<"dead_lettered_at">()) {
        throw std::runtime_error("edge snapshot event unavailable");
    }
    auto request = std::move(ruvia::parse_json<SnapshotRequest>(event->get<"payload">())).value();
    delivery.nodeId = event->get<"aggregate_id">();
    delivery.revision = request.get<"revision">().value_or(0);
    delivery.claimed = !event->is_null<"claim_id">();
    delivery.published = !event->is_null<"published_at">();
    delivery.errorCode = request.get<"errorCode">().value_or(0);
    if (delivery.published || delivery.errorCode != 0 || request.get<"covered">().value_or(false)) {
        co_return;
    }
    co_await lockNode(transaction, delivery.nodeId);
    const std::optional<persistence::DesiredConfiguration> desired = co_await config::detail::desiredQuery(transaction, delivery.nodeId).template get_first<persistence::DesiredConfiguration>();
    if (delivery.revision != 0) {
        // Never regenerate a snapshot from newer business rows on retry.
        if (!desired || desired->get<"desired_revision">() != delivery.revision ||
            desired->get<"active_revision">() >= delivery.revision || desired->get<"state">() == "rejected") {
            co_return;
        }
        delivery.generation = request.get<"generation">().value();
        if (desired->is_null<"delivery_generation">() || desired->get<"delivery_generation">() < delivery.generation) {
            throw std::runtime_error("invalid edge snapshot generation");
        }
        if (desired->get<"delivery_generation">() > delivery.generation) {
            co_return;
        }
        delivery.snapshot = co_await loadSnapshotByRevision(transaction, delivery.nodeId, delivery.revision);
        co_return;
    }

    const auto& actor = request.get<"actorId">();
    if (!actor || !ruvia::uuid::try_parse(actor->view())) {
        throw std::invalid_argument("invalid edge snapshot actor");
    }
    if (!desired) {
        delivery.errorCode = 17011;
    } else {
        auto configuration = co_await loadConfiguration(transaction, delivery.nodeId, desired->get<"capability">());
        if (!request.get<"manual">().value_or(false) && !desired->is_null<"content_sha256">() && desired->get<"content_sha256">() == configuration.content) {
            // Another writer or heartbeat already covered this content.
            delivery.revision = desired->get<"desired_revision">();
            request.set<"covered">(true);
        } else {
            co_await createRevision(c, transaction, delivery, std::move(configuration), actor->view());
        }
    }
    bindRevision(request, delivery);
    const auto payload = ruvia::to_json(request);
    auto update = transaction.repository<Outbox>().update_builder();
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
        std::exception_ptr failure;
        bool published = false;
        try {
            published = (co_await ack.execute()).affected_rows() != 0;
        } catch (...) {
            failure = std::current_exception();
        }
        if (published || (failure && infra::database::commitUncertain(failure) && co_await infra::database::awaitSettlement(infra::database::onRow<Outbox>(c, eventId)))) {
            common::outboxPublished(c);
        }
        if (failure) {
            std::rethrow_exception(failure);
        }
    }
}

ruvia::task<AcquisitionSnapshot> ConfigSnapshotPublisher::loadSnapshotByRevision(ruvia::db_transaction& transaction, std::string_view nodeId, std::uint64_t revision) {
    auto query = transaction.repository<Revision>().query_builder();
    query.select({ Revision::column<"sha256">().select(), Revision::column<"content_sha256">().select(), Revision::column<"payload">().select() })
        .where(Revision::column<"node_id">() == nodeId)
        .and_where(Revision::column<"revision">() == static_cast<std::int64_t>(revision));
    const auto row = co_await query.get_first();
    if (!row) {
        throw std::runtime_error("missing persisted edge snapshot");
    }
    co_return ConfigSnapshotCodec::decodeSnapshot(nodeId, revision, row->get<"sha256">(), row->get<"content_sha256">(), row->get<"payload">());
}

template <typename Context>
AcquisitionSnapshot ConfigSnapshotPublisher::buildSnapshot(Context& c, std::string_view nodeId, std::uint64_t revision, NodeConfiguration configuration) {
    const auto& platformId = c.template worker_state<service::edge::config::PlatformIdentity>().id;
    auto& ids = c.template worker_state<service::common::UuidV7State>();
    const auto envelope = [&] {
        return service::edge::protocol::outbound(service::infra::nextUuidV7(ids), service::message::utcNowMilliseconds(), platformId, nodeId);
    };
    AcquisitionSnapshot snapshot;
    snapshot.revision = revision;
    snapshot.wires.reserve(configuration.items.size() + 2);
    snapshot.wires.emplace_back(); // 起始帧携带全部条目的摘要，最后填入。
    ruvia::sha256 itemDigests;
    std::string canonical;
    for (std::size_t index = 0; index < configuration.items.size(); ++index) {
        auto wire = envelope();
        auto& item = *wire.mutable_config_item();
        item = configuration.items[index];
        item.set_revision(revision);
        item.set_index(static_cast<std::uint32_t>(index));
        if (!ConfigSnapshotCodec::encodeItem(item, canonical)) {
            throw std::runtime_error("cannot encode edge config item");
        }
        const auto digest = ConfigSnapshotCodec::itemDigest(canonical);
        item.set_sha256(ruvia::as_chars(digest));
        itemDigests.update(digest);
        snapshot.wires.push_back(ConfigSnapshotCodec::encodeWire(wire));
    }
    const auto digest = itemDigests.finish();
    snapshot.digest = ruvia::encode_lower_hex(digest);
    auto begin = envelope();
    begin.mutable_config_begin()->set_revision(revision);
    begin.mutable_config_begin()->set_item_count(static_cast<std::uint32_t>(configuration.items.size()));
    begin.mutable_config_begin()->set_sha256(ruvia::as_chars(digest));
    snapshot.wires.front() = ConfigSnapshotCodec::encodeWire(begin);
    auto commit = envelope();
    commit.mutable_config_commit()->set_revision(revision);
    commit.mutable_config_commit()->set_sha256(ruvia::as_chars(digest));
    snapshot.wires.push_back(ConfigSnapshotCodec::encodeWire(commit));
    snapshot.configuration = std::move(configuration);
    return snapshot;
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
    const auto reply = co_await dispatch::writeQueue(c, nodeId, redis(c).eval_script(script, keys, values), Queue::Configuration);
    if (!reply.is_integer()) {
        service::infra::redis::throwReplyError("replace edge configuration queue", reply);
    }
}

ruvia::task<std::optional<AcquisitionSnapshot>> ConfigSnapshotPublisher::loadSnapshotByDigest(ruvia::db_executor database, std::string_view nodeId, std::string_view digest) {
    auto query = database.repository<Revision>().query_builder();
    query.select({ Revision::column<"revision">().select(), Revision::column<"content_sha256">().select(), Revision::column<"payload">().select() })
        .where(Revision::column<"node_id">() == nodeId)
        .and_where(Revision::column<"sha256">() == digest)
        .and_where(Revision::column<"item_count">() > 0);
    const auto row = co_await query.get_first();
    if (!row) {
        co_return std::nullopt;
    }
    co_return ConfigSnapshotCodec::decodeSnapshot(nodeId, static_cast<std::uint64_t>(row->get<"revision">()), digest, row->get<"content_sha256">(), row->get<"payload">());
}

ruvia::task<DecoderConfiguration> ConfigSnapshotPublisher::currentConfiguration(ruvia::upgraded_context& c, std::string_view nodeId, bool hasDecoder) {
    co_return co_await db(c).in_transaction(
        [nodeId, hasDecoder](ruvia::db_transaction& transaction) -> ruvia::task<DecoderConfiguration> {
            DecoderConfiguration result;
            const auto desired = co_await config::detail::desiredQuery(transaction, nodeId).get_first<persistence::DesiredConfiguration>();
            if (desired) {
                result.candidate = co_await loadConfiguration(transaction, nodeId, desired->get<"capability">());
                result.declined = desired->get<"state">() == "rejected" && desired->get<"active_revision">() != desired->get<"desired_revision">() &&
                    !desired->is_null<"content_sha256">() && desired->get<"content_sha256">() == result.candidate.content;
            } else {
                result.candidate.rejection = "边缘节点未批准或不支持设备配置";
            }
            if (!result.rejected() || (hasDecoder && !result.declined)) {
                co_return result;
            }

            // Hello 报告的实际版本优先（可能尚无回执）；仅在找不到时选最后确认过的版本。
            // 不能把排队中的版本或恰好先补传的历史摘要当作当前配置。
            using Node = service::entities::EdgeNodeEntity;
            const auto active = config::detail::lastActiveVersion(Node::column<"status">("n").to_expr());
            const auto matches = Revision::column<"revision">("r").to_expr() == active;
            auto query = transaction.repository<Revision>().query_builder("r");
            query.select({ Revision::column<"revision">("r").select(), Revision::column<"sha256">("r").select(), Revision::column<"content_sha256">("r").select(), Revision::column<"payload">("r").select() })
                .join<Node>(ruvia::db_join_type::inner, "n", Node::column<"id">("n") == Revision::column<"node_id">("r"))
                .where(Revision::column<"node_id">("r") == nodeId)
                .and_where(matches || Revision::column<"status">("r") == "applied")
                .order_by(ruvia::db_expr::case_when({ { matches, ruvia::db_expr::value(1) } }, ruvia::db_expr::value(0)), ruvia::order_direction::desc)
                .add_order_by(Revision::column<"revision">("r").desc())
                .limit(1);
            if (const auto row = co_await query.get_first()) {
                auto snapshot = ConfigSnapshotCodec::decodeSnapshot(nodeId, static_cast<std::uint64_t>(row->get<"revision">()), row->get<"sha256">(), row->get<"content_sha256">(), row->get<"payload">());
                result.applied = std::move(snapshot.configuration);
            }
            co_return result;
        },
        ruvia::db_transaction_options{ .isolation_ = ruvia::db_transaction_isolation::repeatable_read, .access_mode_ = ruvia::db_transaction_access_mode::read_only }
    );
}

ruvia::task<NodeConfiguration> ConfigSnapshotPublisher::loadConfiguration(ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view capability) {
    using Dtu = service::entities::EdgeDtuEntity;
    auto dtu = transaction.repository<Dtu>().query_builder();
    dtu.select({ Dtu::column<"wire_hex">().select() }).where(Dtu::column<"node_id">() == nodeId).order_by(Dtu::column<"channel_id">().asc());
    const auto channels = co_await dtu.get_scalars<std::string>();
    using Link = service::entities::LinkEntity;
    using Model = service::entities::DeviceModelEntity;
    auto selection = service::configuration::deviceModelsQuery(transaction);
    selection.and_where(Link::column<"execution">("l") == "edge")
        .and_where(Link::column<"edge_node_id">("l") == nodeId)
        .and_where(Link::column<"deleted_at">("l").is_null())
        .and_where(Model::column<"deleted_at">("p").is_null());
    std::string invalid;
    try {
        const auto devices = co_await service::configuration::loadDeviceModels(transaction, selection);
        co_return ConfigSnapshotCodec::configuration(capability, channels, devices);
    } catch (const std::invalid_argument& error) {
        // 已保存的模型无法解析：与固件不支持一样拒绝下发，不反复重试。
        invalid = error.what();
    }
    NodeConfiguration rejected;
    rejected.rejection = std::move(invalid);
    co_return rejected;
}

template ruvia::task<common::Result<std::uint64_t>> ConfigSnapshotPublisher::queueSnapshot(ruvia::context&, std::string_view);
template ruvia::task<common::Result<std::uint64_t>> ConfigSnapshotPublisher::queueSnapshot(ruvia::web_worker_context&, std::string_view);

common::EdgeSnapshotPort snapshotPort() {
    return common::EdgeSnapshotPort{
        .stageSnapshot = &ConfigSnapshotPublisher::stageSnapshot,
        .queueSnapshot = &ConfigSnapshotPublisher::queueSnapshot<ruvia::context>,
        .queueSnapshotFromWorker = &ConfigSnapshotPublisher::queueSnapshot<ruvia::web_worker_context>,
    };
}

} // namespace service::edge
