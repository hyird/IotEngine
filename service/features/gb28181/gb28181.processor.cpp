#include "service/features/gb28181/gb28181.processor.h"

#include <algorithm>
#include <tuple>

#include <ruvia/decimal_text.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/gb28181/gb28181.message.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/features/live/live.processor.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/streams.h"

namespace service::gb28181 {

ruvia::task<void> GbControlProcessor::cancelControlAtDeadline(
    const ruvia::worker_ref& worker,
    std::chrono::steady_clock::time_point deadline,
    ruvia::stop_source& expired,
    ruvia::stop_token stop
) {
    (void)co_await ruvia::sleep_until(worker, deadline, stop);
    if (!stop.stop_requested()) {
        expired.request_stop();
    }
}

ruvia::task<bool> GbProjector::configuredEnabled(const ruvia::redis_executor& redis) {
    const auto value = co_await redis.hget(service::message::gb28181::kStateKey, service::message::gb28181::kStateEnabledField);
    co_return value&& ConfigProjectionRecord::flag(std::string_view(*value));
}

ruvia::task<ConfigProjectionRecord> GbProjector::loadState(const ruvia::redis_executor& redis) {
    co_return ConfigProjectionRecord::decode(
        co_await service::infra::redis::hashEntries(redis, service::message::gb28181::kStateKey)
    );
}

ruvia::task<std::optional<std::chrono::milliseconds>>
GbProjector::expireDueOwners(ruvia::web_worker_context& context) {
    const auto claim = co_await claimDueOwners(ruvia::redis(context));
    for (const auto& owner : claim.owners) {
        const auto member = control_protocol::stream::parseOwnerDeadlineMember(owner.member);
        try {
            if (member && member->kind == control_protocol::stream::kDeviceDeadlineKind) {
                co_await releaseUnownedDevice(context, std::string(member->aggregateId));
            } else if (member) {
                if (const auto stream = projection_protocol::streamFromIdentity(member->aggregateId)) {
                    co_await releaseUnownedStream(context, *stream);
                }
            }
            co_await completeOwnerExpiry(ruvia::redis(context), owner);
        } catch (const std::exception& error) {
            // The claim keeps the member until its processing deadline, so
            // the next claimer retries this aggregate.
            LOG_WARN << "[GB28181][GbProjector] owner expiry failed, member="
                     << owner.member << ": " << error.what();
        }
    }
    if (!claim.next) {
        co_return std::nullopt;
    }
    co_return std::chrono::milliseconds(std::max<std::int64_t>(0, *claim.next - claim.now));
}

ruvia::task<void> GbProjector::seedOwnerDeadlines(ruvia::web_worker_context& context) {
    ruvia::redis_set_options options;
    options.condition_ = ruvia::redis_set_condition::if_absent;
    options.expiration_ = ruvia::redis_set_expiration::expires_after(std::chrono::hours(24));
    const auto seed = co_await ruvia::redis(context).set(
        control_protocol::stream::ownerDeadlineSeed(context.worker_state<std::optional<common::WorkerIdentity>>().value().instanceId),
        "1",
        std::move(options)
    );
    if (!seed.applied()) {
        co_return;
    }
    std::vector<std::string> arguments{ "ZADD", std::string(control_protocol::stream::kOwnerDeadlines), "NX" };

    auto deviceQueryBuilder = ruvia::db(context).template repository<service::gb28181::persistence::Gb28181DeviceEntity>().query_builder();
    deviceQueryBuilder.select({ service::gb28181::persistence::Gb28181DeviceEntity::column<"id">().select() }).where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181DeviceEntity::column_name<"online">()) == ruvia::db_expr::value(true)));
    for (const auto& id : co_await deviceQueryBuilder.template get_scalars<std::string>()) {
        if (!id.empty()) {
            arguments.emplace_back("0");
            arguments.push_back(control_protocol::stream::ownerDeadlineMember(control_protocol::stream::kDeviceDeadlineKind, id));
        }
    }

    auto streamQueryBuilder = ruvia::db(context).template repository<service::gb28181::persistence::Gb28181StreamEntity>().query_builder();
    streamQueryBuilder.select({ service::gb28181::persistence::Gb28181StreamEntity::column<"app">().select(), service::gb28181::persistence::Gb28181StreamEntity::column<"stream">().select(), service::gb28181::persistence::Gb28181StreamEntity::column<"schema">().select() }).where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"online">()) == ruvia::db_expr::value(true)));
    for (const auto& row : co_await streamQueryBuilder.get_many()) {
        const auto& app = row.template get<"app">();
        const auto& stream = row.template get<"stream">();
        const auto& schema = row.template get<"schema">();
        if (!app.empty() && !stream.empty() && !schema.empty()) {
            arguments.emplace_back("0");
            arguments.push_back(control_protocol::stream::ownerDeadlineMember(control_protocol::stream::kStreamDeadlineKind, media::StreamStatus::identity(app, stream, schema)));
        }
    }
    if (arguments.size() == 3) {
        co_return;
    }
    (void)co_await ruvia::redis(context).template command<std::int64_t>(std::vector<std::string_view>(arguments.begin(), arguments.end()));
}

ruvia::task<DueOwnerClaim> GbProjector::claimDueOwners(const ruvia::redis_executor& redis) {
    const auto limit = std::to_string(kOwnerExpiryBatch);
    const std::string_view keys[]{ control_protocol::stream::kOwnerDeadlines };
    const std::string_view arguments[]{ control_protocol::stream::kOwnerPrefix, limit, kOwnerExpiryProcessingMs };
    static const ruvia::redis_script script{ kClaimDueOwnersScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() < 2 || reply.array().size() % 2 != 0) {
        service::infra::redis::throwReplyError("claim GB28181 owner deadlines", reply);
    }
    const auto values = reply.array();
    for (const auto& value : values) {
        if (!value.is_string()) {
            service::infra::redis::throwReplyError("claim GB28181 owner deadlines", reply);
        }
    }
    DueOwnerClaim claim;
    const auto now = ruvia::parse_integer<std::int64_t>(values[0].string());
    if (!now) {
        throw std::runtime_error("invalid GB28181 owner deadline clock");
    }
    claim.now = *now;
    if (!values[1].string().empty()) {
        claim.next = ruvia::parse_integer<std::int64_t>(values[1].string());
        if (!claim.next) {
            throw std::runtime_error("invalid GB28181 owner deadline score");
        }
    }
    for (std::size_t index = 2; index + 1 < values.size(); index += 2) {
        claim.owners.push_back({ std::string(values[index].string()), std::string(values[index + 1].string()) });
    }
    co_return claim;
}

ruvia::task<void> GbProjector::completeOwnerExpiry(const ruvia::redis_executor& redis, const DueOwner& owner) {
    const std::string_view keys[]{ control_protocol::stream::kOwnerDeadlines };
    const std::string_view arguments[]{ owner.member, owner.score };
    static const ruvia::redis_script script{ kCompleteOwnerExpiryScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("complete GB28181 owner expiry", reply);
    }
}

ruvia::task<GbProjector::OwnerObservation> GbProjector::observeOwner(ruvia::web_worker_context& context, std::string_view identity, bool online, std::string_view token) {
    using Fence = persistence::OwnerFenceEntity;
    OwnerObservation observation{ service::infra::nextUuidV7(context.worker_state<common::UuidV7State>()) };
    co_await ruvia::db(context).in_transaction([identity, &observation](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(identity, service::message::lock::kGb28181OwnerSeed);
        Fence fence;
        fence.set<"identity">(identity).set<"ticket">(observation.ticket);
        (void)co_await transaction.repository<Fence>().upsert(fence, Fence::column_name<"identity">());
    });
    const auto owner = co_await ruvia::redis(context).get(control_protocol::stream::owner(identity));
    observation.matches = owner ? !token.empty() && *owner == token : !online;
    co_return observation;
}

ruvia::task<bool> GbProjector::consumeObservation(ruvia::db_transaction& transaction, std::string_view identity, const OwnerObservation& observation) {
    using Fence = persistence::OwnerFenceEntity;
    const auto result = co_await transaction.repository<Fence>().delete_by(Fence::column<"identity">() == identity && Fence::column<"ticket">() == std::string_view(observation.ticket));
    if (!result.affected_rows()) {
        throw std::runtime_error("GB28181 owner observation superseded");
    }
    co_return observation.matches;
}

ruvia::task<void> GbProjector::releaseUnownedDevice(ruvia::web_worker_context& context, std::string id) {
    const auto observed = co_await observeOwner(context, id);
    const bool released = co_await ruvia::db(context).in_transaction([&id, &observed](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        if (!co_await consumeObservation(transaction, id, observed)) {
            co_return false;
        }

        auto currentQueryBuilder = transaction.template repository<service::gb28181::persistence::Gb28181DeviceEntity>().query_builder();
        currentQueryBuilder.select({ service::gb28181::persistence::Gb28181DeviceEntity::column<"online">().select() }).where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181DeviceEntity::column_name<"id">()) == ruvia::db_expr::value(id))).lock({ .mode_ = ruvia::db_row_lock::update });
        if (!(co_await currentQueryBuilder.get_scalar<bool>()).value_or(false)) {
            co_return false;
        }

        auto updateQueryBuilder = transaction.template repository<service::gb28181::persistence::Gb28181DeviceEntity>().update_builder();
        updateQueryBuilder.set(service::gb28181::persistence::Gb28181DeviceEntity::column<"online">().set(false)).set(service::gb28181::persistence::Gb28181DeviceEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181DeviceEntity::column_name<"id">()) == ruvia::db_expr::value(id))).and_where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181DeviceEntity::column_name<"online">()) == ruvia::db_expr::value(true)));
        (void)co_await updateQueryBuilder.execute();
        co_return true;
    });
    if (released) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
}

ruvia::task<void> GbProjector::releaseUnownedStream(ruvia::web_worker_context& context, const media::StreamStatus& target) {
    const auto& app = target.app;
    const auto& stream = target.stream;
    const auto& schema = target.schema;
    const auto identity = media::StreamStatus::identity(app, stream, schema);
    const auto observed = co_await observeOwner(context, identity);
    const bool released = co_await ruvia::db(context).in_transaction([&identity, &app, &stream, &schema, &observed](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        if (!co_await consumeObservation(transaction, identity, observed)) {
            co_return false;
        }

        auto currentQueryBuilder = transaction.template repository<service::gb28181::persistence::Gb28181StreamEntity>().query_builder();
        currentQueryBuilder.select({ service::gb28181::persistence::Gb28181StreamEntity::column<"online">().select() }).where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"app">()) == ruvia::db_expr::value(app))).and_where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"stream">()) == ruvia::db_expr::value(stream))).and_where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"schema">()) == ruvia::db_expr::value(schema))).lock({ .mode_ = ruvia::db_row_lock::update });
        if (!(co_await currentQueryBuilder.get_scalar<bool>()).value_or(false)) {
            co_return false;
        }

        auto updateQueryBuilder = transaction.template repository<service::gb28181::persistence::Gb28181StreamEntity>().update_builder();
        updateQueryBuilder.set(service::gb28181::persistence::Gb28181StreamEntity::column<"online">().set(false)).set(service::gb28181::persistence::Gb28181StreamEntity::column<"reader_count">().set(0)).set(service::gb28181::persistence::Gb28181StreamEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"app">()) == ruvia::db_expr::value(app))).and_where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"stream">()) == ruvia::db_expr::value(stream))).and_where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"schema">()) == ruvia::db_expr::value(schema))).and_where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"online">()) == ruvia::db_expr::value(true)));
        (void)co_await updateQueryBuilder.execute();
        co_return true;
    });
    if (released) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
}

ruvia::db_expr GbProjector::projectionCursor(
    std::string_view streamMessageId
) {
    const auto messageId = ruvia::db_expr::value(streamMessageId);
    const auto separator = ruvia::db_expr::value(std::string_view{ "-" });
    const auto radix = (ruvia::db_expr::value(std::string_view{ "18446744073709551616" })).cast(ruvia::db_data_type::numeric);
    const auto milliseconds = (ruvia::db_expr::call("split_part", { messageId, separator, (ruvia::db_expr::value(std::int64_t{ 1 })).cast(ruvia::db_data_type::integer) })).cast(ruvia::db_data_type::numeric);
    const auto sequence = (ruvia::db_expr::call("split_part", { messageId, separator, (ruvia::db_expr::value(std::int64_t{ 2 })).cast(ruvia::db_data_type::integer) })).cast(ruvia::db_data_type::numeric);
    return ((milliseconds * radix) + sequence);
}

ruvia::task<bool> GbProjector::applyDeviceProjection(
    ruvia::web_worker_context& context,
    const device::Device& device,
    device::DeviceChangeSet changes,
    std::string_view ownerToken,
    std::string_view streamMessageId
) {
    const auto observed = co_await observeOwner(context, device.id, device.online, ownerToken);
    const auto result = co_await ruvia::db(context).in_transaction([&device, &changes, &observed, streamMessageId](ruvia::db_transaction& transaction) -> ruvia::task<ProjectionResult> {
        if (!co_await consumeObservation(transaction, device.id, observed)) {
            co_return ProjectionResult::OwnerChanged;
        }

        auto cursorQueryBuilder = transaction.template repository<service::gb28181::persistence::Gb28181DeviceEntity>().query_builder();
        cursorQueryBuilder.select({ { "projection_cursor", (ruvia::db_expr::column(service::gb28181::persistence::Gb28181DeviceEntity::column_name<"projection_cursor">()) >= projectionCursor(streamMessageId)) } }).where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181DeviceEntity::column_name<"id">()) == ruvia::db_expr::value(device.id))).lock({ .mode_ = ruvia::db_row_lock::update });
        if ((co_await cursorQueryBuilder.get_scalar<bool>()).value_or(false)) {
            co_return ProjectionResult::AlreadyApplied;
        }
        const auto lastSeen = service::common::utcTimestamp(device.lastSeen);

        if (changes.contains(device::DeviceChange::Status) || changes.contains(device::DeviceChange::Catalog) ||
            changes.contains(device::DeviceChange::DeviceName)) {

            using Entity = persistence::Gb28181DeviceEntity;
            const std::array<std::string_view, 9> columns{ Entity::column_name<"id">(), Entity::column_name<"name">(), Entity::column_name<"custom_name">(), Entity::column_name<"manufacturer">(), Entity::column_name<"remote_address">(), Entity::column_name<"registration_source">(), Entity::column_name<"online">(), Entity::column_name<"last_seen_at">(), Entity::column_name<"updated_at">() };
            ruvia::db_values_builder values(columns);
            values.row({
                ruvia::db_expr::value(device.id),
                ruvia::db_expr::value(device.name),
                ruvia::db_expr::null_if(ruvia::db_expr::value(device.customName), ruvia::db_expr::value(std::string_view{})),
                ruvia::db_expr::value(device.manufacturer),
                ruvia::db_expr::value(device.remoteAddress),
                ruvia::db_expr::value(device.registrationSource),
                ruvia::db_expr::value(device.online),
                (ruvia::db_expr::value(lastSeen)).cast(ruvia::db_data_type::timestamp_tz),
                ruvia::db_expr::now(),
            });

            ruvia::db_conflict_options conflict;
            std::vector<ruvia::db_assignment> updates;

            const std::array<ruvia::borrowed_text, 1> sourceColumns4{ Entity::column_name<"id">() };
            conflict.conflict_target_ = sourceColumns4;
            if (changes.contains(device::DeviceChange::Catalog)) {
                updates.push_back(Entity::column<"name">().set_excluded());
                updates.push_back(Entity::column<"manufacturer">().set_excluded());
            }
            if (changes.contains(device::DeviceChange::Status) || changes.contains(device::DeviceChange::Catalog)) {
                updates.push_back(Entity::column<"remote_address">().set_excluded());
                updates.push_back(Entity::column<"registration_source">().set_excluded());
                updates.push_back(Entity::column<"online">().set_excluded());
                updates.push_back(Entity::column<"last_seen_at">().set_excluded());
            }
            if (changes.contains(device::DeviceChange::DeviceName)) {
                updates.push_back(Entity::column<"custom_name">().set_excluded());
            }
            updates.push_back(Entity::column<"updated_at">().set_now());

            std::array<ruvia::borrowed_text, 8> updateColumns;
            for (std::size_t index = 0; index < updates.size(); ++index) {
                updateColumns[index] = updates[index].column_;
            }
            conflict.update_columns_ = std::span<const ruvia::borrowed_text>(updateColumns.data(), updates.size());
            conflict.update_set_ = updates;
            auto builder = transaction.template repository<Entity>().insert_builder();
            builder.insert_from(columns, values.query()).on_conflict(conflict);
            (void)co_await builder.execute();
        }
        if (changes.contains(device::DeviceChange::Catalog)) {
            co_await syncChannels(transaction, device, false);
        }
        if (changes.contains(device::DeviceChange::ChannelName)) {
            std::vector<ruvia::db_case_branch> branches;
            std::vector<std::string_view> channelIds;
            const auto idCol = service::gb28181::persistence::Gb28181ChannelEntity::column<"id">();
            for (const auto& channel : device.channels) {
                if (channel.customName.empty()) {
                    continue;
                }
                branches.push_back({ idCol == channel.id, ruvia::db_expr::value(channel.customName) });
                channelIds.push_back(channel.id);
            }
            if (!branches.empty()) {
                auto updateQueryBuilder = transaction.template repository<service::gb28181::persistence::Gb28181ChannelEntity>().update_builder();
                updateQueryBuilder.set(service::gb28181::persistence::Gb28181ChannelEntity::column<"custom_name">().set(ruvia::db_expr::case_when(branches)))
                    .set(service::gb28181::persistence::Gb28181ChannelEntity::column<"updated_at">().set_now())
                    .where(ruvia::db_expr::column(service::gb28181::persistence::Gb28181ChannelEntity::column_name<"device_id">()) == ruvia::db_expr::value(device.id))
                    .and_where(idCol.in(channelIds));
                (void)co_await updateQueryBuilder.execute();
            }
        }

        auto cursorUpdateBuilder = transaction.template repository<service::gb28181::persistence::Gb28181DeviceEntity>().update_builder();
        cursorUpdateBuilder.set(service::gb28181::persistence::Gb28181DeviceEntity::column<"projection_cursor">().set(projectionCursor(streamMessageId))).where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181DeviceEntity::column_name<"id">()) == ruvia::db_expr::value(device.id)));
        (void)co_await cursorUpdateBuilder.execute();
        co_return ProjectionResult::Applied;
    });
    if (result == ProjectionResult::Applied) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
    co_return result != ProjectionResult::OwnerChanged;
}

ruvia::task<bool> GbProjector::applyStreamProjection(
    ruvia::web_worker_context& context,
    const media::StreamStatus& stream,
    std::string_view ownerToken,
    std::string_view streamMessageId
) {
    const auto identity = media::StreamStatus::identity(stream.app, stream.stream, stream.schema);
    const auto observed = co_await observeOwner(context, identity, stream.online, ownerToken);
    const auto result = co_await ruvia::db(context).in_transaction([&identity, &stream, &observed, streamMessageId](ruvia::db_transaction& transaction) -> ruvia::task<ProjectionResult> {
        if (!co_await consumeObservation(transaction, identity, observed)) {
            co_return ProjectionResult::OwnerChanged;
        }

        auto cursorQueryBuilder = transaction.template repository<service::gb28181::persistence::Gb28181StreamEntity>().query_builder();
        cursorQueryBuilder.select({ { "projection_cursor", (ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"projection_cursor">()) >= projectionCursor(streamMessageId)) } }).where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"app">()) == ruvia::db_expr::value(stream.app))).and_where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"stream">()) == ruvia::db_expr::value(stream.stream))).and_where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"schema">()) == ruvia::db_expr::value(stream.schema))).lock({ .mode_ = ruvia::db_row_lock::update });
        if ((co_await cursorQueryBuilder.get_scalar<bool>()).value_or(false)) {
            co_return ProjectionResult::AlreadyApplied;
        }

        using Stream = persistence::Gb28181StreamEntity;
        const std::array<std::string_view, 6> upsertColumns{ "app", "stream", "schema", "online", "reader_count", "updated_at" };
        auto upsertBuilder = transaction.template repository<Stream>().insert_builder();
        ruvia::db_values_builder upsertValues(upsertColumns);
        upsertValues.row({ ruvia::db_expr::value(stream.app), ruvia::db_expr::value(stream.stream), ruvia::db_expr::value(stream.schema), ruvia::db_expr::value(stream.online), ruvia::db_expr::value(stream.readerCount), ruvia::db_expr::now() });
        ruvia::db_conflict_options conflict;

        const std::array<ruvia::borrowed_text, 3> conflictColumns5{ { "app", "stream", "schema" } };
        conflict.conflict_target_ = conflictColumns5;

        const std::array<ruvia::db_assignment, 3> conflictUpdates6{ { Stream::column<"online">().set_excluded(), Stream::column<"reader_count">().set_excluded(), Stream::column<"updated_at">().set_now() } };
        const std::array<ruvia::borrowed_text, 3> updatedColumns7{ { "online", "reader_count", "updated_at" } };
        conflict.update_columns_ = updatedColumns7;
        conflict.update_set_ = conflictUpdates6;

        conflict.update_where_ = (ruvia::db_tuple({ Stream::column<"online">("gb28181_stream").to_expr(), Stream::column<"reader_count">("gb28181_stream").to_expr() })).is_distinct_from(ruvia::db_tuple({ Stream::column<"online">().excluded(), Stream::column<"reader_count">().excluded() }));
        upsertBuilder.insert_from(upsertColumns, upsertValues.query()).on_conflict(conflict);
        (void)co_await upsertBuilder.execute();

        auto cursorUpdateBuilder = transaction.template repository<service::gb28181::persistence::Gb28181StreamEntity>().update_builder();
        cursorUpdateBuilder.set(service::gb28181::persistence::Gb28181StreamEntity::column<"projection_cursor">().set(projectionCursor(streamMessageId))).where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"app">()) == ruvia::db_expr::value(stream.app))).and_where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"stream">()) == ruvia::db_expr::value(stream.stream))).and_where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181StreamEntity::column_name<"schema">()) == ruvia::db_expr::value(stream.schema)));
        (void)co_await cursorUpdateBuilder.execute();
        co_return ProjectionResult::Applied;
    });
    if (result == ProjectionResult::Applied) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
    co_return result != ProjectionResult::OwnerChanged;
}

void GbControlProcessor::requireEnabled(bool enabled) {
    if (!enabled) {
        service::common::fail(23002, "GB28181 功能未启用", 404);
    }
}

ruvia::task<void> GbControlProcessor::publishControlCommand(
    const ruvia::redis_executor& redis,
    const service::message::RedisChannelScope& scope,
    const std::string& controlKey,
    const std::string& ownerKey,
    std::string_view ownerToken,
    std::span<const service::message::StreamField> fields
) {
    std::vector<std::string_view> args{ ownerToken };
    for (const auto& field : fields) {
        args.push_back(field.name);
        args.push_back(field.value);
    }
    const auto inputChannel = service::message::consumer::inputChannel(scope, controlKey);
    const std::string_view keys[]{ controlKey, ownerKey, inputChannel };
    static const ruvia::redis_script script{ kPublishControlCommandScript };
    const auto published = co_await redis.eval_script(script, keys, args);
    if (published.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("GB28181 command publish", published);
    }
    if (published.integer() != 1) {
        service::common::fail(23003, "GB28181 connection owner expired", 409);
    }
}

ruvia::task<ControlClaimResult> GbControlProcessor::claimControlExecution(
    const ruvia::redis_executor& redis,
    const std::string& ownerKey,
    const std::string& claimKey,
    const std::string& cancelKey,
    const std::string& ownerToken,
    std::string_view deadline
) {
    const std::string_view keys[]{ ownerKey, claimKey, cancelKey };
    const std::string_view args[]{ ownerToken, deadline };
    static const ruvia::redis_script script{ kClaimControlExecutionScript };
    const auto claimed = co_await redis.eval_script(script, keys, args);
    if (claimed.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("GB28181 command claim", claimed);
    }
    co_return static_cast<ControlClaimResult>(claimed.integer());
}

ruvia::task<bool> GbControlProcessor::controlCancelled(
    const ruvia::redis_executor& redis,
    const std::string& cancelKey
) {
    const auto cancelled = co_await redis.get(cancelKey);
    co_return static_cast<bool>(cancelled);
}

ruvia::task<void> GbControlProcessor::ensureCollectorStream(const ruvia::redis_executor& redis, std::string_view stream, std::string_view group) {
    co_await service::infra::redis::ensureGroup(redis, stream, group, kCollectorStreamTtl);
}

ruvia::task<void> GbControlProcessor::refreshCollectorStream(const ruvia::redis_executor& redis, std::string_view stream) {
    (void)co_await redis.expire(stream, kCollectorStreamTtl);
}

ruvia::task<ProjectionPublishResult> GbControlProcessor::publishProjection(
    const ruvia::redis_executor& redis,
    const service::message::RedisChannelScope& scope,
    const std::string& projectionId,
    std::string_view projectionOrder,
    std::string_view currentEntryId,
    std::span<const service::message::StreamField> fields
) {
    const auto sentKey = control_protocol::stream::projectionSent(projectionId);
    const auto inputChannel = service::message::consumer::inputChannel(scope, control_protocol::stream::kProjection);
    const std::string_view keys[]{ control_protocol::stream::kProjection, sentKey, inputChannel };
    std::vector<std::string_view> args;
    args.reserve(2 + fields.size() * 2);
    args.push_back(projectionOrder);
    args.push_back(currentEntryId);
    for (const auto& field : fields) {
        args.push_back(field.name);
        args.push_back(field.value);
    }
    static const ruvia::redis_script script{ kPublishProjectionScript };
    const auto published = co_await redis.eval_script(script, keys, args);
    co_return parseProjectionPublishResult(published);
}

ruvia::task<std::optional<bool>> GbControlProcessor::projectionReceipt(
    const ruvia::redis_executor& redis,
    std::string_view projectionId
) {
    const auto done = co_await redis.get(control_protocol::stream::projectionDone(projectionId));
    if (!done) {
        co_return std::nullopt;
    }
    if (*done != "0" && *done != "1") {
        throw std::runtime_error("invalid GB28181 projection receipt");
    }
    co_return std::string_view(*done) == "1";
}

ProjectionPublishResult GbControlProcessor::parseProjectionPublishResult(const ruvia::redis_value& reply) {
    if (reply.kind() != ruvia::redis_value::kind_type::array ||
        reply.array().size() != 2 ||
        !reply.array()[0].is_string() ||
        !reply.array()[1].is_string()) {
        service::infra::redis::throwReplyError("GB28181 projection publish result", reply);
    }
    ProjectionPublishResult result{
        std::string(reply.array()[0].string()),
        std::string(reply.array()[1].string())
    };
    if (!control_protocol::validProjectionStreamId(result.order) ||
        !control_protocol::validProjectionStreamId(result.current)) {
        throw std::runtime_error("GB28181 projection publish returned invalid stream ID");
    }
    return result;
}

ruvia::task<std::optional<ControlResultRecord>> GbControlProcessor::loadControlResult(
    const ruvia::redis_executor& redis,
    std::string_view key
) {
    const auto value = co_await redis.get(key);
    if (!value) {
        co_return std::nullopt;
    }
    co_return ControlResultRecord::decode(*value);
}

ruvia::task<bool> GbControlProcessor::claimOwnerLease(const ruvia::redis_executor& connection, const service::message::RedisChannelScope& scope, std::string_view key, std::string_view token, std::string_view previousToken, std::string_view deadlineMember) {
    const auto redis = connection.with_options({ .timeout_ = std::chrono::seconds(3) });
    const auto wakeChannel = service::message::wake::channel(scope, service::message::wake::kGb28181Owners);
    const std::string_view keys[]{ key, control_protocol::stream::kOwnerDeadlines, wakeChannel };
    const std::string_view arguments[]{
        token,
        previousToken,
        kOwnerLeaseMs,
        deadlineMember,
    };
    static const ruvia::redis_script script{ kClaimOwnerLeaseScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("claim GB28181 owner lease", reply);
    }
    co_return reply.integer() == 1;
}

ruvia::task<bool> GbControlProcessor::renewOwnerLease(const ruvia::redis_executor& connection, std::string_view key, std::string_view token, std::string_view deadlineMember) {
    const auto redis = connection.with_options({ .timeout_ = std::chrono::seconds(3) });
    const std::string_view keys[]{ key, control_protocol::stream::kOwnerDeadlines };
    const std::string_view arguments[]{ token, kOwnerLeaseMs, deadlineMember };
    static const ruvia::redis_script script{ kRenewOwnerLeaseScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("renew GB28181 owner lease", reply);
    }
    co_return reply.integer() == 1;
}

ruvia::task<void> GbControlProcessor::releaseOwnerLease(const ruvia::redis_executor& connection, std::string_view key, std::string_view token, std::string_view settledMember) {
    const auto redis = connection.with_options({ .timeout_ = std::chrono::seconds(3) });
    const std::string_view keys[]{ key, control_protocol::stream::kOwnerDeadlines };
    const std::string_view arguments[]{ token, settledMember };
    static const ruvia::redis_script script{ kReleaseOwnerLeaseScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("release GB28181 owner lease", reply);
    }
    co_return;
}

ruvia::task<void> GbControlProcessor::publishReplyAndAcknowledge(
    const ruvia::redis_executor& redis,
    const service::message::RedisChannelScope& scope,
    std::string_view replyTopic,
    std::string_view controlStream,
    std::string_view group,
    std::string_view messageId,
    std::string_view status,
    std::string_view payload,
    std::string_view resultKey,
    std::string_view claimKey,
    std::string_view claimOwner
) {
    const std::string result = ControlResultRecord{ std::string(status), std::string(payload) }.encode();
    const std::string_view ttl{ "600" };
    const auto deadlineKey = service::message::consumer::deadlineKey(controlStream, group);
    const auto deadlineChannel = service::message::consumer::deadlineChannel(scope, controlStream, group);
    const std::string_view keys[]{ replyTopic, controlStream, resultKey, claimKey, deadlineKey, deadlineChannel };
    const std::string_view arguments[]{ group, messageId, result, ttl, ttl, claimOwner };
    static const ruvia::redis_script script{ kPublishReplyAndAcknowledgeScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("GB28181 reply/ack", reply);
    }
    co_return;
}

ruvia::task<void> GbControlProcessor::markControlCancelled(const ruvia::redis_executor& redis, std::string_view cancelKey) {
    ruvia::redis_set_options options;
    options.expiration_ =
        ruvia::redis_set_expiration::expires_after(std::chrono::minutes(10));
    (void)co_await redis.set(cancelKey, "1", std::move(options));
    co_return;
}

ruvia::task<std::optional<std::string>> GbControlProcessor::ownerTokenFor(const ruvia::redis_executor& redis, std::string_view key) {
    const auto value = co_await redis.get(key);
    if (!value) {
        co_return std::nullopt;
    }
    co_return std::optional<std::string>(std::string(*value));
}

ruvia::task<void> GbControlProcessor::markProjectionDoneAndAcknowledge(
    const ruvia::redis_executor& redis,
    const service::message::RedisChannelScope& scope,
    std::string_view stream,
    std::string_view group,
    std::string_view messageId,
    std::string_view projectionId,
    std::string_view receiptTopic,
    bool applied
) {
    if (projectionId.empty()) {
        throw std::runtime_error("GB28181 projection has no projection_id");
    }
    const auto doneKey = control_protocol::stream::projectionDone(projectionId);
    const std::string_view appliedValue{ applied ? "1" : "0" };
    const std::string_view ttl{ "600" };
    const auto deadlines = service::message::consumer::deadlineKey(stream, group);
    const auto deadlineChannel = service::message::consumer::deadlineChannel(scope, stream, group);
    const std::string_view keys[]{ doneKey, stream, receiptTopic, deadlines, deadlineChannel };
    const std::string_view arguments[]{ appliedValue, ttl, group, messageId, projectionId };
    static const ruvia::redis_script script{ kMarkProjectionDoneScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("GB28181 projection done", reply);
    }
    co_return;
}
} // namespace service::gb28181
