#include "service/features/gb28181/projection/device_projection.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/features/gb28181/gb28181.entity.h"
#include "service/features/gb28181/gb28181.protocol.h"
#include "service/features/live/live.processor.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::gb28181 {

namespace {

using Device = persistence::Gb28181DeviceEntity;
using Channel = persistence::Gb28181ChannelEntity;
using Stream = persistence::Gb28181StreamEntity;

enum class ProjectionResult { Applied,
                              AlreadyApplied,
                              OwnerChanged };

// Serialize admission and finalization, not the Redis wait between them.
// A newer observation supersedes a pending ticket; the Stream PEL or the
// owner deadline then retries the losing operation against fresh state.
struct OwnerObservation {
    std::string ticket;
    bool matches{};
};

ruvia::task<OwnerObservation> observeOwner(ruvia::web_worker_context& context, std::string_view identity, bool online = false, std::string_view token = {}) {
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

ruvia::task<bool> consumeObservation(ruvia::db_transaction& transaction, std::string_view identity, const OwnerObservation& observation) {
    using Fence = persistence::OwnerFenceEntity;
    const auto result = co_await transaction.repository<Fence>().delete_by(Fence::column<"identity">() == identity && Fence::column<"ticket">() == std::string_view(observation.ticket));
    if (!result.affected_rows()) {
        throw std::runtime_error("GB28181 owner observation superseded");
    }
    co_return observation.matches;
}

ruvia::db_expr projectionCursor(
    std::string_view streamMessageId
) {
    const auto messageId = ruvia::db_expr::value(streamMessageId);
    const auto separator = ruvia::db_expr::value(std::string_view{ "-" });
    const auto radix = (ruvia::db_expr::value(std::string_view{ "18446744073709551616" })).cast(ruvia::db_data_type::numeric);
    const auto milliseconds = (ruvia::db_expr::call("split_part", { messageId, separator, (ruvia::db_expr::value(std::int64_t{ 1 })).cast(ruvia::db_data_type::integer) })).cast(ruvia::db_data_type::numeric);
    const auto sequence = (ruvia::db_expr::call("split_part", { messageId, separator, (ruvia::db_expr::value(std::int64_t{ 2 })).cast(ruvia::db_data_type::integer) })).cast(ruvia::db_data_type::numeric);
    return ((milliseconds * radix) + sequence);
}

ruvia::task<void> syncChannels(ruvia::db_transaction& transaction, const device::Device& device) {
    if (device.channels.empty()) {

        auto removalBuilder = transaction.repository<Channel>().delete_builder();
        removalBuilder.where((ruvia::db_expr::column(Channel::column_name<"device_id">()) == ruvia::db_expr::value(device.id)));
        (void)co_await removalBuilder.execute();
        co_return;
    }

    // CTE 参数使用 TEXT，目标列仍按实体和数据库约束验证长度，避免 VARCHAR(n) 转换静默截断。
    ruvia::db_query rawIncoming;
    std::size_t ordinal = 0;
    for (const auto& channel : device.channels) {
        rawIncoming.values({
            (ruvia::db_expr::value(static_cast<std::int64_t>(ordinal))).cast(ruvia::db_data_type::big_int),
            (ruvia::db_expr::value(channel.id)).cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(channel.name)).cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(channel.customName)).cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(channel.manufacturer)).cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(channel.online)).cast(ruvia::db_data_type::boolean),
            (ruvia::db_expr::value(channel.ptzType)).cast(ruvia::db_data_type::integer),
        });
        ++ordinal;
    }

    ruvia::pg_query incoming;
    incoming
        .select({ ruvia::db_expr::column("id"), ruvia::db_expr::column("name"), ruvia::db_expr::column("custom_name"), ruvia::db_expr::column("manufacturer"), ruvia::db_expr::column("online"), ruvia::db_expr::column("ptz_type") })
        .distinct_on({ ruvia::db_expr::column("id") })
        .from("raw_incoming")
        .order_by(ruvia::db_expr::column("id"))
        .add_order_by(ruvia::db_expr::column("ordinal"), ruvia::order_direction::desc);

    ruvia::db_query insertSource;
    insertSource
        .select({
            ruvia::db_expr::value(device.id),
            ruvia::db_expr::table_column("incoming", "id"),
            ruvia::db_expr::table_column("incoming", "name"),
            ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "custom_name"), ruvia::db_expr::value(std::string_view{})),
            ruvia::db_expr::table_column("incoming", "manufacturer"),
            ruvia::db_expr::table_column("incoming", "online"),
            ruvia::db_expr::table_column("incoming", "ptz_type"),
            ruvia::db_expr::now(),
        })
        .from("incoming", "incoming");

    ruvia::pg_query upsert;
    upsert
        .insert_into(Channel::table_name(), { "device_id", "id", "name", "custom_name", "manufacturer", "online", "ptz_type", "updated_at" })
        .insert_from(insertSource);
    ruvia::pg_conflict_options conflict;

    const std::array<ruvia::borrowed_text, 2> conflictKeys{ { "device_id", "id" } };
    conflict.conflict_target_ = conflictKeys;

    const std::array<ruvia::db_assignment, 6> updates{ { Channel::column<"name">().set_excluded(), Channel::column<"custom_name">().set(ruvia::db_expr::coalesce({ Channel::column<"custom_name">().excluded(), Channel::column<"custom_name">("gb28181_channel").to_expr() })), Channel::column<"manufacturer">().set_excluded(), Channel::column<"online">().set_excluded(), Channel::column<"ptz_type">().set_excluded(), Channel::column<"updated_at">().set_now() } };
    conflict.update_set_ = updates;
    conflict.update_where_ = (ruvia::db_tuple({
                                  Channel::column<"name">("gb28181_channel").to_expr(),
                                  Channel::column<"custom_name">("gb28181_channel").to_expr(),
                                  Channel::column<"manufacturer">("gb28181_channel").to_expr(),
                                  Channel::column<"online">("gb28181_channel").to_expr(),
                                  Channel::column<"ptz_type">("gb28181_channel").to_expr(),
                              }))
                                 .is_distinct_from(ruvia::db_tuple({ Channel::column<"name">().excluded(), Channel::column<"custom_name">().excluded(), Channel::column<"manufacturer">().excluded(), Channel::column<"online">().excluded(), Channel::column<"ptz_type">().excluded() }));
    upsert.on_conflict(conflict)
        .returning({ ruvia::db_expr::column(Channel::column_name<"id">()) });

    ruvia::db_query incomingIds;
    incomingIds
        .select(ruvia::db_expr::value(1))
        .from("incoming", "incoming")
        .where((ruvia::db_expr::table_column("incoming", "id") == Channel::column<"id">("stored").to_expr()));

    auto removalBuilder = transaction.repository<Channel>().delete_builder("stored");

    const std::array<ruvia::borrowed_text, 7> incomingColumns{ { "ordinal", "id", "name", "custom_name", "manufacturer", "online", "ptz_type" } };
    removalBuilder.with("raw_incoming", rawIncoming, { .columns_ = incomingColumns }).with("incoming", incoming.query()).with("upserted", upsert.query()).where((Channel::column<"device_id">("stored").to_expr() == ruvia::db_expr::value(device.id))).and_where((!ruvia::db_predicate::exists(incomingIds)));
    (void)co_await removalBuilder.execute();
}

} // namespace

ruvia::task<bool> DeviceProjector::applyDevice(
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

        auto cursorQueryBuilder = transaction.repository<Device>().query_builder();
        cursorQueryBuilder.select({ { "projection_cursor", (ruvia::db_expr::column(Device::column_name<"projection_cursor">()) >= projectionCursor(streamMessageId)) } }).where((ruvia::db_expr::column(Device::column_name<"id">()) == ruvia::db_expr::value(device.id))).lock({ .mode_ = ruvia::db_row_lock::update });
        if ((co_await cursorQueryBuilder.get_scalar<bool>()).value_or(false)) {
            co_return ProjectionResult::AlreadyApplied;
        }
        const auto lastSeen = service::common::utcTimestamp(device.lastSeen);

        if (changes.contains(device::DeviceChange::Status) || changes.contains(device::DeviceChange::Catalog) ||
            changes.contains(device::DeviceChange::DeviceName)) {

            const std::array<std::string_view, 9> columns{ Device::column_name<"id">(), Device::column_name<"name">(), Device::column_name<"custom_name">(), Device::column_name<"manufacturer">(), Device::column_name<"remote_address">(), Device::column_name<"registration_source">(), Device::column_name<"online">(), Device::column_name<"last_seen_at">(), Device::column_name<"updated_at">() };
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
            updates.reserve(8);

            const std::array<ruvia::borrowed_text, 1> conflictKeys{ Device::column_name<"id">() };
            conflict.conflict_target_ = conflictKeys;
            if (changes.contains(device::DeviceChange::Catalog)) {
                updates.push_back(Device::column<"name">().set_excluded());
                updates.push_back(Device::column<"manufacturer">().set_excluded());
            }
            if (changes.contains(device::DeviceChange::Status) || changes.contains(device::DeviceChange::Catalog)) {
                updates.push_back(Device::column<"remote_address">().set_excluded());
                updates.push_back(Device::column<"registration_source">().set_excluded());
                updates.push_back(Device::column<"online">().set_excluded());
                updates.push_back(Device::column<"last_seen_at">().set_excluded());
            }
            if (changes.contains(device::DeviceChange::DeviceName)) {
                updates.push_back(Device::column<"custom_name">().set_excluded());
            }
            updates.push_back(Device::column<"updated_at">().set_now());

            std::array<ruvia::borrowed_text, 8> updateColumns;
            for (std::size_t index = 0; index < updates.size(); ++index) {
                updateColumns[index] = updates[index].column_;
            }
            conflict.update_columns_ = std::span<const ruvia::borrowed_text>(updateColumns.data(), updates.size());
            conflict.update_set_ = updates;
            auto builder = transaction.repository<Device>().insert_builder();
            builder.insert_from(columns, values.query()).on_conflict(conflict);
            (void)co_await builder.execute();
        }
        if (changes.contains(device::DeviceChange::Catalog)) {
            co_await syncChannels(transaction, device);
        }
        if (changes.contains(device::DeviceChange::ChannelName)) {
            std::vector<ruvia::db_case_branch> branches;
            std::vector<std::string_view> channelIds;
            const auto idCol = Channel::column<"id">();
            for (const auto& channel : device.channels) {
                if (channel.customName.empty()) {
                    continue;
                }
                branches.push_back({ idCol == channel.id, ruvia::db_expr::value(channel.customName) });
                channelIds.push_back(channel.id);
            }
            if (!branches.empty()) {
                auto updateQueryBuilder = transaction.repository<Channel>().update_builder();
                updateQueryBuilder.set(Channel::column<"custom_name">().set(ruvia::db_expr::case_when(branches)))
                    .set(Channel::column<"updated_at">().set_now())
                    .where(ruvia::db_expr::column(Channel::column_name<"device_id">()) == ruvia::db_expr::value(device.id))
                    .and_where(idCol.in(channelIds));
                (void)co_await updateQueryBuilder.execute();
            }
        }

        auto cursorUpdateBuilder = transaction.repository<Device>().update_builder();
        cursorUpdateBuilder.set(Device::column<"projection_cursor">().set(projectionCursor(streamMessageId))).where((ruvia::db_expr::column(Device::column_name<"id">()) == ruvia::db_expr::value(device.id)));
        (void)co_await cursorUpdateBuilder.execute();
        co_return ProjectionResult::Applied;
    });
    if (result == ProjectionResult::Applied) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
    co_return result != ProjectionResult::OwnerChanged;
}

ruvia::task<bool> DeviceProjector::applyStream(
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

        auto cursorQueryBuilder = transaction.repository<Stream>().query_builder();
        cursorQueryBuilder.select({ { "projection_cursor", (ruvia::db_expr::column(Stream::column_name<"projection_cursor">()) >= projectionCursor(streamMessageId)) } }).where((ruvia::db_expr::column(Stream::column_name<"app">()) == ruvia::db_expr::value(stream.app))).and_where((ruvia::db_expr::column(Stream::column_name<"stream">()) == ruvia::db_expr::value(stream.stream))).and_where((ruvia::db_expr::column(Stream::column_name<"schema">()) == ruvia::db_expr::value(stream.schema))).lock({ .mode_ = ruvia::db_row_lock::update });
        if ((co_await cursorQueryBuilder.get_scalar<bool>()).value_or(false)) {
            co_return ProjectionResult::AlreadyApplied;
        }

        const std::array<std::string_view, 6> upsertColumns{ "app", "stream", "schema", "online", "reader_count", "updated_at" };
        auto upsertBuilder = transaction.repository<Stream>().insert_builder();
        ruvia::db_values_builder upsertValues(upsertColumns);
        upsertValues.row({ ruvia::db_expr::value(stream.app), ruvia::db_expr::value(stream.stream), ruvia::db_expr::value(stream.schema), ruvia::db_expr::value(stream.online), ruvia::db_expr::value(stream.readerCount), ruvia::db_expr::now() });
        ruvia::db_conflict_options conflict;

        const std::array<ruvia::borrowed_text, 3> conflictKeys{ { "app", "stream", "schema" } };
        conflict.conflict_target_ = conflictKeys;

        const std::array<ruvia::db_assignment, 3> updates{ { Stream::column<"online">().set_excluded(), Stream::column<"reader_count">().set_excluded(), Stream::column<"updated_at">().set_now() } };
        const std::array<ruvia::borrowed_text, 3> updatedColumns{ { "online", "reader_count", "updated_at" } };
        conflict.update_columns_ = updatedColumns;
        conflict.update_set_ = updates;

        conflict.update_where_ = (ruvia::db_tuple({ Stream::column<"online">("gb28181_stream").to_expr(), Stream::column<"reader_count">("gb28181_stream").to_expr() })).is_distinct_from(ruvia::db_tuple({ Stream::column<"online">().excluded(), Stream::column<"reader_count">().excluded() }));
        upsertBuilder.insert_from(upsertColumns, upsertValues.query()).on_conflict(conflict);
        (void)co_await upsertBuilder.execute();

        auto cursorUpdateBuilder = transaction.repository<Stream>().update_builder();
        cursorUpdateBuilder.set(Stream::column<"projection_cursor">().set(projectionCursor(streamMessageId))).where((ruvia::db_expr::column(Stream::column_name<"app">()) == ruvia::db_expr::value(stream.app))).and_where((ruvia::db_expr::column(Stream::column_name<"stream">()) == ruvia::db_expr::value(stream.stream))).and_where((ruvia::db_expr::column(Stream::column_name<"schema">()) == ruvia::db_expr::value(stream.schema)));
        (void)co_await cursorUpdateBuilder.execute();
        co_return ProjectionResult::Applied;
    });
    if (result == ProjectionResult::Applied) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
    co_return result != ProjectionResult::OwnerChanged;
}

ruvia::task<void> DeviceProjector::releaseUnownedDevice(ruvia::web_worker_context& context, std::string_view id) {
    const auto observed = co_await observeOwner(context, id);
    const bool released = co_await ruvia::db(context).in_transaction([id, &observed](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        if (!co_await consumeObservation(transaction, id, observed)) {
            co_return false;
        }

        auto currentQueryBuilder = transaction.repository<Device>().query_builder();
        currentQueryBuilder.select({ Device::column<"online">().select() }).where((ruvia::db_expr::column(Device::column_name<"id">()) == ruvia::db_expr::value(id))).lock({ .mode_ = ruvia::db_row_lock::update });
        if (!(co_await currentQueryBuilder.get_scalar<bool>()).value_or(false)) {
            co_return false;
        }

        auto updateQueryBuilder = transaction.repository<Device>().update_builder();
        updateQueryBuilder.set(Device::column<"online">().set(false)).set(Device::column<"updated_at">().set_now()).where((ruvia::db_expr::column(Device::column_name<"id">()) == ruvia::db_expr::value(id))).and_where((ruvia::db_expr::column(Device::column_name<"online">()) == ruvia::db_expr::value(true)));
        (void)co_await updateQueryBuilder.execute();
        co_return true;
    });
    if (released) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
}

ruvia::task<void> DeviceProjector::releaseUnownedStream(ruvia::web_worker_context& context, const media::StreamStatus& target) {
    const auto& app = target.app;
    const auto& stream = target.stream;
    const auto& schema = target.schema;
    const auto identity = media::StreamStatus::identity(app, stream, schema);
    const auto observed = co_await observeOwner(context, identity);
    const bool released = co_await ruvia::db(context).in_transaction([&identity, &app, &stream, &schema, &observed](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        if (!co_await consumeObservation(transaction, identity, observed)) {
            co_return false;
        }

        auto currentQueryBuilder = transaction.repository<Stream>().query_builder();
        currentQueryBuilder.select({ Stream::column<"online">().select() }).where((ruvia::db_expr::column(Stream::column_name<"app">()) == ruvia::db_expr::value(app))).and_where((ruvia::db_expr::column(Stream::column_name<"stream">()) == ruvia::db_expr::value(stream))).and_where((ruvia::db_expr::column(Stream::column_name<"schema">()) == ruvia::db_expr::value(schema))).lock({ .mode_ = ruvia::db_row_lock::update });
        if (!(co_await currentQueryBuilder.get_scalar<bool>()).value_or(false)) {
            co_return false;
        }

        auto updateQueryBuilder = transaction.repository<Stream>().update_builder();
        updateQueryBuilder.set(Stream::column<"online">().set(false)).set(Stream::column<"reader_count">().set(0)).set(Stream::column<"updated_at">().set_now()).where((ruvia::db_expr::column(Stream::column_name<"app">()) == ruvia::db_expr::value(app))).and_where((ruvia::db_expr::column(Stream::column_name<"stream">()) == ruvia::db_expr::value(stream))).and_where((ruvia::db_expr::column(Stream::column_name<"schema">()) == ruvia::db_expr::value(schema))).and_where((ruvia::db_expr::column(Stream::column_name<"online">()) == ruvia::db_expr::value(true)));
        (void)co_await updateQueryBuilder.execute();
        co_return true;
    });
    if (released) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
}

} // namespace service::gb28181
