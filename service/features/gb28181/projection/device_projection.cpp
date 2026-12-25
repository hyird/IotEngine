#include "service/features/gb28181/projection/device_projection.h"

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <string_view>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/live/change.port.h"
#include "service/common/types/timestamp.h"
#include "service/entities/gb28181.entity.h"
#include "service/features/gb28181/directory.h"

namespace service::gb28181 {

namespace {

using Device = service::entities::Gb28181DeviceEntity;
using Channel = service::entities::Gb28181ChannelEntity;
using Stream = service::entities::Gb28181StreamEntity;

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
            (ruvia::db_expr::value(channel.manufacturer)).cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(channel.online)).cast(ruvia::db_data_type::boolean),
            (ruvia::db_expr::value(channel.ptzType)).cast(ruvia::db_data_type::integer),
        });
        ++ordinal;
    }

    ruvia::pg_query incoming;
    incoming
        .select({ ruvia::db_expr::column("id"), ruvia::db_expr::column("name"), ruvia::db_expr::column("manufacturer"), ruvia::db_expr::column("online"), ruvia::db_expr::column("ptz_type") })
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
            ruvia::db_expr::table_column("incoming", "manufacturer"),
            ruvia::db_expr::table_column("incoming", "online"),
            ruvia::db_expr::table_column("incoming", "ptz_type"),
            ruvia::db_expr::now(),
        })
        .from("incoming", "incoming");

    ruvia::pg_query upsert;
    upsert
        .insert_into(Channel::table_name(), { "device_id", "id", "name", "manufacturer", "online", "ptz_type", "updated_at" })
        .insert_from(insertSource);
    const std::array<ruvia::borrowed_text, 2> conflictKeys{ { "device_id", "id" } };

    const std::array<ruvia::db_assignment, 5> updates{ { Channel::column<"name">().set_excluded(), Channel::column<"manufacturer">().set_excluded(), Channel::column<"online">().set_excluded(), Channel::column<"ptz_type">().set_excluded(), Channel::column<"updated_at">().set_now() } };
    const auto changed = ruvia::db_tuple({
                                             Channel::column<"name">("gb28181_channel").to_expr(),
                                             Channel::column<"manufacturer">("gb28181_channel").to_expr(),
                                             Channel::column<"online">("gb28181_channel").to_expr(),
                                             Channel::column<"ptz_type">("gb28181_channel").to_expr(),
                                         })
                             .is_distinct_from(ruvia::db_tuple({ Channel::column<"name">().excluded(), Channel::column<"manufacturer">().excluded(), Channel::column<"online">().excluded(), Channel::column<"ptz_type">().excluded() }));
    upsert.on_conflict(ruvia::db_do_update{ ruvia::db_conflict_columns(conflictKeys), { .update_set_ = updates, .update_where_ = changed } })
        .returning({ ruvia::db_expr::column(Channel::column_name<"id">()) });

    ruvia::db_query incomingIds;
    incomingIds
        .select(ruvia::db_expr::value(1))
        .from("incoming", "incoming")
        .where((ruvia::db_expr::table_column("incoming", "id") == Channel::column<"id">("stored").to_expr()));

    auto removalBuilder = transaction.repository<Channel>().delete_builder("stored");

    const std::array<ruvia::borrowed_text, 6> incomingColumns{ { "ordinal", "id", "name", "manufacturer", "online", "ptz_type" } };
    removalBuilder.with("raw_incoming", rawIncoming, { .columns_ = incomingColumns }).with("incoming", incoming.query()).with("upserted", upsert.query()).where((Channel::column<"device_id">("stored").to_expr() == ruvia::db_expr::value(device.id))).and_where((!ruvia::db_predicate::exists(incomingIds)));
    (void)co_await removalBuilder.execute();
}

// Device reports never own operator names, even after a handoff or a failed edit.
ruvia::task<void> applyDevice(ruvia::db_transaction& transaction, const DeviceProjection& projection) {
    const auto& device = projection.device;
    const auto lastSeen = service::common::utcTimestamp(device.lastSeen);
    const std::array<std::string_view, 8> columns{ "id", "name", "manufacturer", "remote_address", "registration_source", "online", "last_seen_at", "updated_at" };
    ruvia::db_values_builder values(columns);
    values.row({
        ruvia::db_expr::value(device.id),
        ruvia::db_expr::value(device.name),
        ruvia::db_expr::value(device.manufacturer),
        ruvia::db_expr::value(device.remoteAddress),
        ruvia::db_expr::value(device.registrationSource),
        ruvia::db_expr::value(device.online),
        ruvia::db_expr::value(lastSeen).cast(ruvia::db_data_type::timestamp_tz),
        ruvia::db_expr::now(),
    });

    const std::array<ruvia::borrowed_text, 1> conflictKeys{ "id" };
    const std::array<ruvia::borrowed_text, 7> updates{ "remote_address", "registration_source", "online", "last_seen_at", "updated_at", "name", "manufacturer" };
    auto builder = transaction.repository<Device>().insert_builder();
    builder.insert_from(columns, values.query()).on_conflict(ruvia::db_do_update{
        ruvia::db_conflict_columns(conflictKeys),
        { .update_columns_ = std::span<const ruvia::borrowed_text>(updates.data(), projection.catalog ? updates.size() : 5) },
    });
    if ((co_await builder.execute()).affected_rows() != 1) {
        throw std::runtime_error("GB28181 device not persisted");
    }
    if (projection.catalog) {
        co_await syncChannels(transaction, device);
    }
}

template <typename Target>
ruvia::task<bool> renameRow(ruvia::db_transaction& transaction, const RenameProjection& rename, ruvia::db_predicate target) {
    const auto name = Target::template column<"custom_name">();
    auto repository = transaction.repository<Target>();
    auto update = repository.update_builder();
    update.set(name.set(rename.name))
        .set(Target::template column<"updated_at">().set_now())
        .where(target)
        .and_where(name.is_distinct_from(rename.name));
    if ((co_await update.execute()).affected_rows() == 1) {
        co_return true;
    }
    // A no-op is successful only if this exact row already has the name.
    if (!co_await repository.exists({ .where_ = target && name == rename.name })) {
        throw std::runtime_error("GB28181 rename target no longer exists");
    }
    co_return false;
}

ruvia::task<bool> applyRename(ruvia::db_transaction& transaction, const RenameProjection& rename) {
    if (rename.channelId.empty()) {
        co_return co_await renameRow<Device>(transaction, rename, Device::column<"id">() == rename.deviceId);
    }
    // Serialize with a new registration's device upsert even for a channel-only edit.
    ruvia::db_query parent;
    parent.select(ruvia::db_expr::value(1))
        .from(Device::table_name())
        .where(Device::column<"id">() == rename.deviceId)
        .lock({ .mode_ = ruvia::db_row_lock::update });
    co_return co_await renameRow<Channel>(transaction, rename, (Channel::column<"device_id">() == rename.deviceId) && (Channel::column<"id">() == rename.channelId) && ruvia::db_predicate::exists(parent));
}

ruvia::task<bool> applyStream(ruvia::db_transaction& transaction, const media::StreamStatus& stream) {
    const std::array<std::string_view, 6> upsertColumns{ "app", "stream", "schema", "online", "reader_count", "updated_at" };
    auto upsertBuilder = transaction.repository<Stream>().insert_builder();
    ruvia::db_values_builder upsertValues(upsertColumns);
    upsertValues.row({ ruvia::db_expr::value(stream.app), ruvia::db_expr::value(stream.stream), ruvia::db_expr::value(stream.schema), ruvia::db_expr::value(stream.online), ruvia::db_expr::value(stream.readerCount), ruvia::db_expr::now() });
    const std::array<ruvia::borrowed_text, 3> conflictKeys{ { "app", "stream", "schema" } };
    const std::array<ruvia::borrowed_text, 3> updatedColumns{ { "online", "reader_count", "updated_at" } };
    const auto changed = ruvia::db_tuple({ Stream::column<"online">("gb28181_stream").to_expr(), Stream::column<"reader_count">("gb28181_stream").to_expr() }).is_distinct_from(ruvia::db_tuple({ Stream::column<"online">().excluded(), Stream::column<"reader_count">().excluded() }));
    upsertBuilder.insert_from(upsertColumns, upsertValues.query()).on_conflict(ruvia::db_do_update{
        ruvia::db_conflict_columns(conflictKeys),
        { .update_columns_ = updatedColumns, .update_where_ = changed },
    });
    co_return (co_await upsertBuilder.execute()).affected_rows() != 0;
}

struct Superseded {};

} // namespace

ruvia::task<bool> DeviceProjector::apply(ruvia::web_worker_context& context, Directory& directory, const ProjectionEvent& event, ruvia::stop_token stop) {
    if (!directory.current(event)) {
        co_return false;
    }
    bool modified = false;
    try {
        modified = co_await ruvia::db(context).with_options({ .stop_token_ = stop }).in_transaction([&directory, &event](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            bool wrote = false;
            if (const auto* device = std::get_if<DeviceProjection>(&event)) {
                co_await applyDevice(transaction, *device);
                wrote = true;
            } else if (const auto* rename = std::get_if<RenameProjection>(&event)) {
                if (rename->stop.stop_requested() || std::chrono::steady_clock::now() >= rename->deadline) {
                    throw Superseded{};
                }
                wrote = co_await applyRename(transaction, *rename);
            } else {
                wrote = co_await applyStream(transaction, std::get<StreamProjection>(event).stream);
            }
            // A REGISTER may have replaced this endpoint during a row-lock
            // wait. Roll back before committing any part of the old catalog.
            if (!directory.current(event)) {
                throw Superseded{};
            }
            co_return wrote;
        });
    } catch (const Superseded&) {
        co_return false;
    }
    co_return committed(directory, event, modified, context.worker_state<common::ChangePort>());
}

bool DeviceProjector::committed(Directory& directory, const ProjectionEvent& event, bool modified, const common::ChangePort& changes) {
    const bool accepted = directory.committed(event);
    // The device list has no stream or reader-count columns. An empty ID
    // invalidates the entire list, so never publish a stream as an empty ID.
    if (modified) {
        if (const auto* device = std::get_if<DeviceProjection>(&event)) {
            changes.publish(message::live::topic::kGb28181, device->device.id);
        } else if (const auto* rename = std::get_if<RenameProjection>(&event)) {
            changes.publish(message::live::topic::kGb28181, rename->deviceId);
        }
    }
    return accepted;
}

ruvia::task<void> DeviceProjector::resetOnline(ruvia::web_worker_context& context) {
    const bool modified = co_await ruvia::db(context).in_transaction([](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        auto devices = transaction.repository<Device>().update_builder();
        devices.set(Device::column<"online">().set(false)).set(Device::column<"updated_at">().set_now()).where(Device::column<"online">().is_true());
        const auto deviceRows = co_await devices.execute();
        auto channels = transaction.repository<Channel>().update_builder();
        channels.set(Channel::column<"online">().set(false)).set(Channel::column<"updated_at">().set_now()).where(Channel::column<"online">().is_true());
        const auto channelRows = co_await channels.execute();
        auto streams = transaction.repository<Stream>().update_builder();
        streams.set(Stream::column<"online">().set(false)).set(Stream::column<"reader_count">().set(0)).set(Stream::column<"updated_at">().set_now()).where(Stream::column<"online">().is_true() || Stream::column<"reader_count">() > 0);
        (void)co_await streams.execute();
        co_return deviceRows.affected_rows() != 0 || channelRows.affected_rows() != 0;
    });
    if (modified) {
        common::changed(context, message::live::topic::kGb28181);
    }
}

} // namespace service::gb28181
