#include "service/features/gb28181/projection/device_projection.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/live/change.port.h"
#include "service/common/types/timestamp.h"
#include "service/features/gb28181/directory.h"
#include "service/features/gb28181/gb28181.entity.h"

namespace service::gb28181 {

namespace {

using Device = persistence::Gb28181DeviceEntity;
using Channel = persistence::Gb28181ChannelEntity;
using Stream = persistence::Gb28181StreamEntity;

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

// REGISTER does not hydrate metadata. Write only the fields actually changed
// by this SIP registration so a fresh Collector cannot erase operator names.
ruvia::task<bool> applyDevice(ruvia::db_transaction& transaction, const device::Device& device, device::DeviceChangeSet changes) {
    const bool writesDevice = changes.contains(device::DeviceChange::Status) || changes.contains(device::DeviceChange::Catalog) ||
        changes.contains(device::DeviceChange::DeviceName);
    if (writesDevice) {
        const auto lastSeen = service::common::utcTimestamp(device.lastSeen);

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
            if (!writesDevice) {
                // Serialize a channel-only edit with a replacement REGISTER on
                // the same device row, just like the upsert above.
                ruvia::db_query parent;
                parent.select(ruvia::db_expr::value(1))
                    .from(Device::table_name())
                    .where(Device::column<"id">() == device.id)
                    .lock({ .mode_ = ruvia::db_row_lock::update });
                updateQueryBuilder.and_where(ruvia::db_predicate::exists(parent));
            }
            const auto result = co_await updateQueryBuilder.execute();
            co_return writesDevice || result.affected_rows() != 0;
        }
    }
    co_return writesDevice;
}

ruvia::task<bool> applyStream(ruvia::db_transaction& transaction, const media::StreamStatus& stream) {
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
    co_return (co_await upsertBuilder.execute()).affected_rows() != 0;
}

struct Superseded {};

} // namespace

ruvia::task<bool> DeviceProjector::apply(ruvia::web_worker_context& context, Directory& directory, const ProjectionEvent& event) {
    if (!directory.current(event)) {
        co_return false;
    }
    bool modified = false;
    try {
        modified = co_await ruvia::db(context).in_transaction([&directory, &event](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            bool wrote = false;
            if (const auto* device = std::get_if<DeviceProjection>(&event)) {
                wrote = co_await applyDevice(transaction, device->device, device->changes);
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
    // A COMMIT response can itself be delayed past the next REGISTER. A
    // committed change still invalidates readers, but cannot confirm a stale SIP request.
    const bool accepted = directory.committed(event);
    if (modified) {
        const auto* device = std::get_if<DeviceProjection>(&event);
        common::changed(context, message::live::topic::kGb28181, device ? std::string_view(device->device.id) : std::string_view{});
    }
    co_return accepted;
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
        const auto streamRows = co_await streams.execute();
        co_return deviceRows.affected_rows() != 0 || channelRows.affected_rows() != 0 || streamRows.affected_rows() != 0;
    });
    if (modified) {
        common::changed(context, message::live::topic::kGb28181);
    }
}

} // namespace service::gb28181
