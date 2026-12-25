#include "service/features/gb28181/query/status_query.h"

#include <cstddef>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/common/types/timestamp.h"
#include "service/entities/gb28181.entity.h"
#include "service/features/gb28181/directory.h"
#include "service/features/gb28181/gb28181.protocol.h"

namespace service::gb28181 {

namespace {

using Device = service::entities::Gb28181DeviceEntity;
using Channel = service::entities::Gb28181ChannelEntity;

common::Result<const Directory*> directory(ruvia::context& context) {
    if (context.stop_token().stop_requested()) {
        return service::common::err(23005, "GB28181 operation cancelled", 503);
    }
    return context.worker_state<std::shared_ptr<Directory>>().get();
}

common::Result<std::string> requireDevice(std::string id) {
    if (id.empty()) {
        return common::err(23002, "GB28181 连接归属不存在或已过期", 404);
    }
    return id;
}

} // namespace

common::Result<const Directory*> StatusQuery::requireEnabled(ruvia::context& context) {
    const auto current = directory(context);
    if (!current) {
        return common::err(current.error());
    }
    if (!(*current)->enabled()) {
        return service::common::err(23002, "GB28181 功能未启用", 404);
    }
    return *current;
}

common::Result<bool> StatusQuery::mediaStarted(ruvia::context& context) {
    const auto current = directory(context);
    if (!current) {
        return common::err(current.error());
    }
    return (*current)->mediaStatus().started;
}

ruvia::task<common::Result<service::message::gb28181::Health>> StatusQuery::health(ruvia::context& context) {
    const auto current = directory(context);
    if (!current) {
        co_return common::err(current.error());
    }
    const auto state = (*current)->mediaStatus();
    service::message::gb28181::Health result;
    result.set<"status">(state.started ? "ok" : ((*current)->enabled() ? "error" : "disabled"))
        .set<"service">("iot-engine-gb28181")
        .set<"enabled">((*current)->enabled())
        .set<"started">(state.started)
        .set<"error">(std::string_view{})
        .set<"mediaPorts">(state.started ? control_protocol::mediaPortsJson(state.ports) : message::gb28181::MediaPorts{})
        .set<"mediaCapabilities">(state.started ? control_protocol::mediaCapabilitiesJson(state.capabilities) : message::gb28181::MediaCapabilities{});
    co_return result;
}

ruvia::task<common::Result<service::message::gb28181::DeviceList>> StatusQuery::devices(ruvia::context& context) {
    if (const auto enabled = requireEnabled(context); !enabled) {
        co_return common::err(enabled.error());
    }
    std::vector<device::Device> snapshot;
    std::unordered_map<std::string_view, std::size_t> deviceIndexes;

    auto deviceQueryBuilder = ruvia::db(context).repository<Device>().query_builder();
    deviceQueryBuilder.select({ Device::column<"id">().select(), Device::column<"name">().select(), { "custom_name", ruvia::db_expr::coalesce({ ruvia::db_expr::column(Device::column_name<"custom_name">()), ruvia::db_expr::value(std::string_view{}) }) }, Device::column<"manufacturer">().select(), Device::column<"remote_address">().select(), Device::column<"registration_source">().select(), Device::column<"online">().select(), { "last_seen_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(Device::column_name<"last_seen_at">()) }) } }).order_by(ruvia::db_expr::column(Device::column_name<"id">()));
    auto devices = co_await deviceQueryBuilder.get_many();
    // Device IDs back the index views; reserve once so their storage stays stable.
    snapshot.reserve(devices.size());
    deviceIndexes.reserve(devices.size());
    for (auto& row : devices) {
        device::Device device;
        device.id = std::move(row).take<"id">();
        device.name = std::move(row).take<"name">();
        device.customName = std::move(row).take<"custom_name">();
        device.manufacturer = std::move(row).take<"manufacturer">();
        device.remoteAddress = std::move(row).take<"remote_address">();
        device.registrationSource = std::move(row).take<"registration_source">();
        device.online = row.get<"online">();
        if (const auto parsed = service::common::parseUtcTimestamp(row.get<"last_seen_at">())) {
            device.lastSeen = *parsed;
        }
        snapshot.push_back(std::move(device));
        deviceIndexes.emplace(snapshot.back().id, snapshot.size() - 1);
    }

    auto channelQueryBuilder = ruvia::db(context).repository<Channel>().query_builder();
    channelQueryBuilder.select({ Channel::column<"device_id">().select(), Channel::column<"id">().select(), Channel::column<"name">().select(), { "custom_name", ruvia::db_expr::coalesce({ ruvia::db_expr::column(Channel::column_name<"custom_name">()), ruvia::db_expr::value(std::string_view{}) }) }, Channel::column<"manufacturer">().select(), Channel::column<"online">().select(), Channel::column<"ptz_type">().select() }).order_by(ruvia::db_expr::column(Channel::column_name<"device_id">())).add_order_by(ruvia::db_expr::column(Channel::column_name<"id">()));
    for (auto& row : co_await channelQueryBuilder.get_many()) {
        const auto device = deviceIndexes.find(row.get<"device_id">());
        if (device == deviceIndexes.end()) {
            continue;
        }
        snapshot[device->second].channels.push_back(device::Channel{
            .id = std::move(row).take<"id">(),
            .name = std::move(row).take<"name">(),
            .customName = std::move(row).take<"custom_name">(),
            .manufacturer = std::move(row).take<"manufacturer">(),
            .online = row.get<"online">(),
            .ptzType = row.get<"ptz_type">(),
        });
    }
    ruvia::model_boxed_array<service::message::gb28181::Device> items;
    for (const auto& device : snapshot) {
        items.emplace_back(control_protocol::deviceJson(device));
    }
    service::message::gb28181::DeviceList result;
    result.set<"items">(std::move(items));
    co_return result;
}

common::Result<std::string> StatusQuery::sessionDevice(ruvia::context& context, const std::string& sessionId) {
    const auto enabled = requireEnabled(context);
    if (!enabled) {
        return common::err(enabled.error());
    }
    return requireDevice((*enabled)->sessionDevice(sessionId));
}

common::Result<std::string> StatusQuery::streamDevice(ruvia::context& context, const std::string& streamId) {
    const auto enabled = requireEnabled(context);
    if (!enabled) {
        return common::err(enabled.error());
    }
    return requireDevice((*enabled)->streamDevice(streamId));
}

} // namespace service::gb28181
