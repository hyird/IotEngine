#include "service/features/gb28181/query/status_query.h"

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/http/http.h"
#include "service/common/types/timestamp.h"
#include "service/features/gb28181/gb28181.entity.h"
#include "service/features/gb28181/gb28181.protocol.h"
#include "service/features/gb28181/projection/config_projection.h"

namespace service::gb28181 {

namespace {

using Device = persistence::Gb28181DeviceEntity;
using Channel = persistence::Gb28181ChannelEntity;
using Stream = persistence::Gb28181StreamEntity;

} // namespace

ruvia::task<void> StatusQuery::requireEnabled(ruvia::context& context) {
    if (context.stop_token().stop_requested()) {
        service::common::fail(23005, "GB28181 operation cancelled", 503);
    }
    if (!(co_await ConfigProjection::enabled(ruvia::redis(context)))) {
        service::common::fail(23002, "GB28181 功能未启用", 404);
    }
}

ruvia::task<service::message::gb28181::Health> StatusQuery::health(ruvia::context& context) {
    if (context.stop_token().stop_requested()) {
        service::common::fail(23005, "GB28181 operation cancelled", 503);
    }
    const auto state = co_await ConfigProjection::load(ruvia::redis(context));
    auto ports = ruvia::parse_json<service::message::gb28181::MediaPorts>(state.mediaPorts);
    auto capabilities = ruvia::parse_json<service::message::gb28181::MediaCapabilities>(state.mediaCapabilities);
    if (!ports.has_value() || !capabilities.has_value()) {
        throw std::runtime_error("GB28181 media state is invalid");
    }
    service::message::gb28181::Health result;
    result.set<"status">(state.mediaStarted ? "ok" : (state.enabled ? "error" : "disabled"))
        .set<"service">("iot-engine-gb28181")
        .set<"enabled">(state.enabled)
        .set<"started">(state.mediaStarted)
        .set<"error">(std::string_view{})
        .set<"mediaPorts">(std::move(ports).value())
        .set<"mediaCapabilities">(
            std::move(capabilities).value()
        );
    co_return result;
}

ruvia::task<service::message::gb28181::DeviceList> StatusQuery::devices(ruvia::context& context) {
    co_await requireEnabled(context);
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

ruvia::task<service::message::gb28181::Action> StatusQuery::resolveStream(ruvia::context& context, std::string_view streamId) {
    co_await requireEnabled(context);
    if (streamId.empty()) {
        service::common::fail(23001, "流编号不能为空", 400);
    }

    auto streamQuery = ruvia::db(context).repository<Stream>().query_builder();
    streamQuery.where((Stream::column<"stream">() == streamId) && Stream::column<"online">().is_true());
    bool activeExists = co_await streamQuery.get_exists();
    if (!activeExists) {
        const std::string streamKey(streamId);
        for (const std::string_view candidate : { std::string_view{ "rtsp" }, std::string_view{ "rtmp" }, std::string_view{ "hls" }, std::string_view{ "ts" }, std::string_view{ "fmp4" } }) {
            if (co_await ruvia::redis(context).get(control_protocol::stream::owner(media::StreamStatus::identity("rtp", streamKey, std::string(candidate))))) {
                activeExists = true;
                break;
            }
        }
        if (!activeExists && co_await ruvia::redis(context).get(control_protocol::stream::owner(streamId))) {
            activeExists = true;
        }
    }
    service::message::gb28181::Action action;
    action.set<"sent">(activeExists);
    if (activeExists) {
        if (const auto cachedDevice = co_await ruvia::redis(context).get(control_protocol::stream::streamDevice(streamId));
            cachedDevice && !cachedDevice->empty()) {
            action.set<"deviceId">(*cachedDevice);
        } else if (streamId.starts_with("gb_")) {

            const auto streamSuffix = std::string_view(streamId).substr(3);
            const auto idExpr = Device::column<"id">().to_expr();
            auto deviceQuery = ruvia::db(context).repository<Device>().query_builder();
            deviceQuery.select({ Device::column<"id">().select() })
                .where(idExpr != ruvia::db_expr::value(""))
                .and_where(ruvia::db_expr::call("starts_with", { ruvia::db_expr::value(streamSuffix), idExpr.concat(ruvia::db_expr::value("_")) }).is_true())
                .and_where(ruvia::db_expr::call("char_length", { idExpr }) + ruvia::db_expr::value(1) < ruvia::db_expr::value(static_cast<std::int64_t>(streamSuffix.size())))
                .order_by(ruvia::db_expr::call("char_length", { idExpr }), ruvia::order_direction::desc)
                .limit(1);
            if (const auto matched = co_await deviceQuery.get_scalar<std::string>();
                matched && !matched->empty()) {
                action.set<"deviceId">(*matched);
            }
        }
    }
    co_return action;
}

ruvia::task<std::string> StatusQuery::recordingOwnerKey(ruvia::context& context, const std::string& streamId) {
    auto streamQuery = ruvia::db(context).repository<Stream>().query_builder();
    streamQuery.select({ Stream::column<"app">().select(), Stream::column<"schema">().select() })
        .where((Stream::column<"stream">() == streamId) && Stream::column<"online">().is_true())
        .order_by(Stream::column<"updated_at">().desc());
    const auto active = co_await streamQuery.get_first();
    co_return active
        ? control_protocol::stream::owner(media::StreamStatus::identity(active->get<"app">(), streamId, active->get<"schema">()))
        : control_protocol::stream::owner(streamId);
}

} // namespace service::gb28181
