#pragma once
#include <cmath>
#include <cstdint>
#include <model.h>
#include <optional>
#include <string>
#include <string_view>

#include "service/common/http.h"
#include "service/common/message.h"
#include "service/utils/text.h"

namespace service::gb28181 {

inline constexpr auto kDefaultSpeed = RUVIA_DEFAULT(80){};

inline bool isGbIdentifier(const ruvia::string& value) {
    return !service::utils::trim(value.view()).empty();
}

RUVIA_MODEL(GbDeviceParams, RUVIA_REQUIRED_FIELD(deviceId, ruvia::string, RUVIA_MAX(128, "deviceId 长度超出限制"), RUVIA_CUSTOM(isGbIdentifier, "deviceId 不能为空白")));

RUVIA_MODEL(GbChannelParams, RUVIA_REQUIRED_FIELD(deviceId, ruvia::string, RUVIA_MAX(128, "deviceId 长度超出限制"), RUVIA_CUSTOM(isGbIdentifier, "deviceId 不能为空白")), RUVIA_REQUIRED_FIELD(channelId, ruvia::string, RUVIA_MAX(128, "channelId 长度超出限制"), RUVIA_CUSTOM(isGbIdentifier, "channelId 不能为空白")));

RUVIA_MODEL(GbStreamParams, RUVIA_REQUIRED_FIELD(streamId, ruvia::string, RUVIA_MAX(128, "streamId 长度超出限制"), RUVIA_CUSTOM(isGbIdentifier, "streamId 不能为空白")));

RUVIA_MODEL(GbSessionParams, RUVIA_REQUIRED_FIELD(sessionId, ruvia::string, RUVIA_MAX(128, "sessionId 长度超出限制"), RUVIA_CUSTOM(isGbIdentifier, "sessionId 不能为空白")));

RUVIA_MODEL(GbPtzParams, RUVIA_REQUIRED_FIELD(deviceId, ruvia::string, RUVIA_MAX(128, "deviceId 长度超出限制"), RUVIA_CUSTOM(isGbIdentifier, "deviceId 不能为空白")), RUVIA_REQUIRED_FIELD(channelId, ruvia::string, RUVIA_MAX(128, "channelId 长度超出限制"), RUVIA_CUSTOM(isGbIdentifier, "channelId 不能为空白")), RUVIA_REQUIRED_FIELD(action, ruvia::string, RUVIA_MAX(128, "action 长度超出限制"), RUVIA_CUSTOM(isGbIdentifier, "action 不能为空白"), RUVIA_ONE_OF("不支持的云台动作", "left", "right", "up", "down", "zoomin", "zoomout", "stop")));

inline bool isGbFiniteNumber(const ruvia::double_value& value) {
    return std::isfinite(static_cast<double>(value));
}

RUVIA_MODEL(GbNameBody, RUVIA_REQUIRED_FIELD(name, ruvia::string, RUVIA_MAX(255, "name 长度超出限制"), RUVIA_CUSTOM(isGbIdentifier, "name 不能为空白")));

RUVIA_MODEL(GbPtzBody, RUVIA_OPTIONAL_FIELD(speed, ruvia::int64, RUVIA_NULLABLE, decltype(kDefaultSpeed), RUVIA_MIN(0, "speed 必须在 0 - 255 之间"), RUVIA_MAX(255, "speed 必须在 0 - 255 之间")));

RUVIA_MODEL(GbPositionBody, RUVIA_REQUIRED_FIELD(pan, ruvia::double_value, RUVIA_MIN(0, "pan 必须在 0 - 360 之间"), RUVIA_MAX(360, "pan 必须在 0 - 360 之间"), RUVIA_CUSTOM(isGbFiniteNumber, "pan 必须是有限数字")), RUVIA_REQUIRED_FIELD(tilt, ruvia::double_value, RUVIA_MIN(-30, "tilt 必须在 -30 - 90 之间"), RUVIA_MAX(90, "tilt 必须在 -30 - 90 之间"), RUVIA_CUSTOM(isGbFiniteNumber, "tilt 必须是有限数字")), RUVIA_REQUIRED_FIELD(zoom, ruvia::double_value, RUVIA_MIN(1, "zoom 必须在 1 - 1000 之间"), RUVIA_MAX(1000, "zoom 必须在 1 - 1000 之间"), RUVIA_CUSTOM(isGbFiniteNumber, "zoom 必须是有限数字")));

using GbMediaPortsDto = service::message::gb28181::MediaPorts;
using GbMediaCapabilitiesDto = service::message::gb28181::MediaCapabilities;
using GbHealthDto = service::message::gb28181::Health;
using GbChannelDto = service::message::gb28181::Channel;
using GbDeviceDto = service::message::gb28181::Device;
using GbDeviceListDto = service::message::gb28181::DeviceList;
using GbPlayUrlsDto = service::message::gb28181::PlayUrls;
using GbPreviewStartDto = service::message::gb28181::PreviewStart;
using GbPreviewStopDto = service::message::gb28181::PreviewStop;

RUVIA_MODEL(GbActionDto, RUVIA_OPTIONAL_FIELD(registered, ruvia::bool_value), RUVIA_OPTIONAL_FIELD(sent, ruvia::bool_value), RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("channel_id", channelId, ruvia::string), RUVIA_OPTIONAL_FIELD(action, ruvia::string), RUVIA_OPTIONAL_FIELD(speed, ruvia::int64), RUVIA_OPTIONAL_FIELD(pan, ruvia::double_value), RUVIA_OPTIONAL_FIELD(tilt, ruvia::double_value), RUVIA_OPTIONAL_FIELD(zoom, ruvia::double_value), RUVIA_OPTIONAL_FIELD(recording, ruvia::bool_value));

RUVIA_MODEL(GbActionResponse, RUVIA_REQUIRED_FIELD(code, ruvia::int64), RUVIA_REQUIRED_FIELD(message, ruvia::string), RUVIA_REQUIRED_FIELD(data, GbActionDto));

RUVIA_MODEL(GbPreviewStartResponse, RUVIA_REQUIRED_FIELD(code, ruvia::int64), RUVIA_REQUIRED_FIELD(message, ruvia::string), RUVIA_REQUIRED_FIELD(data, GbPreviewStartDto));

RUVIA_MODEL(GbPreviewStopResponse, RUVIA_REQUIRED_FIELD(code, ruvia::int64), RUVIA_REQUIRED_FIELD(message, ruvia::string), RUVIA_REQUIRED_FIELD(data, GbPreviewStopDto));

RUVIA_MODEL(GbDeviceListResponse, RUVIA_REQUIRED_FIELD(code, ruvia::int64), RUVIA_REQUIRED_FIELD(message, ruvia::string), RUVIA_REQUIRED_FIELD(data, GbDeviceListDto));

RUVIA_MODEL(GbHealthResponse, RUVIA_REQUIRED_FIELD(code, ruvia::int64), RUVIA_REQUIRED_FIELD(message, ruvia::string), RUVIA_REQUIRED_FIELD(data, GbHealthDto));

} // namespace service::gb28181
