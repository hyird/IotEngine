#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/model_json.h>

#include "service/common/redis_scope.h"

namespace service::message::gb28181 {

inline constexpr std::string_view kRpcComponent{ "gb28181" };

// Fixed Hash written by every Collector at startup. Service Workers read the
// enabled flag and media health from it; the gb28181 module reads media_started
// before proxying /media requests to the process-local ZLMediaKit listener.
inline constexpr std::string_view kStateKey{ "iot:state:gb28181:config" };
inline constexpr std::string_view kStateEnabledField{ "enabled" };
inline constexpr std::string_view kStateMediaStartedField{ "media_started" };
inline constexpr std::string_view kStateMediaPortsField{ "media_ports" };
inline constexpr std::string_view kStateMediaCapabilitiesField{ "media_capabilities" };

// The GB28181 module sends ControlRequest; the feature forwards it unchanged to the
// owning Collector. Replies carry code, message and an operation-specific data model.
RUVIA_MODEL(ControlRequest, RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("channel_id", channelId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("stream_id", streamId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("session_id", sessionId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(action, ruvia::model_string), RUVIA_OPTIONAL_FIELD(speed, std::int64_t), RUVIA_OPTIONAL_FIELD(pan, double), RUVIA_OPTIONAL_FIELD(tilt, double), RUVIA_OPTIONAL_FIELD(zoom, double));

RUVIA_MODEL(MediaPorts, RUVIA_OPTIONAL_FIELD(http, std::int64_t), RUVIA_OPTIONAL_FIELD(https, std::int64_t), RUVIA_OPTIONAL_FIELD(rtsp, std::int64_t), RUVIA_OPTIONAL_FIELD(rtsps, std::int64_t), RUVIA_OPTIONAL_FIELD(rtmp, std::int64_t), RUVIA_OPTIONAL_FIELD(rtmps, std::int64_t), RUVIA_OPTIONAL_FIELD(rtc, std::int64_t), RUVIA_OPTIONAL_FIELD(srt, std::int64_t));

RUVIA_MODEL(MediaCapabilities, RUVIA_OPTIONAL_FIELD(faac, bool), RUVIA_OPTIONAL_FIELD(ffmpeg, bool), RUVIA_OPTIONAL_FIELD(hls, bool), RUVIA_OPTIONAL_FIELD(mp4, bool), RUVIA_OPTIONAL_FIELD_NAME("rtp_proxy", rtpProxy, bool), RUVIA_OPTIONAL_FIELD(srt, bool), RUVIA_OPTIONAL_FIELD(sctp, bool), RUVIA_OPTIONAL_FIELD_NAME("web_rtc", webRtc, bool), RUVIA_OPTIONAL_FIELD(x264, bool), RUVIA_OPTIONAL_FIELD_NAME("video_stack", videoStack, bool), RUVIA_OPTIONAL_FIELD(tls, bool), RUVIA_OPTIONAL_FIELD(recording, bool));

RUVIA_MODEL(Health, RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD(service, ruvia::model_string), RUVIA_OPTIONAL_FIELD(enabled, bool), RUVIA_OPTIONAL_FIELD(started, bool), RUVIA_OPTIONAL_FIELD(error, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("media_ports", mediaPorts, MediaPorts), RUVIA_OPTIONAL_FIELD_NAME("media_capabilities", mediaCapabilities, MediaCapabilities));

RUVIA_MODEL(Channel, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("reported_name", reportedName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("custom_name", customName, ruvia::model_string), RUVIA_OPTIONAL_FIELD(manufacturer, ruvia::model_string), RUVIA_OPTIONAL_FIELD(online, bool), RUVIA_OPTIONAL_FIELD_NAME("ptz_type", ptzType, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("ptz_capable", ptzCapable, bool));

RUVIA_MODEL(Device, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("reported_name", reportedName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("custom_name", customName, ruvia::model_string), RUVIA_OPTIONAL_FIELD(manufacturer, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("remote_address", remoteAddress, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("remote_ip", remoteIp, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("remote_port", remotePort, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("registration_source", registrationSource, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("last_seen_at", lastSeenAt, ruvia::model_string), RUVIA_OPTIONAL_FIELD(online, bool), RUVIA_OPTIONAL_FIELD(channels, ruvia::model_boxed_array<Channel>));

RUVIA_MODEL(DeviceList, RUVIA_OPTIONAL_FIELD(items, ruvia::model_boxed_array<Device>));

RUVIA_MODEL(PlayUrls, RUVIA_OPTIONAL_FIELD_NAME("http_flv", httpFlv, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("ws_flv", wsFlv, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("http_ts", httpTs, ruvia::model_string), RUVIA_OPTIONAL_FIELD(hls, ruvia::model_string), RUVIA_OPTIONAL_FIELD(webrtc, ruvia::model_string), RUVIA_OPTIONAL_FIELD(rtsp, ruvia::model_string), RUVIA_OPTIONAL_FIELD(rtmp, ruvia::model_string));

RUVIA_MODEL(PreviewStart, RUVIA_OPTIONAL_FIELD(sent, bool), RUVIA_OPTIONAL_FIELD_NAME("session_id", sessionId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("channel_id", channelId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("stream_id", streamId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(ssrc, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("rtp_port", rtpPort, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("lease_timeout_seconds", leaseTimeoutSeconds, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("play_urls", playUrls, PlayUrls));

RUVIA_MODEL(PreviewStop, RUVIA_OPTIONAL_FIELD(stopped, bool), RUVIA_OPTIONAL_FIELD_NAME("session_id", sessionId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("stream_id", streamId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("bye_sent", byeSent, bool), RUVIA_OPTIONAL_FIELD_NAME("rtp_server_closed", rtpServerClosed, bool));

RUVIA_MODEL(Action, RUVIA_OPTIONAL_FIELD(sent, bool), RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("channel_id", channelId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(recording, bool));

RUVIA_MODEL(OperationResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string));

RUVIA_MODEL(HealthResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, Health));

RUVIA_MODEL(DeviceListResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, DeviceList));

RUVIA_MODEL(PreviewStartResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, PreviewStart));

RUVIA_MODEL(PreviewStopResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, PreviewStop));

RUVIA_MODEL(ActionResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, Action));

inline constexpr std::string_view kProjectionStream{ "iot:gb28181:projection" };
inline constexpr std::string_view kProjectionGroup{ "iot-engine:gb28181-projector" };
inline constexpr std::string_view kControlPrefix{ "iot:gb28181:control:worker:" };
inline constexpr std::string_view kControlGroup{ "iot-engine:gb28181-control" };
inline constexpr std::string_view kOwnerDeadlines{ "iot:gb28181:owner-deadlines" };
inline constexpr std::string_view kOwnerDeadlineSeedPrefix{ "iot:gb28181:owner-deadlines:seed:" };
inline constexpr std::string_view kDeviceDeadlineKind{ "device" };
inline constexpr std::string_view kStreamDeadlineKind{ "stream" };
inline constexpr std::string_view kOwnerPrefix{ "iot:gb28181:owner:" };
inline constexpr std::string_view kSessionOwnerPrefix{ "iot:gb28181:session-owner:" };
inline constexpr std::string_view kSessionDevicePrefix{ "iot:gb28181:session-device:" };
inline constexpr std::string_view kStreamDevicePrefix{ "iot:gb28181:stream-device:" };

inline std::string controlStream(std::size_t workerIndex, std::string_view instance) {
    return std::string(kControlPrefix) + std::string(instance) + ":" + std::to_string(workerIndex);
}

inline std::string projectionReceiptsChannel(const RedisChannelScope& scope, std::size_t workerIndex, std::string_view instance) {
    return scope.name({ "gb28181:projection-receipt:worker:", instance, ":", std::to_string(workerIndex) });
}

inline std::string ownerDeadlineSeedKey(std::string_view instance) {
    return std::string(kOwnerDeadlineSeedPrefix) + std::string(instance);
}

inline std::string ownerDeadlineMember(std::string_view kind, std::string_view aggregateId) {
    return std::string(kind) + ":" + std::string(aggregateId);
}

inline std::string replyChannel(const RedisChannelScope& scope, std::string_view requestId) {
    return scope.name({ "gb28181:reply:", requestId });
}

inline std::string resultKey(std::string_view requestId) {
    return "iot:gb28181:result:" + std::string(requestId);
}

inline std::string cancelKey(std::string_view requestId) {
    return "iot:gb28181:cancel:" + std::string(requestId);
}

inline std::string ownerKey(std::string_view deviceId) {
    return std::string(kOwnerPrefix) + std::string(deviceId);
}

inline std::string sessionOwnerKey(std::string_view sessionId) {
    return std::string(kSessionOwnerPrefix) + std::string(sessionId);
}

inline std::string sessionDeviceKey(std::string_view sessionId) {
    return std::string(kSessionDevicePrefix) + std::string(sessionId);
}

inline std::string streamDeviceKey(std::string_view streamId) {
    return std::string(kStreamDevicePrefix) + std::string(streamId);
}

inline std::string projectionDoneKey(std::string_view projectionId) {
    return "iot:gb28181:projection:done:" + std::string(projectionId);
}

inline std::string projectionSentKey(std::string_view projectionId) {
    return "iot:gb28181:projection:sent:" + std::string(projectionId);
}

} // namespace service::message::gb28181
