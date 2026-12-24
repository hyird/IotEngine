#pragma once

#include <cstdint>
#include <string>
#include <variant>

#include <ruvia/model_json.h>

namespace service::message::gb28181 {

enum class Operation {
    Catalog,
    RenameDevice,
    RenameChannel,
    PreviewStart,
    PreviewStop,
    PreviewHeartbeat,
    Ptz,
    PtzPosition,
    Recording,
    RecordingStart,
    RecordingStop
};

// Identifiers and parameters are owned across Worker boundaries. Even viewer
// and stream commands carry the exact device that passed the resource ACL.
struct ControlRequest final {
    Operation operation;
    std::string deviceId;
    std::string channelId;
    std::string sessionId;
    std::string streamId;
    std::string name;
    std::string action;
    std::uint8_t speed{};
    double pan{};
    double tilt{};
    double zoom{};
};

RUVIA_MODEL(MediaPorts, RUVIA_OPTIONAL_FIELD(http, std::int64_t), RUVIA_OPTIONAL_FIELD(https, std::int64_t), RUVIA_OPTIONAL_FIELD(rtsp, std::int64_t), RUVIA_OPTIONAL_FIELD(rtsps, std::int64_t), RUVIA_OPTIONAL_FIELD(rtmp, std::int64_t), RUVIA_OPTIONAL_FIELD(rtmps, std::int64_t), RUVIA_OPTIONAL_FIELD(rtc, std::int64_t), RUVIA_OPTIONAL_FIELD(srt, std::int64_t));

RUVIA_MODEL(MediaCapabilities, RUVIA_OPTIONAL_FIELD(faac, bool), RUVIA_OPTIONAL_FIELD(ffmpeg, bool), RUVIA_OPTIONAL_FIELD(hls, bool), RUVIA_OPTIONAL_FIELD(mp4, bool), RUVIA_OPTIONAL_FIELD_NAME("rtp_proxy", rtpProxy, bool), RUVIA_OPTIONAL_FIELD(srt, bool), RUVIA_OPTIONAL_FIELD(sctp, bool), RUVIA_OPTIONAL_FIELD_NAME("web_rtc", webRtc, bool), RUVIA_OPTIONAL_FIELD(x264, bool), RUVIA_OPTIONAL_FIELD_NAME("video_stack", videoStack, bool), RUVIA_OPTIONAL_FIELD(tls, bool), RUVIA_OPTIONAL_FIELD(recording, bool));

RUVIA_MODEL(Health, RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD(service, ruvia::model_string), RUVIA_OPTIONAL_FIELD(enabled, bool), RUVIA_OPTIONAL_FIELD(started, bool), RUVIA_OPTIONAL_FIELD(error, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("media_ports", mediaPorts, MediaPorts), RUVIA_OPTIONAL_FIELD_NAME("media_capabilities", mediaCapabilities, MediaCapabilities));

RUVIA_MODEL(Channel, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("reported_name", reportedName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("custom_name", customName, ruvia::model_string), RUVIA_OPTIONAL_FIELD(manufacturer, ruvia::model_string), RUVIA_OPTIONAL_FIELD(online, bool), RUVIA_OPTIONAL_FIELD_NAME("ptz_type", ptzType, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("ptz_capable", ptzCapable, bool));

RUVIA_MODEL(Device, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("reported_name", reportedName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("custom_name", customName, ruvia::model_string), RUVIA_OPTIONAL_FIELD(manufacturer, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("remote_address", remoteAddress, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("remote_ip", remoteIp, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("remote_port", remotePort, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("registration_source", registrationSource, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("last_seen_at", lastSeenAt, ruvia::model_string), RUVIA_OPTIONAL_FIELD(online, bool), RUVIA_OPTIONAL_FIELD(channels, ruvia::model_boxed_array<Channel>));

RUVIA_MODEL(DeviceList, RUVIA_OPTIONAL_FIELD(items, ruvia::model_boxed_array<Device>));

RUVIA_MODEL(PlayUrls, RUVIA_OPTIONAL_FIELD_NAME("http_flv", httpFlv, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("ws_flv", wsFlv, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("http_ts", httpTs, ruvia::model_string), RUVIA_OPTIONAL_FIELD(hls, ruvia::model_string), RUVIA_OPTIONAL_FIELD(webrtc, ruvia::model_string), RUVIA_OPTIONAL_FIELD(rtsp, ruvia::model_string), RUVIA_OPTIONAL_FIELD(rtmp, ruvia::model_string));

RUVIA_MODEL(PreviewStart, RUVIA_OPTIONAL_FIELD(sent, bool), RUVIA_OPTIONAL_FIELD_NAME("session_id", sessionId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("channel_id", channelId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("stream_id", streamId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(ssrc, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("rtp_port", rtpPort, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("lease_timeout_seconds", leaseTimeoutSeconds, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("play_urls", playUrls, PlayUrls));

RUVIA_MODEL(PreviewStop, RUVIA_OPTIONAL_FIELD(stopped, bool), RUVIA_OPTIONAL_FIELD_NAME("session_id", sessionId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("stream_id", streamId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("bye_sent", byeSent, bool), RUVIA_OPTIONAL_FIELD_NAME("rtp_server_closed", rtpServerClosed, bool));

using ControlResult = std::variant<std::monostate, PreviewStart, PreviewStop, bool>;

} // namespace service::message::gb28181
