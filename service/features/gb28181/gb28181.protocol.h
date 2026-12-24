#pragma once

#include <string>
#include <string_view>
#include <utility>

#include <ruvia/model_containers.h>
#include <ruvia/model_json.h>
#include <ruvia/model_scalars.h>

#include "service/common/gb28181/gb28181.message.h"
#include "service/common/types/timestamp.h"
#include "service/features/gb28181/device/device.types.h"
#include "service/features/gb28181/media/media.types.h"
#include "service/features/gb28181/sip/sip.types.h"

namespace service::gb28181::control_protocol {

inline std::pair<std::string, std::string> splitRemoteAddress(std::string_view address) {
    if (address.starts_with('[')) {
        const auto end = address.find(']');
        if (end != std::string_view::npos) {
            auto port = end + 1 < address.size() && address[end + 1] == ':'
                ? std::string(address.substr(end + 2))
                : std::string{};
            return { std::string(address.substr(1, end - 1)), std::move(port) };
        }
    }
    const auto colon = address.rfind(':');
    if (colon == std::string_view::npos || address.find(':') != colon) {
        return { std::string(address), {} };
    }
    return { std::string(address.substr(0, colon)),
             std::string(address.substr(colon + 1)) };
}

inline service::message::gb28181::MediaPorts mediaPortsJson(const media::MediaServerPorts& ports) {
    service::message::gb28181::MediaPorts result;
    result.set<"http">(ports.http)
        .set<"https">(ports.https)
        .set<"rtsp">(ports.rtsp)
        .set<"rtsps">(ports.rtsps)
        .set<"rtmp">(ports.rtmp)
        .set<"rtmps">(ports.rtmps)
        .set<"rtc">(ports.rtc)
        .set<"srt">(ports.srt);
    return result;
}

inline service::message::gb28181::MediaCapabilities mediaCapabilitiesJson(
    const media::MediaCapabilities& capabilities
) {
    service::message::gb28181::MediaCapabilities result;
    result.set<"faac">(capabilities.faac)
        .set<"ffmpeg">(capabilities.ffmpeg)
        .set<"hls">(capabilities.hls)
        .set<"mp4">(capabilities.mp4)
        .set<"rtpProxy">(capabilities.rtpProxy)
        .set<"srt">(capabilities.srt)
        .set<"sctp">(capabilities.sctp)
        .set<"webRtc">(capabilities.webRtc)
        .set<"x264">(capabilities.x264)
        .set<"videoStack">(capabilities.videoStack)
        .set<"tls">(capabilities.tls)
        .set<"recording">(capabilities.recording);
    return result;
}

inline service::message::gb28181::Channel channelJson(const device::Channel& channel) {
    service::message::gb28181::Channel result;
    result.set<"id">(channel.id)
        .set<"name">(channel.displayName())
        .set<"reportedName">(channel.name)
        .set<"customName">(channel.customName)
        .set<"manufacturer">(channel.manufacturer)
        .set<"online">(channel.online)
        .set<"ptzType">(channel.ptzType)
        .set<"ptzCapable">(channel.ptzType > 0);
    return result;
}

inline service::message::gb28181::Device deviceJson(const device::Device& device) {
    const auto [remoteIp, remotePort] = control_protocol::splitRemoteAddress(device.remoteAddress);
    ruvia::model_boxed_array<service::message::gb28181::Channel> channels;
    for (const auto& channel : device.channels) {
        channels.emplace_back(channelJson(channel));
    }

    service::message::gb28181::Device result;
    result.set<"id">(device.id)
        .set<"name">(device.displayName())
        .set<"reportedName">(device.name)
        .set<"customName">(device.customName)
        .set<"manufacturer">(device.manufacturer)
        .set<"remoteAddress">(device.remoteAddress)
        .set<"remoteIp">(remoteIp)
        .set<"remotePort">(remotePort)
        .set<"registrationSource">(device.registrationSource)
        .set<"lastSeenAt">(service::common::utcTimestamp(device.lastSeen))
        .set<"online">(device.online)
        .set<"channels">(std::move(channels));
    return result;
}

inline service::message::gb28181::PreviewStart previewStart(const sip::SipPreviewStartResult& value) {
    service::message::gb28181::PlayUrls urls;
    urls.set<"httpFlv">(value.playUrls.httpFlv)
        .set<"wsFlv">(value.playUrls.wsFlv)
        .set<"httpTs">(value.playUrls.httpTs)
        .set<"hls">(value.playUrls.hls)
        .set<"webrtc">(value.playUrls.webRtc)
        .set<"rtsp">(value.playUrls.rtsp)
        .set<"rtmp">(value.playUrls.rtmp);
    service::message::gb28181::PreviewStart preview;
    preview.set<"sent">(true)
        .set<"sessionId">(value.sessionId)
        .set<"deviceId">(value.deviceId)
        .set<"channelId">(value.channelId)
        .set<"streamId">(value.streamId)
        .set<"ssrc">(value.ssrc)
        .set<"rtpPort">(value.rtpPort)
        .set<"leaseTimeoutSeconds">(value.leaseTimeoutSeconds)
        .set<"playUrls">(std::move(urls));
    return preview;
}

inline service::message::gb28181::PreviewStop previewStop(const sip::SipPreviewStopResult& value) {
    service::message::gb28181::PreviewStop preview;
    preview.set<"stopped">(true)
        .set<"sessionId">(value.sessionId)
        .set<"streamId">(value.streamId)
        .set<"byeSent">(value.byeSent)
        .set<"rtpServerClosed">(value.rtpServerClosed);
    return preview;
}

} // namespace service::gb28181::control_protocol
