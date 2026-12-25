#pragma once

#include <algorithm>
#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/gb28181/gb28181.port.h"
#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/gb28181/gb28181.types.h"

namespace service::gb28181 {

class Gb28181Service final {
  public:
    [[nodiscard]] static ruvia::task<service::common::Result<GbHealthDto>> health(service::middleware::RequestContext& c);
    [[nodiscard]] static ruvia::task<service::common::Result<GbDeviceListDto>> devices(service::middleware::RequestContext& c);
    static ruvia::task<service::common::Result<void>> queryCatalog(service::middleware::RequestContext& c, std::string_view deviceId);
    static ruvia::task<service::common::Result<void>> renameDevice(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view name);
    static ruvia::task<service::common::Result<void>> renameChannel(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId, std::string_view name);
    static ruvia::task<service::common::Result<void>> ptz(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId, std::string_view action, std::uint8_t speed);
    static ruvia::task<service::common::Result<void>> ptzPosition(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId, double pan, double tilt, double zoom);
    static ruvia::task<service::common::Result<GbPreviewStartDto>> startPreview(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view channelId);
    static ruvia::task<service::common::Result<GbPreviewStopDto>> stopPreview(service::middleware::RequestContext& c, std::string_view sessionId);
    static ruvia::task<service::common::Result<void>> renewPreview(service::middleware::RequestContext& c, std::string_view sessionId);
    static ruvia::task<service::common::Result<bool>> recording(service::middleware::RequestContext& c, std::string_view streamId);
    static ruvia::task<service::common::Result<void>> startRecording(service::middleware::RequestContext& c, std::string_view streamId);
    static ruvia::task<service::common::Result<void>> stopRecording(service::middleware::RequestContext& c, std::string_view streamId);
};

// Proxies player requests under /media to the process-local ZLMediaKit HTTP
// listener through the worker's "gb-media" client.  Playback is authorized by
// the signed play token, which ZLMediaKit verifies for every play request.
class MediaProxyService final {
  public:
    static service::common::Result<bool> mediaStarted(const service::common::Gb28181ControlPort& control, ruvia::stream_context& c);

    static bool allowedTarget(std::string_view method, std::string_view path) noexcept {
        if (method == "POST") {
            return path == "/index/api/webrtc";
        }
        if (method != "GET" || !path.starts_with("/rtp/") ||
            path.find("..") != std::string_view::npos) {
            return false;
        }
        return std::ranges::none_of(path, [](unsigned char character) {
            return character <= 0x20U || character == 0x7FU || character == '\\' ||
                character == '%' || character == '?' || character == '#';
        });
    }

    // HLS child URLs carry the playlist's play token.
    static std::string rewriteHlsPlaylist(std::string_view playlist, std::string_view query) {
        if (query.empty()) {
            return std::string(playlist);
        }
        std::string output;
        output.reserve(playlist.size() + query.size() * 8U);
        while (!playlist.empty()) {
            const auto end = playlist.find('\n');
            auto line =
                end == std::string_view::npos ? playlist : playlist.substr(0, end);
            const auto carriage = line.ends_with('\r');
            if (carriage) {
                line.remove_suffix(1);
            }
            if (!line.empty() && !line.starts_with('#')) {
                output.append(line);
                output.push_back(line.find('?') == std::string_view::npos ? '?' : '&');
                output.append(query);
            } else {
                output.append(line);
            }
            if (carriage) {
                output.push_back('\r');
            }
            if (end == std::string_view::npos) {
                break;
            }
            output.push_back('\n');
            playlist.remove_prefix(end + 1);
        }
        return output;
    }

    static ruvia::task<service::common::Result<void>> forward(ruvia::stream_context& context);
};

} // namespace service::gb28181
