#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "service/features/gb28181/device/device.protocol.h"
#include "service/features/gb28181/sip/sip.transport.h"

namespace service::gb28181::sip::detail {

[[nodiscard]] std::string peerToString(const SipServer::SipPeer& peer);
[[nodiscard]] const char* transportName(SipServer::SipTransport transport);
[[nodiscard]] bool samePeer(const SipServer::SipPeer& expected, const SipServer::SipPeer& actual);
[[nodiscard]] bool withinControlWindow(const SipServer::Control* control, std::uint64_t generation);
[[nodiscard]] std::string compactForLog(std::string_view value, std::size_t limit = 512);
[[nodiscard]] std::string routeUnavailableReason(const std::optional<device::DeviceRouteSnapshot>& route);
[[nodiscard]] std::string escapeXmlText(std::string_view value);
[[nodiscard]] std::string makeToken(const char* prefix);
[[nodiscard]] std::string ptzCommand(const std::string& action, uint8_t speed);

} // namespace service::gb28181::sip::detail
