#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "service/features/vpn/firewall/firewall.types.h"

namespace service::vpn::firewall {

Result render(std::string_view interfaceName, const std::vector<ClientAccess>& clients, std::string& script);

#ifdef __linux__
bool runNft(const std::vector<std::string>& arguments, std::optional<std::string_view> stdinContent = std::nullopt);
#endif

Result apply(std::string_view interfaceName, const std::vector<ClientAccess>& clients);

} // namespace service::vpn::firewall
