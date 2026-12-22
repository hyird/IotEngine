#pragma once

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <optional>
#include <string>
#include <unordered_set>
#include <vector>

#include <ruvia/json_value.h>
#include <ruvia/model_containers.h>
#include <ruvia/model_schema.h>

#include "service/common/http/http.h"
#include "service/utils/network.h"

namespace service::vpn {

inline constexpr auto kDefaultPage = RUVIA_DEFAULT(1){};
inline constexpr auto kDefaultPageSize = RUVIA_DEFAULT(20){};

inline bool validVpnNodeSelection(const ruvia::model_array<ruvia::model_string>& values) {
    std::unordered_set<std::string> unique;
    for (const auto& value : values) {
        std::string id(value.view());
        std::transform(id.begin(), id.end(), id.begin(), [](unsigned char c) {
            return static_cast<char>(std::tolower(c));
        });
        if (!unique.insert(std::move(id)).second) {
            return false;
        }
    }
    return true;
}

RUVIA_MODEL(VpnDesktopDevice, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(imei, ruvia::model_string), RUVIA_REQUIRED_FIELD(virtualCidrs, ruvia::json_value), RUVIA_REQUIRED_FIELD(assignedIpv4, ruvia::model_string), RUVIA_REQUIRED_FIELD(online, bool));

RUVIA_MODEL(
    VpnDesktopConfig,
    RUVIA_REQUIRED_FIELD(peerId, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(name, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(publicKey, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(networkEnabled, bool),
    RUVIA_REQUIRED_FIELD(assignedIpv4, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(hubPublicKey, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(hubEndpoint, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(hubListenPort, std::int32_t),
    RUVIA_REQUIRED_FIELD(mtu, std::int32_t),
    RUVIA_REQUIRED_FIELD(persistentKeepalive, std::int32_t),
    RUVIA_REQUIRED_FIELD(configRevision, std::int64_t),
    RUVIA_REQUIRED_FIELD(edgeNodeIds, ruvia::model_array<ruvia::model_string>),
    RUVIA_REQUIRED_FIELD(allowedRoutes, ruvia::model_array<ruvia::model_string>),
    RUVIA_REQUIRED_FIELD(edgeAddresses, ruvia::model_array<ruvia::model_string>)
);
RUVIA_MODEL(VpnIdParams, RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID("VPN ID 必须是 UUID")));
RUVIA_MODEL(VpnListQuery, RUVIA_OPTIONAL_FIELD(page, std::int64_t, decltype(kDefaultPage), RUVIA_MIN(1, "page 必须大于 0")), RUVIA_OPTIONAL_FIELD_NAME("pageSize", pageSize, std::int64_t, decltype(kDefaultPageSize), RUVIA_MIN(1, "pageSize 必须在 1 - 100 之间"), RUVIA_MAX(100, "pageSize 必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD(keyword, ruvia::model_string), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("VPN 状态无效", "enabled", "disabled")));
RUVIA_MODEL(VpnRoutePatchBody, RUVIA_OPTIONAL_FIELD(targetCidr, ruvia::model_string, RUVIA_MAX_BYTES(18, "targetCidr 长度超出限制")), RUVIA_OPTIONAL_FIELD(lanInterface, ruvia::model_string, RUVIA_MAX_BYTES(64, "lanInterface 长度超出限制")), RUVIA_OPTIONAL_FIELD(mode, ruvia::model_string, RUVIA_MAX_BYTES(32, "mode 长度超出限制")), RUVIA_OPTIONAL_FIELD(enabled, bool), RUVIA_OPTIONAL_FIELD(virtualCidr, ruvia::model_string, RUVIA_MAX_BYTES(18, "virtualCidr 长度超出限制")));
RUVIA_MODEL(VpnPeerBody, RUVIA_OPTIONAL_FIELD(networkId, ruvia::model_string, RUVIA_UUID("networkId 必须是 UUID")), RUVIA_REQUIRED_FIELD(peerType, ruvia::model_string, RUVIA_MIN_BYTES(1, "peerType 不能为空"), RUVIA_MAX_BYTES(16, "peerType 长度超出限制")), RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_MIN_BYTES(1, "name 不能为空"), RUVIA_MAX_BYTES(100, "name 长度超出限制")), RUVIA_OPTIONAL_FIELD(publicKey, ruvia::model_string, RUVIA_MAX_BYTES(64, "publicKey 长度超出限制")), RUVIA_OPTIONAL_FIELD(edgeNodeId, ruvia::model_string, RUVIA_UUID("edgeNodeId 必须是 UUID")), RUVIA_OPTIONAL_FIELD(allowedRoutes, ruvia::model_array<ruvia::model_string>, RUVIA_MAX(64, "Peer 最多授权 64 条路由")));
RUVIA_MODEL(VpnDesktopPeerBody, RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_MIN_BYTES(1, "name 不能为空"), RUVIA_MAX_BYTES(100, "name 长度超出限制")), RUVIA_REQUIRED_FIELD(publicKey, ruvia::model_string, RUVIA_MIN_BYTES(1, "publicKey 不能为空"), RUVIA_MAX_BYTES(64, "publicKey 长度超出限制")), RUVIA_REQUIRED_FIELD(edgeNodeIds, ruvia::model_array<ruvia::model_string>, RUVIA_MAX(64, "最多选择 64 个节点"), RUVIA_EACH(RUVIA_UUID("Edge 节点 ID 必须为 UUID")), RUVIA_CUSTOM(validVpnNodeSelection, "Edge 节点 ID 必须为不重复的 UUID")));
RUVIA_MODEL(VpnDesktopSelectionBody, RUVIA_REQUIRED_FIELD(edgeNodeIds, ruvia::model_array<ruvia::model_string>, RUVIA_MAX(64, "最多选择 64 个节点"), RUVIA_EACH(RUVIA_UUID("Edge 节点 ID 必须为 UUID")), RUVIA_CUSTOM(validVpnNodeSelection, "Edge 节点 ID 必须为不重复的 UUID")));

inline std::optional<std::string> optionalVpnText(const std::optional<ruvia::model_string>& value) {
    return value ? std::optional<std::string>(value->view()) : std::nullopt;
}

inline std::vector<std::string> normalizeVpnNodeIds(const ruvia::model_array<ruvia::model_string>& values) {
    std::vector<std::string> result;
    result.reserve(values.size());
    for (const auto& value : values) {
        auto& id = result.emplace_back(value.view());
        std::transform(id.begin(), id.end(), id.begin(), [](unsigned char c) {
            return static_cast<char>(std::tolower(c));
        });
    }
    std::sort(result.begin(), result.end());
    return result;
}
} // namespace service::vpn
