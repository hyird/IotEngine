#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/link/link.types.h"

namespace service::link {

struct PublicIpCache final {
    std::string ip;
    std::chrono::steady_clock::time_point cachedAt{};
};

class LinkService final {
  public:
    static ruvia::task<LinkPageDataDto> list(
        service::middleware::RequestContext& c,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string> keyword,
        std::optional<std::string> mode,
        std::optional<std::string> protocol,
        std::optional<std::string> status
    );

    // Links among `ids` that pass the list filters, in the list row shape (live updates).
    static ruvia::task<ruvia::model_boxed_array<LinkItemDto>> listByIds(
        service::middleware::RequestContext& c,
        const std::vector<std::string>& ids,
        std::optional<std::string> keyword,
        std::optional<std::string> mode,
        std::optional<std::string> protocol,
        std::optional<std::string> status
    );

    // Links used by the given devices (deleted ones included): edge links are
    // listed only while a device uses them, so device changes alter their visibility.
    static ruvia::task<std::vector<std::string>> linksOfDevices(
        service::middleware::RequestContext& c,
        const std::vector<std::string>& deviceIds
    );

    static ruvia::task<LinkItemDto> detail(service::middleware::RequestContext& c, std::string_view id);

    static LinkEnumsDto enums();

    // 客户端、请求和缓存均由接入请求的 Service Worker 持有。
    static ruvia::task<std::string> publicIp(service::middleware::RequestContext& c);

    static ruvia::task<void> create(service::middleware::RequestContext& c, const SaveLinkBody& body);

    static ruvia::task<ruvia::model_boxed_array<service::debug::DebugAcquisitionDto>> debugPackets(
        service::middleware::RequestContext& c,
        std::string_view id
    );

    static ruvia::task<void> setDebug(service::middleware::RequestContext& c, std::string_view id, bool enabled);
    // 已授权的调试订阅保活时续租；租约已清除（调试已关闭）时不重新建立。
    static ruvia::task<void> extendDebugLease(ruvia::context& c, std::string_view id);
    static ruvia::task<void> update(service::middleware::RequestContext& c, std::string_view id, const SaveLinkBody& body);
    static ruvia::task<void> remove(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<std::string> configureDeviceEndpoint(
        service::middleware::RequestContext& c,
        ruvia::db_transaction& tx,
        const SaveLinkBody& body,
        std::string_view deviceId = {}
    );
    static ruvia::task<void> retireUnusedDeviceEndpoint(
        service::middleware::RequestContext& c,
        ruvia::db_transaction& tx,
        std::string_view id
    );

    static std::string mqttPasswordAad(std::string_view linkId, std::string_view targetId) {
        return "link:mqtt_password:" + std::string(linkId) + ":" + std::string(targetId);
    }

    static std::map<std::string, std::string, std::less<>> extractStoredMqttPasswords(std::string_view endpointJson);
    static ruvia::model_boxed_array<LinkTargetDto> loadTargetsFromJson(const ruvia::json_value& parsed, const entities::LinkRuntimeRecord& runtime);
    static std::string serializeTargets(
        const ruvia::model_array<LinkTargetBody>& targets,
        std::string_view masterKey,
        std::string_view linkId,
        const std::map<std::string, std::string, std::less<>>* existingPasswords = nullptr
    );
    static std::string serializeEndpoint(
        std::string_view mode,
        std::string_view ip,
        std::int64_t port,
        const ruvia::model_array<LinkTargetBody>& targets,
        std::string_view masterKey,
        std::string_view linkId,
        const std::map<std::string, std::string, std::less<>>* existingPasswords = nullptr
    );
};

} // namespace service::link
