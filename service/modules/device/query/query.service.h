#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/device.types.h"

namespace service::device {

struct MqttPointBinding final {
    bool readable;
    bool acceptsLegacyCommand;
};

using MqttPointBindings = std::map<std::string, MqttPointBinding, std::less<>>;

class DeviceQueryService final {
  public:
    enum class RealtimeView : std::uint8_t {
        Devices,
        ModbusGateway,
    };

    // `onlyIds` re-reads just those devices through the same scoped query (live
    // updates), so rows keep exactly the snapshot row shape.
    static ruvia::task<service::common::Result<DevicePageDataDto>> list(service::middleware::RequestContext& c, const std::vector<std::string>* onlyIds = nullptr, common::LiveSubscription* subscription = nullptr);

    static ruvia::task<service::common::Result<DeviceRealtimePageDto>> realtime(service::middleware::RequestContext& c, const std::vector<std::string>* onlyIds, RealtimeView view, common::LiveSubscription& subscription);

    // Devices whose list/realtime rows show data of the given links, protocol
    // configurations, edge nodes or groups (including descendants of a group:
    // shared access inherits down the tree). Visibility is checked afterwards
    // by the scoped list query.
    static ruvia::task<std::vector<std::string>> devicesReferencing(
        service::middleware::RequestContext& c,
        const std::vector<std::string>& linkIds,
        const std::vector<std::string>& protocolConfigIds,
        const std::vector<std::string>& edgeNodeIds,
        const std::vector<std::string>& groupIds
    );

    // 仅网关点位视图需要同时收集 MQTT 上报和旧版控制映射。
    static ruvia::task<service::common::Result<DeviceItemDto>> load(service::middleware::RequestContext& c, std::string_view id, MqttPointBindings* bindings);

    static ruvia::task<service::common::Result<ruvia::model_boxed_array<DeviceOptionDto>>> options(service::middleware::RequestContext& c);
};

} // namespace service::device
