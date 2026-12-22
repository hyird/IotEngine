#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/device/device.types.h"

namespace service::device {

// 命令状态与可写命令目录归 command 模块。详情与事件查询只使用当前 Worker 注入的端口。
struct DeviceCommandPort final {
    ruvia::task<DeviceCommandStatusesDto> (*statuses)(service::middleware::RequestContext&, std::string_view commandIds) = nullptr;
    ruvia::task<void> (*fillOperations)(service::middleware::RequestContext&, const DeviceItems&, std::optional<std::string_view> onlyDevice) = nullptr;
};

const DeviceCommandPort& deviceCommandPort(service::middleware::RequestContext& c);

class DeviceQueryService final {
  public:
    enum class RealtimeView : std::uint8_t {
        Devices,
        ModbusGateway,
    };

    // `onlyIds` re-reads just those devices through the same scoped query (live
    // updates), so rows keep exactly the snapshot row shape.
    static ruvia::task<DevicePageDataDto> list(service::middleware::RequestContext& c, const std::vector<std::string>* onlyIds = nullptr);

    static ruvia::task<DeviceRealtimePageDto> realtime(service::middleware::RequestContext& c, const std::vector<std::string>* onlyIds = nullptr, RealtimeView view = RealtimeView::Devices);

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

    static ruvia::task<DeviceItemDto> detail(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<ruvia::model_boxed_array<ModbusPoint>> modbusPoints(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<ruvia::model_boxed_array<DeviceOptionDto>> options(service::middleware::RequestContext& c);
};

} // namespace service::device
