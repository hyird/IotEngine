#pragma once

#include <optional>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/command/command.types.h"
#include "service/modules/device/device.types.h"

namespace service::command {

class CommandService final {
  public:
    static ruvia::task<service::device::DeviceCommandCreateDto> create(
        service::middleware::RequestContext& context,
        std::string_view deviceId,
        const SubmitCommandBody& body
    );

    static ruvia::task<service::device::DeviceCommandCreateDto> createExternal(
        ruvia::context& context,
        std::string_view deviceId,
        const service::device::DeviceCommandBody& body,
        std::string_view accessKeyId
    );

    // 设备事件流 commands 频道：按 ID 批量读取命令状态，统一校验设备操作权限。
    static ruvia::task<service::device::DeviceCommandStatusesDto> statuses(
        service::middleware::RequestContext& context,
        std::string_view ids
    );

    // 设备详情的可写命令目录：按设备模型中的可写要素与 MQTT 控制消息生成命令操作。
    static ruvia::task<void> fillOperations(
        service::middleware::RequestContext& c,
        const service::device::DeviceItems& items,
        std::optional<std::string_view> onlyDevice
    );
};

} // namespace service::command
