#pragma once

#include <optional>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/command/command.types.h"

namespace service::command {

class CommandService final {
  public:
    static ruvia::task<service::common::Result<DeviceCommandCreateDto>> create(
        service::middleware::RequestContext& context,
        std::string_view deviceId,
        const SubmitCommandBody& body
    );

    static ruvia::task<service::common::Result<DeviceCommandCreateDto>> createExternal(
        service::middleware::RequestContext& context,
        std::string_view deviceId,
        const DeviceCommandBody& body,
        std::string_view accessKeyId
    );

    // 设备事件流 commands 频道：按 ID 批量读取命令状态，统一校验设备操作权限。
    static ruvia::task<service::common::Result<DeviceCommandStatusesDto>> statuses(
        service::middleware::RequestContext& context,
        std::string_view ids
    );

    // 只读取已通过可见性校验的设备。未配置目录和显式配置空 MQTT 命令数组是不同结果。
    static ruvia::task<std::optional<ruvia::model_boxed_array<DeviceCommandOperationDto>>> operations(
        service::middleware::RequestContext& context,
        std::string_view deviceId
    );
};

} // namespace service::command
