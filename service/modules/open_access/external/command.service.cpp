#include "service/modules/open_access/external/command.service.h"

#include <string_view>

#include "service/common/http/http.h"
#include "service/modules/command/command.service.h"
#include "service/modules/open_access/log/log.service.h"
#include "service/modules/open_access/open_access.error.h"

namespace service::open_access {

ruvia::task<service::command::DeviceCommandCreateDto> ExternalCommandService::create(ruvia::context& c, const AccessSession& session, const service::command::DeviceCommandBody& body) {
    const auto id = body.get<"deviceId">() ? body.get<"deviceId">()->view() : std::string_view{};
    service::common::requireUuid(kInvalidRequestErrorCode, id, "设备 ID 无效");
    if (!session.allowsDevice(id)) {
        service::common::fail(kForbiddenErrorCode, "AccessKey 无权控制该设备", 403);
    }
    auto result = co_await service::command::CommandService::createExternal(c, id, body, session.id);
    co_await AccessLogService::audit(c, "command", session, id);
    co_return result;
}

} // namespace service::open_access
