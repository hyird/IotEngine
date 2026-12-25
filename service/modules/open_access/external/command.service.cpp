#include "service/modules/open_access/external/command.service.h"

#include <string_view>
#include <utility>

#include "service/common/http/http.h"
#include "service/modules/command/command.service.h"
#include "service/modules/open_access/log/log.service.h"
#include "service/modules/open_access/open_access.error.h"

namespace service::open_access {

ruvia::task<service::common::Result<service::command::DeviceCommandCreateDto>> ExternalCommandService::create(
    service::middleware::RequestContext& c,
    const AccessSession& session,
    const service::command::DeviceCommandBody& body
) {
    const auto id = body.get<"deviceId">() ? body.get<"deviceId">()->view() : std::string_view{};
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "设备 ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    if (!session.allowsDevice(id)) {
        co_return service::common::err(kForbiddenErrorCode, "AccessKey 无权控制该设备", 403);
    }
    auto result = co_await service::command::CommandService::createExternal(c, id, body, session.id);
    if (!result) {
        co_return result;
    }
    co_await AccessLogService::audit(c, "command", session, id);
    co_return result;
}

} // namespace service::open_access
