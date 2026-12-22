#include "service/modules/gb28181/live/live.query.h"

#include <string>
#include <utility>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/middleware/permission.h"
#include "service/modules/gb28181/gb28181.service.h"

namespace service::gb28181 {

std::vector<middleware::LiveChannel> GbDeviceLiveQuery::channels() {
    std::vector<middleware::LiveChannel> channels;
    channels.push_back({ "snapshot", { std::string(message::live::topic::kGb28181) }, [](middleware::RequestContext& request) -> ruvia::task<std::string> {
                            co_await middleware::requirePermission(request, "iot:gb28181:query");
                            auto devices = co_await Gb28181Service::devices(request);
                            co_return middleware::modelJson(common::ok<GbDeviceListResponse>(std::move(devices)));
                        },
                         {} });
    return channels;
}

} // namespace service::gb28181
