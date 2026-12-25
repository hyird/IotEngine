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
    channels.push_back({ "snapshot", { std::string(message::live::topic::kGb28181) }, [](middleware::RequestContext& request) -> ruvia::task<service::common::Result<std::string>> {
                            if (auto allowed = co_await middleware::requirePermission(request, "iot:gb28181:query"); !allowed) {
                                co_return service::common::err(std::move(allowed.error()));
                            }
                            auto devices = co_await Gb28181Service::devices(request);
                            if (!devices) {
                                co_return service::common::err(std::move(devices.error()));
                            }
                            co_return ruvia::to_json(common::ok<GbDeviceListResponse>(std::move(*devices)));
                        },
                         {} });
    return channels;
}

} // namespace service::gb28181
