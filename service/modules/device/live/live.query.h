#pragma once

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/middleware/live/live.channel.h"
#include "service/middleware/live/live.collection.h"
#include "service/middleware/live/live.stream.h"
#include "service/middleware/request_context.h"
#include "service/modules/command/command.types.h"
#include "service/modules/device/device.types.h"

namespace service::device {

// The request coroutine owns this query until serveLiveDynamic has stopped using its channels.
class DeviceLiveQuery final {
  public:
    ruvia::task<void> serve(ruvia::stream_context& c, const DeviceEventsQuery& events) &;

    static ruvia::task<service::common::Result<void>> updateScope(service::middleware::RequestContext& request, std::string_view sessionId, const DeviceEventsScopeBody& body);

  private:
    std::vector<service::middleware::LiveChannel> channels(std::string_view debugDeviceId, std::string_view commandIds, std::optional<DevicePageDataDto>* firstPage = nullptr);

    service::middleware::LiveCollection devices_;
    service::middleware::LiveCollection realtime_;
    std::unique_ptr<common::LiveSubscription> subscription_;
    std::string debugDeviceId_;
    std::string commandIds_;
    service::message::live::ChangeSet::Ids commandDevices_;
};

class ModbusDeviceLiveQuery final {
  public:
    static ruvia::task<void> serve(ruvia::stream_context& c, const ModbusDevicesQuery& query);
    static ruvia::task<void> serveCommands(ruvia::stream_context& c, const service::command::ModbusCommandEventsQuery& query);
};

} // namespace service::device
