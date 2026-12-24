#include "service/features/gb28181/control/control_port.h"

#include "service/features/gb28181/control/command_dispatcher.h"
#include "service/features/gb28181/query/status_query.h"

namespace service::gb28181 {

common::Gb28181ControlPort controlPort() {
    return {
        .health = &StatusQuery::health,
        .devices = &StatusQuery::devices,
        .mediaStarted = &StatusQuery::mediaStarted,
        .sessionDevice = &StatusQuery::sessionDevice,
        .streamDevice = &StatusQuery::streamDevice,
        .executeControl = &CommandDispatcher::execute,
    };
}

} // namespace service::gb28181
