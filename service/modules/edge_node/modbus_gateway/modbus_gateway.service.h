#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class ModbusGatewayService final {
  public:
    static ruvia::task<service::common::Result<ModbusGatewayBody>> modbusGateway(service::middleware::RequestContext& c, std::string_view nodeId, const ModbusGatewayBody* settings = nullptr);

    static ruvia::task<service::common::Result<void>> reorderModbusGateway(service::middleware::RequestContext& c, std::string_view nodeId, const ModbusGatewayOrderBody& body);

    static ruvia::task<service::common::Result<ModbusGatewayPointsDto>> modbusGatewayPoints(service::middleware::RequestContext& c, std::string_view nodeId, const ModbusGatewayPointsQuery& query);
};

} // namespace service::edge_node
