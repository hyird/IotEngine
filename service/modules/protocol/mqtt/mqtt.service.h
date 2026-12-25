#pragma once

#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/common/collector/mqtt_report.h"
#include "service/common/http/http.h"

namespace service::protocol {

class ProtocolMqttService final {
  public:
    static void validateMqttDeviceValues(const common::MqttReportPort& mqtt, const ruvia::json_value& config, const ruvia::json_value& values);

    static ruvia::task<service::common::Result<void>> validateMqttDeviceProperties(const common::MqttReportPort& mqtt, ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config);
};

} // namespace service::protocol
