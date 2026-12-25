#pragma once

#include <optional>
#include <span>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/telemetry/derived_point.h"

namespace service::protocol {

class ProtocolDerivedService final {
  public:
    // 边缘链路设备的派生点超出所在节点固件公式函数级别（level 0：不支持派生点）的原因。
    struct EdgeDerivedGap {
        unsigned level;
        std::string message;
    };

    // 校验完整配置中的派生点与点位显示设置，返回是否配置了派生点。
    static service::common::Result<bool> validateDerivedPoints(const common::DerivedPointPort& derived, const ruvia::json_value& config, std::span<const ruvia::json_value> sources = {});

    // 设备全部派生点（设备型号、外部 IO 方案、设备级）对所在边缘节点的第一个超出级别原因；
    // 在设备写入后、提交前的同一事务内调用，非边缘链路设备为空。
    static ruvia::task<std::optional<EdgeDerivedGap>> deviceEdgeDerivedGap(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view deviceId);

    // 在协议配置写入事务内检查所有引用该配置的边缘节点。
    static ruvia::task<service::common::Result<void>> requireEdgeDerivedFunctions(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config);
};

} // namespace service::protocol
