#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/sync/sync.types.h"

namespace service::sync {

// 数据同步规则管理：一条规则把源设备点位（原生或派生）的变化经公式写入另一可写原生点位。
class SyncRuleService final {
  public:
    // 只列出源、目标设备均在当前账号数据范围内的规则。
    static ruvia::task<service::common::Result<SyncRulePageDto>> list(service::middleware::RequestContext& c, const SyncListQuery& parameters);

    // 设备点位目录：原生与派生点位；目标点位只能选择可写的原生点位。
    static ruvia::task<service::common::Result<ruvia::model_boxed_array<SyncPointDto>>> points(service::middleware::RequestContext& c, std::string_view deviceId);

    static ruvia::task<service::common::Result<void>> create(service::middleware::RequestContext& c, const SyncRuleInput& input);

    // 修改规则会清空同步状态：下一条源样本按新定义重新建立基线并写入。
    static ruvia::task<service::common::Result<void>> update(service::middleware::RequestContext& c, std::string_view id, const SyncRuleInput& input);

    static ruvia::task<service::common::Result<void>> remove(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::sync
