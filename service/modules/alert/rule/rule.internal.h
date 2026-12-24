#pragma once

#include <array>
#include <string>
#include <string_view>
#include <vector>

#include "service/middleware/request_context.h"
#include "service/modules/alert/alert.tables.entity.h"

namespace service::alert::rule {

struct Changes final {
    std::vector<std::string> rules;
    std::vector<std::string> devices;
    std::vector<std::string> resolved;

    void notify(middleware::RequestContext& c, bool granted = false);
};

inline constexpr std::array<std::string_view, 12> kInsertColumns{
    entities::AlertRuleEntity::column_name<"id">(),
    entities::AlertRuleEntity::column_name<"name">(),
    entities::AlertRuleEntity::column_name<"device_id">(),
    entities::AlertRuleEntity::column_name<"severity">(),
    entities::AlertRuleEntity::column_name<"conditions">(),
    entities::AlertRuleEntity::column_name<"logic">(),
    entities::AlertRuleEntity::column_name<"silence_duration">(),
    entities::AlertRuleEntity::column_name<"recovery_condition">(),
    entities::AlertRuleEntity::column_name<"recovery_wait_seconds">(),
    entities::AlertRuleEntity::column_name<"status">(),
    entities::AlertRuleEntity::column_name<"remark">(),
    entities::AlertRuleEntity::column_name<"created_by">(),
};

} // namespace service::alert::rule
