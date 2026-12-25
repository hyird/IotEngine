#pragma once

#include <array>
#include <string>
#include <string_view>
#include <vector>

#include "service/entities/alert.entity.h"
#include "service/middleware/request_context.h"

namespace service::alert::rule {

struct Changes final {
    std::vector<std::string> rules;
    std::vector<std::string> devices;
    std::vector<std::string> resolved;

    void notify(middleware::RequestContext& c, bool granted = false);
};

inline constexpr std::array<std::string_view, 12> kInsertColumns{
    service::entities::AlertRuleEntity::column_name<"id">(),
    service::entities::AlertRuleEntity::column_name<"name">(),
    service::entities::AlertRuleEntity::column_name<"device_id">(),
    service::entities::AlertRuleEntity::column_name<"severity">(),
    service::entities::AlertRuleEntity::column_name<"conditions">(),
    service::entities::AlertRuleEntity::column_name<"logic">(),
    service::entities::AlertRuleEntity::column_name<"silence_duration">(),
    service::entities::AlertRuleEntity::column_name<"recovery_condition">(),
    service::entities::AlertRuleEntity::column_name<"recovery_wait_seconds">(),
    service::entities::AlertRuleEntity::column_name<"status">(),
    service::entities::AlertRuleEntity::column_name<"remark">(),
    service::entities::AlertRuleEntity::column_name<"created_by">(),
};

} // namespace service::alert::rule
