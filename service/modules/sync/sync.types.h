#pragma once

#include <map>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/web/model.h>
#include <ruvia/web/validation.h>

#include "service/common/derived_point.h"
#include "service/common/http.h"
#include "service/common/uuid.h"
#include "service/utils/text.h"

namespace service::sync {

inline constexpr std::int64_t kSyncValidationError{ 22001 };
inline constexpr std::int64_t kSyncRuleMissing{ 22002 };
inline constexpr std::int64_t kSyncRuleNameTaken{ 22003 };
inline constexpr std::int64_t kSyncPointInvalid{ 22004 };
inline constexpr std::int64_t kSyncRuleCycle{ 22005 };
inline constexpr std::int64_t kSyncExpressionInvalid{ 22006 };

inline constexpr auto kDefaultSyncExpression = RUVIA_DEFAULT("x"){};
inline constexpr auto kDefaultSyncStatus = RUVIA_DEFAULT("enabled"){};
inline constexpr auto kDefaultSyncPage = RUVIA_DEFAULT(1){};
inline constexpr auto kDefaultSyncPageSize = RUVIA_DEFAULT(20){};

inline bool isSyncRuleName(const ruvia::string& value) {
    const auto name = service::utils::trim(value.view());
    return !name.empty() && name.size() <= 128;
}

inline bool isSyncPointId(const ruvia::string& value) {
    const auto id = service::utils::trim(value.view());
    return !id.empty() && id.size() <= 64 && id == value.view();
}

// 创建与更新（PUT 完整替换）使用同一模型；lower_limit/upper_limit 缺省或 null 均表示不限。
// 跨字段（含上下限有限且 lower<=upper）、点位目录、权限与成环约束由 Service 校验。
RUVIA_MODEL(SyncRuleInput, RUVIA_REQUIRED_FIELD(name, ruvia::string, RUVIA_CUSTOM("规则名称长度必须在 1 - 128 之间", isSyncRuleName)), RUVIA_REQUIRED_FIELD_NAME("source_device_id", sourceDeviceId, ruvia::string, RUVIA_CUSTOM("请选择源设备", service::common::isUuidField)), RUVIA_REQUIRED_FIELD_NAME("source_point_id", sourcePointId, ruvia::string, RUVIA_CUSTOM("请选择源点位", isSyncPointId)), RUVIA_REQUIRED_FIELD_NAME("target_device_id", targetDeviceId, ruvia::string, RUVIA_CUSTOM("请选择目标设备", service::common::isUuidField)), RUVIA_REQUIRED_FIELD_NAME("target_point_id", targetPointId, ruvia::string, RUVIA_CUSTOM("请选择目标点位", service::common::isUuidField)), RUVIA_OPTIONAL_FIELD(expression, ruvia::string, decltype(kDefaultSyncExpression), RUVIA_MAX(512, "公式长度不能超过 512")), RUVIA_OPTIONAL_FIELD(deadband, ruvia::double_value), RUVIA_OPTIONAL_FIELD_NAME("lower_limit", lowerLimit, ruvia::double_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD_NAME("upper_limit", upperLimit, ruvia::double_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(status, ruvia::string, decltype(kDefaultSyncStatus), RUVIA_ONE_OF("status 无效", "enabled", "disabled")));

RUVIA_MODEL(SyncIdParams, RUVIA_REQUIRED_FIELD(id, ruvia::string, RUVIA_CUSTOM("id 必须是 UUID", service::common::isUuidField)));

RUVIA_MODEL(SyncListQuery, RUVIA_OPTIONAL_FIELD(page, ruvia::int64, decltype(kDefaultSyncPage), RUVIA_MIN(1, "page 必须大于 0")), RUVIA_OPTIONAL_FIELD(pageSize, ruvia::int64, decltype(kDefaultSyncPageSize), RUVIA_MIN(1, "pageSize 必须在 1 - 100 之间"), RUVIA_MAX(100, "pageSize 必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD(keyword, ruvia::string, RUVIA_MAX(128, "关键字过长")));

RUVIA_MODEL(SyncPointQuery, RUVIA_REQUIRED_FIELD_NAME("device_id", deviceId, ruvia::string, RUVIA_CUSTOM("device_id 必须是 UUID", service::common::isUuidField)));

RUVIA_MODEL(SyncPointDto, RUVIA_REQUIRED_FIELD(id, ruvia::string), RUVIA_REQUIRED_FIELD(name, ruvia::string), RUVIA_REQUIRED_FIELD(kind, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("data_type", dataType, ruvia::string), RUVIA_REQUIRED_FIELD(unit, ruvia::string), RUVIA_REQUIRED_FIELD(writable, ruvia::bool_value));

RUVIA_MODEL(SyncPointsResponse, RUVIA_OPTIONAL_FIELD(code, ruvia::int64), RUVIA_OPTIONAL_FIELD(message, ruvia::string), RUVIA_OPTIONAL_FIELD(data, ruvia::boxed_array<SyncPointDto>));

// 列表行：规则定义、两端名称与最近一次同步状态（未同步时状态字段缺省）。
RUVIA_MODEL(SyncRuleDto, RUVIA_REQUIRED_FIELD(id, ruvia::string), RUVIA_REQUIRED_FIELD(name, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("source_device_id", sourceDeviceId, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("source_device_name", sourceDeviceName, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("source_point_id", sourcePointId, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("source_point_name", sourcePointName, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("target_device_id", targetDeviceId, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("target_device_name", targetDeviceName, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("target_point_id", targetPointId, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("target_point_name", targetPointName, ruvia::string), RUVIA_REQUIRED_FIELD(expression, ruvia::string), RUVIA_REQUIRED_FIELD(deadband, ruvia::double_value), RUVIA_OPTIONAL_FIELD_NAME("lower_limit", lowerLimit, ruvia::double_value), RUVIA_OPTIONAL_FIELD_NAME("upper_limit", upperLimit, ruvia::double_value), RUVIA_REQUIRED_FIELD(status, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("created_at", createdAt, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("updated_at", updatedAt, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("last_source_value", lastSourceValue, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("last_target_value", lastTargetValue, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("last_observed_at", lastObservedAt, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("last_synced_at", lastSyncedAt, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("sync_status", syncStatus, ruvia::string), RUVIA_REQUIRED_FIELD_NAME("sync_error", syncError, ruvia::string), RUVIA_REQUIRED_FIELD(clamped, ruvia::bool_value), RUVIA_OPTIONAL_FIELD_NAME("command_id", commandId, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("command_status", commandStatus, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("command_reason", commandReason, ruvia::string));

RUVIA_MODEL(SyncRulePageDto, RUVIA_REQUIRED_FIELD(list, ruvia::boxed_array<SyncRuleDto>), RUVIA_REQUIRED_FIELD(total, ruvia::int64), RUVIA_REQUIRED_FIELD(page, ruvia::int64), RUVIA_REQUIRED_FIELD(pageSize, ruvia::int64), RUVIA_REQUIRED_FIELD(totalPages, ruvia::int64));

RUVIA_MODEL(SyncRulePageResponse, RUVIA_OPTIONAL_FIELD(code, ruvia::int64), RUVIA_OPTIONAL_FIELD(message, ruvia::string), RUVIA_OPTIONAL_FIELD(data, SyncRulePageDto));

// 设备点位目录中的派生点及其输入点位（同设备）；用于源点位类型标注与成环判定。
RUVIA_MODEL(SyncDerivedPoints, RUVIA_OPTIONAL_FIELD(derivedPoints, ruvia::array<service::common::DerivedPointConfig>));

// 数据变化传播图：节点为 (设备 ID, 点位 ID)。
using SyncPointNode = std::pair<std::string, std::string>;

struct SyncPropagationGraph {
    // 点位变化 → 依赖它的同设备派生点。
    std::map<SyncPointNode, std::vector<SyncPointNode>> derivedDependents;
    // 源点位 → 规则写入的目标点位。
    std::map<SyncPointNode, std::vector<SyncPointNode>> ruleTargets;

    // 写入 target 后的变化传播能否回到 source（即新规则 source → target 会成环）。
    [[nodiscard]] bool reaches(const SyncPointNode& target, const SyncPointNode& source) const {
        std::set<SyncPointNode> visited{ target };
        std::vector<SyncPointNode> pending{ target };
        while (!pending.empty()) {
            const auto current = std::move(pending.back());
            pending.pop_back();
            if (current == source) {
                return true;
            }
            for (const auto* edges : { &derivedDependents, &ruleTargets }) {
                const auto found = edges->find(current);
                if (found == edges->end()) {
                    continue;
                }
                for (const auto& next : found->second) {
                    if (visited.insert(next).second) {
                        pending.push_back(next);
                    }
                }
            }
        }
        return false;
    }
};

} // namespace service::sync
