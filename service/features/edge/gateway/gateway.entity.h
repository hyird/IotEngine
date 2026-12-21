#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

#include "service/common/edge.entity.h"

namespace service::edge::persistence {

using service::common::entities::EdgeFirmwareEntity;

RUVIA_DB_PROJECTION(FirmwareCleanupSchedule, RUVIA_DB_COLUMN(storage_path, std::string), RUVIA_DB_COLUMN(active_tasks, std::int64_t), RUVIA_DB_COLUMN(delay_ms, std::int64_t));

} // namespace service::edge::persistence

namespace service::edge::gateway {

using service::common::entities::NodeResultRecord;

// 认证投影使用 Redis String 存储 nodeId|status；固定 Hash ORM 无法读取此标量格式。
struct EnrollmentRecord final {
    std::string nodeId;
    std::string status;

    static std::optional<EnrollmentRecord> decode(std::string_view value) {
        const auto separator = value.find('|');
        if (separator == std::string_view::npos) {
            return std::nullopt;
        }
        return EnrollmentRecord{ std::string(value.substr(0, separator)),
                                 std::string(value.substr(separator + 1)) };
    }
};

} // namespace service::edge::gateway
