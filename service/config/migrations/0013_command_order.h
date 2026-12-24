#pragma once

#include <string_view>

namespace service::config::migrations {

inline constexpr std::string_view kCommandOrder = R"sql(
-- 认领只需检查同设备还在移交中的前项，不扫描历史终态。
CREATE INDEX command_operation_active_device
    ON public.command_operation (device_id, created_at, id)
    WHERE completed_at IS NULL AND deadline IS NOT NULL;
)sql";

} // namespace service::config::migrations
