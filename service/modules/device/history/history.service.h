#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/db_query.h>
#include <ruvia/json_value.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/device/device.types.h"

namespace service::device {

class DeviceHistoryService final {
  public:
    struct Cursor final {
        std::string_view reportTime;
        std::string_view id;
    };

    struct Page final {
        std::int64_t page;
        std::int64_t pageSize;
        std::optional<Cursor> cursor{};
    };

    static ruvia::task<ruvia::json_value> list(service::middleware::RequestContext& c, std::string_view id, const DeviceHistoryQuery& body);

    [[nodiscard]] static ruvia::db_query query(std::string_view deviceId, std::string_view start, std::string_view end, std::optional<Page> page);

    [[nodiscard]] static ruvia::db_expr columnarPointJson(std::string_view alias = "point");
};

} // namespace service::device
