#pragma once

#include <string_view>

namespace service::config::migrations {

inline constexpr std::string_view kLocalGb = R"sql(
DO $local_gb$
BEGIN
    DROP TABLE public.gb28181_owner_fence;
    ALTER TABLE public.gb28181_device DROP COLUMN projection_cursor;
    ALTER TABLE public.gb28181_stream DROP COLUMN projection_cursor;
END;
$local_gb$;
)sql";

} // namespace service::config::migrations
