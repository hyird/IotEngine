#pragma once

#include <string_view>

namespace service::config::migrations {

// 现有 AFTER 触发器可直接读取生成列；同一事务的同类通知由 PostgreSQL 合并。
inline constexpr std::string_view kOutboxWake = R"sql(
CREATE OR REPLACE FUNCTION public.wake_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('iot_changed', CASE WHEN NEW.vpn THEN 'outbox:vpn' ELSE 'outbox' END);
    RETURN NULL;
END;
$$;
)sql";

} // namespace service::config::migrations
