#pragma once

#include <string_view>

namespace service::config::migrations {

inline constexpr std::string_view kVpnConfigIntent = R"sql(
DO $vpn_config_intent$
BEGIN
    -- 非空时 config_revision 已预留，等待该版本的 edge_task 与操作者一起提交。
    ALTER TABLE public.vpn_peer
        ADD COLUMN config_pending_by uuid REFERENCES public.sys_user(id) ON DELETE RESTRICT,
        ADD CONSTRAINT vpn_edge_config_intent CHECK (config_pending_by IS NULL OR peer_type = 'edge');
    CREATE INDEX vpn_peer_config_pending_by ON public.vpn_peer(config_pending_by)
        WHERE config_pending_by IS NOT NULL;
END;
$vpn_config_intent$;
)sql";

} // namespace service::config::migrations
