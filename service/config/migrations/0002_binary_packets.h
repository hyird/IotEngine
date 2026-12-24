#pragma once

#include <string_view>

namespace service::config::migrations {

// 不重写既有压缩分块。旧行继续从 raw_payloads 读取，新行在单设备原文和共享报文之间二选一。
inline constexpr std::string_view kBinaryPackets = R"sql(
DO $packets$
BEGIN
    CREATE TABLE public.telemetry_packet (
        id uuid PRIMARY KEY,
        payload bytea NOT NULL,
        -- 空数组表示含无法确定归属的记录，不能导出原文。
        device_ids jsonb NOT NULL CHECK (jsonb_typeof(device_ids) = 'array')
    );
    ALTER TABLE public.telemetry_frame ADD COLUMN raw_packets bytea[];
    ALTER TABLE public.telemetry_frame ADD COLUMN packet_id uuid;

    -- 不再将设备代次拼成 JSON 对象后逐行拆解。锁顺序和旧实例隔离语义不变。
    DROP FUNCTION public.guard_telemetry(jsonb);
    CREATE FUNCTION public.guard_telemetry(ids uuid[], epochs bigint[]) RETURNS void LANGUAGE plpgsql AS $guard$
    DECLARE
        locked integer;
    BEGIN
        PERFORM s.device_id
          FROM unnest(ids, epochs) b(id, epoch)
          JOIN public.telemetry_state s ON s.device_id = b.id AND s.epoch = b.epoch
          ORDER BY s.device_id FOR UPDATE OF s;
        GET DIAGNOSTICS locked = ROW_COUNT;
        IF locked <> cardinality(ids) OR locked <> cardinality(epochs) THEN
            RAISE EXCEPTION 'telemetry ownership changed' USING ERRCODE = '40001';
        END IF;
    END;
    $guard$;

    CREATE FUNCTION public.telemetry_packet_hex(packets bytea[]) RETURNS jsonb
    LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE AS $$
        SELECT jsonb_agg(upper(encode(packet, 'hex')) ORDER BY ordinal)
          FROM unnest(packets) WITH ORDINALITY AS parts(packet, ordinal)
    $$;
END;
$packets$;
)sql";

} // namespace service::config::migrations
