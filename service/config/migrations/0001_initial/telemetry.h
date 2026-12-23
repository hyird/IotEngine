#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kTelemetry = R"sql(
-- 点位名称、单位等不随样本变化的属性。id 是内容摘要，写入后不再修改。
CREATE TABLE public.telemetry_layout (
    id uuid PRIMARY KEY,
    protocol text NOT NULL,
    source text NOT NULL,
    function_code text,
    model_id uuid,
    points jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK (protocol IN ('SL651', 'Modbus', 'S7', 'MC', 'FINS', 'DLT645', 'MQTT', 'ExternalIO')),
    CHECK (jsonb_typeof(points) = 'array')
);

-- 每次采集一行，只存取值。设备与布局在写入前已核对，不设外键和次级索引。
CREATE TABLE public.telemetry_frame (
    device_id uuid NOT NULL,
    report_time timestamptz NOT NULL,
    id uuid NOT NULL,
    layout_id uuid NOT NULL,
    received_at timestamptz NOT NULL,
    -- 只补历史，不参与设备状态恢复。
    backfill boolean NOT NULL DEFAULT false,
    -- 可按观测、接收时间顺序恢复的推送标识。轮询、补传和派生帧不占重投窗口。
    replayable boolean NOT NULL DEFAULT false,
    -- 与布局的 points 按位置对应。
    readings jsonb NOT NULL,
    -- 仅非默认质量：{"位置": "质量"}。
    quality jsonb,
    raw_payloads jsonb,
    PRIMARY KEY (device_id, report_time, id),
    CHECK (jsonb_typeof(readings) = 'array')
);
PERFORM public.create_hypertable('public.telemetry_frame', 'report_time',
    chunk_time_interval => INTERVAL '7 days', create_default_indexes => false);
ALTER TABLE public.telemetry_frame SET (
    timescaledb.compress = true,
    timescaledb.compress_segmentby = 'device_id',
    timescaledb.compress_orderby = 'report_time DESC, id DESC'
);

-- 设备状态快照。快照加其后的历史帧即为完整状态，历史推不出的变化才随样本写入。
CREATE TABLE public.telemetry_state (
    device_id uuid PRIMARY KEY REFERENCES public.device(id) ON DELETE CASCADE,
    -- 归属代次：认领时加一，旧归属方的快照不再生效。
    epoch bigint NOT NULL DEFAULT 1,
    -- 仍有点位以其为最新值的来源帧。
    latest jsonb NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(latest) = 'array'),
    -- 各存储流最近一次入库的观测时间。
    anchors jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(anchors) = 'object'),
    -- 重投窗口的历史起点；不能按历史还原的前缀才保存完整标识。
    recent jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(recent) = 'object'),
    last_report_at_ms bigint NOT NULL DEFAULT 0,
    online_until_ms bigint NOT NULL DEFAULT 0,
    derived jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(derived) = 'object'),
    derived_due_ms bigint,
    -- 每条同步规则的版本和最新有效源值。命令提交不在采集事务中等待规则行锁。
    sync_sources jsonb CHECK (jsonb_typeof(sync_sources) = 'object')
) WITH (fillfactor = 75);
CREATE INDEX telemetry_state_due ON public.telemetry_state (derived_due_ms, device_id) WHERE derived_due_ms IS NOT NULL;

-- 同一流水线的第一条语句。按固定顺序锁住本批设备，直到历史、快照和外发事件一起提交。
-- 代次在认领时更新；只检查快照 UPDATE 的行数无法阻止旧实例写历史或触发告警。
CREATE FUNCTION public.guard_telemetry(batch jsonb) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    locked integer;
BEGIN
    PERFORM s.device_id
      FROM jsonb_to_recordset(batch) b(id uuid, epoch bigint)
      JOIN public.telemetry_state s ON s.device_id = b.id AND s.epoch = b.epoch
      ORDER BY s.device_id FOR UPDATE OF s;
    GET DIAGNOSTICS locked = ROW_COUNT;
    IF locked <> jsonb_array_length(batch) THEN
        RAISE EXCEPTION 'telemetry ownership changed' USING ERRCODE = '40001';
    END IF;
END;
$$;

IF EXISTS (SELECT FROM pg_settings WHERE name = 'default_toast_compression' AND 'lz4' = ANY(enumvals)) THEN
    ALTER TABLE public.telemetry_frame ALTER COLUMN readings SET COMPRESSION lz4;
    ALTER TABLE public.telemetry_state ALTER COLUMN latest SET COMPRESSION lz4;
    ALTER TABLE public.telemetry_state ALTER COLUMN derived SET COMPRESSION lz4;
END IF;
)sql";

} // namespace service::config::migrations::initial
