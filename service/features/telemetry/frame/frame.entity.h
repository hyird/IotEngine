#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace service::telemetry::persistence {

// Ruvia 的批量构造器不能绑定多列 UNNEST 和共享二进制缓冲区。
// 数组由驱动作为独立参数发送；字符串遵循 PostgreSQL 数组元素的转义规则。
class Column final {
  public:
    void number(std::int64_t value);
    void text(std::string_view value);
    void null();
    [[nodiscard]] std::string finish();

  private:
    void separate();
    std::string data_{ "{" };
};

inline constexpr std::string_view kGuard = "SELECT guard_telemetry($1::uuid[], $2::bigint[])";

// 分片起点与索引从 1 开始，末尾追加哨兵偏移，空区间表示没有原文。
inline constexpr std::string_view kInsertFrames = R"sql(
INSERT INTO telemetry_frame(device_id, report_time, id, layout_id, received_at, backfill, replayable, readings, quality, packet_id, raw_packets)
SELECT device_id, to_timestamp(observed / 1000.0::float8), id, layout_id, to_timestamp(received / 1000.0::float8),
       backfill, replayable, readings, quality, packet_id,
       CASE WHEN last_part = first_part THEN ARRAY[substr($14::bytea, ($13::int[])[first_part],
                                               ($13::int[])[first_part+1] - ($13::int[])[first_part])]
            WHEN last_part > first_part THEN ARRAY(
                SELECT substr($14::bytea, ($13::int[])[i], ($13::int[])[i+1] - ($13::int[])[i])
                  FROM generate_series(first_part, last_part) i ORDER BY i)
       END
  FROM unnest($1::uuid[], $2::bigint[], $3::uuid[], $4::uuid[], $5::bigint[],
              $6::boolean[], $7::boolean[], $8::jsonb[], $9::jsonb[], $10::uuid[], $11::int[], $12::int[])
       AS batch(device_id, observed, id, layout_id, received, backfill, replayable, readings, quality, packet_id, first_part, last_part)
)sql";

inline const std::string kReplayFrames = std::string(kInsertFrames) + " ON CONFLICT (device_id, report_time, id) DO NOTHING";

// 多个归属方可同时首次写入同一组报文，按主键顺序取得唯一索引项。
inline constexpr std::string_view kInsertPackets = R"sql(
INSERT INTO telemetry_packet(id, payload, device_ids)
SELECT id, substr($5::bytea, pos, len), devices
  FROM unnest($1::uuid[], $2::jsonb[], $3::int[], $4::int[]) AS batch(id, devices, pos, len)
 ORDER BY id ON CONFLICT (id) DO NOTHING
)sql";

} // namespace service::telemetry::persistence
