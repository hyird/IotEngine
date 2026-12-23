#pragma once

#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pipeline.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/common/telemetry/frame.message.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/modules/device/device.tables.entity.h"

namespace service::telemetry {

using Frame = message::telemetry::Frame;
using FrameLayout = message::telemetry::FrameLayout;
using Reading = message::telemetry::Reading;
using FramePtr = std::shared_ptr<const Frame>;
using LayoutPtr = std::shared_ptr<const FrameLayout>;

[[nodiscard]] std::string contentId(std::string_view key);

// 每个 Service Worker 一份。布局由内容决定标识，首次出现时随引用它的帧写库。
class LayoutCache final {
  public:
    [[nodiscard]] LayoutPtr intern(FrameLayout content);
    [[nodiscard]] LayoutPtr find(std::string_view id) const;
    [[nodiscard]] bool stored(const FrameLayout& layout) const;
    void markStored(const FrameLayout& layout);
    // 从库中补齐缺少的布局；引用了不存在的布局说明数据损坏，直接失败。
    ruvia::task<void> load(ruvia::db_executor database, std::span<const std::string> ids);

  private:
    struct Entry {
        LayoutPtr layout;
        bool stored{};
    };

    std::unordered_map<std::string, Entry> entries_;
    std::unordered_map<std::string, std::string> contents_;
};

// 把一次采集解析成不可变帧。known 是该设备近期用过的布局，命中时不再计算内容摘要。
// 没有点位的帧只表示设备活动。
[[nodiscard]] FramePtr decodeFrame(const message::ParsedDeviceMessage& input, LayoutCache& layouts, std::vector<LayoutPtr>& known);

namespace persistence {

RUVIA_MODEL(FrameRow, RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(observed, std::int64_t), RUVIA_REQUIRED_FIELD(id, ruvia::uuid), RUVIA_REQUIRED_FIELD(layout_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(received, std::int64_t), RUVIA_REQUIRED_FIELD(backfill, bool), RUVIA_REQUIRED_FIELD(replayable, bool), RUVIA_REQUIRED_FIELD(readings, ruvia::json_value), RUVIA_OPTIONAL_FIELD(quality, message::telemetry::QualityMap), RUVIA_OPTIONAL_FIELD(raw_payloads, ruvia::model_array<ruvia::model_string>));
RUVIA_MODEL(LayoutRow, RUVIA_REQUIRED_FIELD(id, ruvia::uuid), RUVIA_REQUIRED_FIELD(protocol, ruvia::model_string), RUVIA_REQUIRED_FIELD(source, ruvia::model_string), RUVIA_OPTIONAL_FIELD(function_code, ruvia::model_string), RUVIA_OPTIONAL_FIELD(model_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(points, message::telemetry::LayoutPoints));

template <typename Rows>
ruvia::db_expr records(const Rows& rows) {
    return ruvia::db_expr::call("jsonb_to_recordset", { ruvia::db_expr::value(ruvia::to_json(rows)).cast(ruvia::db_data_type::jsonb) });
}

inline ruvia::db_expr timestamp(const ruvia::db_expr& milliseconds) {
    return ruvia::db_expr::call("to_timestamp", { milliseconds.cast(ruvia::db_data_type::double_) / 1000.0 });
}

} // namespace persistence

// 一个事务内新增的历史帧及其布局。
class HistoryBatch final {
  public:
    explicit HistoryBatch(LayoutCache& layouts) : layouts_(layouts) {}

    // 确保快照引用的布局已入库；未写历史的帧也需要。
    void require(const LayoutPtr& layout);
    enum class Kind { Ordinary,
                      Replayable,
                      Backfill };
    void add(const Frame& frame, const std::vector<std::vector<std::uint8_t>>& rawPayloads, Kind kind);

    [[nodiscard]] std::size_t size() const noexcept { return frames_.size(); }

    // 同一帧重投时保留首次写入的内容。
    template <typename Database>
    void append(Database& database, ruvia::db_pipeline& pipeline) const {
        if (!newLayouts_.empty()) {
            auto insert = database.template repository<device::entities::TelemetryLayoutEntity>().insert_builder();
            insertLayouts(insert);
            pipeline.execute(insert.query());
        }
        if (!frames_.empty()) {
            auto insert = database.template repository<device::entities::TelemetryFrameEntity>().insert_builder();
            insertFrames(insert);
            pipeline.execute(insert.query());
        }
    }

    void committed();

  private:
    void insertLayouts(ruvia::db_write_query_builder<device::entities::TelemetryLayoutEntity>& insert) const;
    void insertFrames(ruvia::db_write_query_builder<device::entities::TelemetryFrameEntity>& insert) const;

    LayoutCache& layouts_;
    std::vector<LayoutPtr> newLayouts_;
    ruvia::model_array<persistence::FrameRow> frames_;
};

} // namespace service::telemetry
