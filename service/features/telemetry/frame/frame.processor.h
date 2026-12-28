#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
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
#include "service/entities/telemetry.entity.h"
#include "service/features/telemetry/frame/frame.entity.h"

namespace service::telemetry {

using Frame = message::telemetry::Frame;
using FrameLayout = message::telemetry::FrameLayout;
using Reading = message::telemetry::Reading;
using FramePtr = std::shared_ptr<const Frame>;
using LayoutPtr = std::shared_ptr<const FrameLayout>;

[[nodiscard]] std::string contentId(std::string_view key);

// 每个 Worker 一份。布局由内容决定标识，首次出现时随引用它的帧写库。
class LayoutCache final {
  public:
    [[nodiscard]] LayoutPtr intern(FrameLayout content);
    [[nodiscard]] LayoutPtr find(std::string_view id) const;
    [[nodiscard]] bool stored(const FrameLayout& layout) const;
    void markStored(const FrameLayout& layout);
    // 恢复快照和历史期间持有返回值，跨挂起点也能由 find 取回同一份布局。
    [[nodiscard]] ruvia::task<std::vector<LayoutPtr>> load(ruvia::db_executor database, std::span<const std::string> ids);
    [[nodiscard]] ruvia::task<std::vector<LayoutPtr>> load(ruvia::db_executor database, std::span<const std::string_view> ids);

  private:
    static constexpr std::size_t kRecentLimit = 1024;
    static constexpr std::size_t kRecentBytes = 8U * 1024 * 1024;

    struct Entry {
        std::weak_ptr<const FrameLayout> layout;
        bool stored{};
    };

    struct Recent {
        LayoutPtr layout;
        std::size_t bytes;
    };

    LayoutPtr remember(FrameLayout content, bool stored);

    struct StringHash {
        using is_transparent = void;

        std::size_t operator()(std::string_view value) const noexcept { return std::hash<std::string_view>{}(value); }
    };

    // 在用布局由帧、设备近期布局和恢复批次持有，缓存只强持有有限的近期内容。
    std::unordered_map<std::string, Entry, StringHash, std::equal_to<>> entries_;
    std::deque<Recent> recent_;
    std::size_t recentBytes_{};
    std::size_t untilSweep_{ 2 * kRecentLimit };
};

// 把一次采集解析成不可变帧。known 是该设备近期用过的布局，命中时不再计算内容摘要。
// 没有点位的帧只表示设备活动。
[[nodiscard]] FramePtr decodeFrame(const message::ParsedDeviceMessage& input, LayoutCache& layouts, std::vector<LayoutPtr>& known);

namespace persistence {

RUVIA_MODEL(LayoutRow, RUVIA_REQUIRED_FIELD(id, ruvia::uuid), RUVIA_REQUIRED_FIELD(protocol, ruvia::model_string), RUVIA_REQUIRED_FIELD(source, ruvia::model_string), RUVIA_OPTIONAL_FIELD(function_code, ruvia::model_string), RUVIA_OPTIONAL_FIELD(model_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(points, message::telemetry::LayoutPoints));

template <typename Rows>
ruvia::db_expr records(const Rows& rows) {
    return ruvia::db_expr::call("jsonb_to_recordset", { ruvia::db_expr::value(ruvia::to_json(rows)).cast(ruvia::db_data_type::jsonb) });
}

inline ruvia::db_expr timestamp(const ruvia::db_expr& milliseconds) {
    return ruvia::db_expr::call("to_timestamp", { milliseconds.cast(ruvia::db_data_type::double_) / 1000.0 });
}

} // namespace persistence

// 一个事务内新增的历史帧、布局和共享原文。
class HistoryBatch final {
  public:
    explicit HistoryBatch(LayoutCache& layouts) : layouts_(layouts) {}

    // 确保快照引用的布局已入库；未写历史的帧也需要。
    void require(const LayoutPtr& layout);
    enum class Kind { Ordinary,
                      Replayable,
                      Backfill };
    // 有共享原文时，借用批内的 input 直至 append。
    void add(const Frame& frame, const message::ParsedDeviceMessage& input, Kind kind);

    [[nodiscard]] std::size_t size() const noexcept { return count_; }

    [[nodiscard]] bool hasNewLayouts() const noexcept { return !newLayouts_.empty(); }

    // 先写本批引用的原文与布局，再插入帧；重投时按历史主键保留首次写入的内容。
    void append(const ruvia::db_executor& database, ruvia::db_pipeline& pipeline, bool replay);

    void committed();

  private:
    void insertLayouts(ruvia::db_write_query_builder<service::entities::TelemetryLayoutEntity>& insert) const;

    LayoutCache& layouts_;
    std::vector<LayoutPtr> newLayouts_;
    std::size_t count_{};
    persistence::Column devices_, observed_, ids_, layoutsIds_, received_, backfills_, replayable_, readings_, quality_, packetIds_;
    persistence::Column firstParts_, lastParts_, offsets_;
    std::int64_t parts_{};
    std::vector<std::byte> raw_;
    std::map<std::string_view, const message::ParsedDeviceMessage*> packets_;
    std::size_t packetBytes_{};
    bool backfillOnly_{ true };
};

} // namespace service::telemetry
