#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/entity_storage.h>
#include <ruvia/task.h>

#include "service/features/derived/derived.entity.h"

namespace service::derived {

// 启动时只读取截止时间，设备状态到期时才读取。
ruvia::task<ruvia::entity_rows<persistence::PendingDeadline>> loadDeadlines(ruvia::db_executor database);

// 归属 Worker 的派生窗口和离线规则共用，每台设备至多一个截止时间。
class Deadlines final {
  public:
    void schedule(const std::string& deviceId, std::optional<std::int64_t> due);
    [[nodiscard]] std::optional<std::int64_t> next() const;
    // 摘下已到期的设备。未能处理的由调用方重新 schedule。
    [[nodiscard]] std::vector<std::string> take(std::int64_t now, std::size_t limit);

  private:
    struct StringHash final {
        using is_transparent = void;

        std::size_t operator()(std::string_view value) const noexcept { return std::hash<std::string_view>{}(value); }
    };

    using Timers = std::multimap<std::int64_t, std::string>;
    Timers timers_;
    std::unordered_map<std::string, Timers::iterator, StringHash, std::equal_to<>> devices_;
};

// 派生定义仍与触发样本一致的设备。设备停报期间可能已改配置或停用，到期前须核对。
ruvia::task<std::set<std::string, std::less<>>> stillConfigured(ruvia::db_executor database, std::vector<const persistence::Trigger*> triggers);

} // namespace service::derived
