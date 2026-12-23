#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/features/derived/derived.entity.h"

namespace service::derived {

// 归属 Worker 的派生到期表，每台设备至多一个截止时间。
class Deadlines final {
  public:
    // 进程启动时装载本 Worker 归属设备的截止时间，设备状态到期时才读取。
    ruvia::task<void> recover(ruvia::db_executor database, std::function<bool(std::string_view)> owns);

    void schedule(const std::string& deviceId, std::optional<std::int64_t> due);
    [[nodiscard]] std::optional<std::int64_t> next() const;
    // 摘下已到期的设备。未能处理的由调用方重新 schedule。
    [[nodiscard]] std::vector<std::string> take(std::int64_t now, std::size_t limit);

  private:
    using Timers = std::multimap<std::int64_t, std::string>;
    Timers timers_;
    std::unordered_map<std::string, Timers::iterator> devices_;
};

// 库中仍然到期的设备。停报的设备可能已由其他实例处理。
ruvia::task<std::vector<std::string>> overdue(ruvia::db_executor database, std::span<const std::string_view> ids, std::int64_t now);

// 派生定义仍与触发样本一致的设备。设备停报期间可能已改配置或停用，到期前须核对。
ruvia::task<std::set<std::string, std::less<>>> stillConfigured(ruvia::db_executor database, std::vector<const persistence::Trigger*> triggers);

} // namespace service::derived
