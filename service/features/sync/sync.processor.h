#pragma once

#include <cstddef>
#include <functional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/messaging/envelope.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/sync/sync.tables.entity.h"
#include "service/utils/redis.h"

namespace service::sync::projection {

// 启用规则的源设备集合是遥测批次的快速过滤器；规则内容始终在数据库中按行锁重新读取。
inline constexpr std::string_view kSourceDevicesKey{ "iot:sync:source-devices" };
inline constexpr std::string_view kReadyKey{ "iot:sync:ready" };

// KEYS[1]: 源设备集合，KEYS[2]: 就绪标记；ARGV: 源设备 ID。原子替换整个集合。
inline constexpr std::string_view kRefreshScript = R"lua(
redis.call('DEL', KEYS[1])
for index = 1, #ARGV do
  redis.call('SADD', KEYS[1], ARGV[index])
end
redis.call('SET', KEYS[2], '1')
return #ARGV
)lua";

// 在规则投影锁内读取权威快照并替换 Redis 集合，多实例刷新按提交顺序串行。
template <typename Context>
ruvia::task<void> refresh(Context& context) {
    using Type = ruvia::db_data_type;
    using Rule = service::sync::entities::DataSyncRuleEntity;
    using Device = service::device::entities::DeviceEntity;
    co_await db(context, "background").in_transaction([&context](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kDataSyncProjection);
        auto builder = transaction.template repository<Rule>().query_builder("r");
        builder.select({ { "source_device_id", (Rule::column<"source_device_id">("r").to_expr()).cast(Type::text) } })
            .distinct()
            .template join<Device>(ruvia::db_join_type::inner, "s", Device::column<"id">("s") == Rule::column<"source_device_id">("r"))
            .template join<Device>(ruvia::db_join_type::inner, "t", Device::column<"id">("t") == Rule::column<"target_device_id">("r"))
            .and_where(Rule::column<"deleted_at">("r").is_null())
            .and_where((Rule::column<"status">("r").to_expr()).cast(Type::text) == ruvia::db_expr::value("enabled"))
            .and_where(Device::column<"deleted_at">("s").is_null())
            .and_where(Device::column<"deleted_at">("t").is_null());
        const auto devices = co_await builder.template get_scalars<std::string>();
        const std::vector<std::string_view> arguments(devices.begin(), devices.end());
        const std::string_view keys[]{ kSourceDevicesKey, kReadyKey };
        static const ruvia::redis_script script(kRefreshScript);
        const auto reply = co_await redis(context).eval_script(script, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("refresh data sync source devices", reply);
        }
    });
}

// 返回批次中拥有启用规则的源设备；投影尚未就绪时先刷新。
template <typename Context>
ruvia::task<std::set<std::string, std::less<>>> activeSources(Context& context, const std::set<std::string, std::less<>>& deviceIds) {
    for (int attempt = 0; attempt < 2; ++attempt) {
        auto pipeline = redis(context).pipeline();
        pipeline.exists(kReadyKey);
        for (const auto& deviceId : deviceIds) {
            pipeline.sis_member(kSourceDevicesKey, deviceId);
        }
        const auto replies = co_await std::move(pipeline).template exec_each<bool>();
        if (!replies.front()) {
            co_await refresh(context);
            continue;
        }
        std::set<std::string, std::less<>> active;
        std::size_t index = 1;
        for (const auto& deviceId : deviceIds) {
            if (replies[index]) {
                active.insert(deviceId);
            }
            ++index;
        }
        co_return active;
    }
    throw std::runtime_error("data sync projection did not become ready");
}

} // namespace service::sync::projection

namespace service::sync {

// 消费遥测同步复制流：按源设备匹配启用规则，在规则与状态行锁内判定迟到、死区并经指令提交唯一实现写入目标点位。
class SynchronizationService final {
  public:
    // 失败时整批不确认；重放由状态表 (observed_at_ms, message_id) 与确定性幂等键保证不重复写入。
    static ruvia::task<void> synchronize(ruvia::web_worker_context& context, const std::vector<service::message::StreamMessage>& entries, ruvia::stop_token stop);
};

} // namespace service::sync
