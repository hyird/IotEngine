#pragma once

#include <cstddef>
#include <functional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/stream.h"
#include "service/common/sync/sync.port.h"
#include "service/common/types/uuid.h"
#include "service/features/sync/sync.entity.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/sync/sync.tables.entity.h"

namespace service::sync::projection {

// 启用规则的源设备集合是遥测批次的快速过滤器；规则内容始终在数据库中按行锁重新读取。
inline constexpr std::string_view kSourceDevicesKey{ "iot:sync:source-devices" };
inline constexpr std::string_view kReadyKey{ "iot:sync:ready" };

template <typename Context>
ruvia::task<void> refresh(Context& context) {
    using Type = ruvia::db_data_type;
    using Rule = service::sync::entities::DataSyncRuleEntity;
    using Device = service::device::entities::DeviceEntity;
    for (int attempt = 0; attempt < 4; ++attempt) {
        const auto expected = (co_await redis(context).get(kReadyKey)).value_or("");
        auto builder = db(context).template repository<Rule>().query_builder("r");
        builder.select({ { "source_device_id", (Rule::column<"source_device_id">("r").to_expr()).cast(Type::text) } })
            .distinct()
            .template join<Device>(ruvia::db_join_type::inner, "s", Device::column<"id">("s") == Rule::column<"source_device_id">("r"))
            .template join<Device>(ruvia::db_join_type::inner, "t", Device::column<"id">("t") == Rule::column<"target_device_id">("r"))
            .and_where(Rule::column<"deleted_at">("r").is_null())
            .and_where((Rule::column<"status">("r").to_expr()).cast(Type::text) == ruvia::db_expr::value("enabled"))
            .and_where(Device::column<"deleted_at">("s").is_null())
            .and_where(Device::column<"deleted_at">("t").is_null());
        const auto devices = co_await builder.template get_scalars<std::string>();
        const auto generation = service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>());
        std::vector<std::string_view> arguments;
        arguments.reserve(devices.size() + 2);
        arguments.push_back(expected);
        arguments.push_back(generation);
        arguments.insert(arguments.end(), devices.begin(), devices.end());
        const std::string_view keys[]{ kSourceDevicesKey, kReadyKey };
        static const ruvia::redis_script script(persistence::kRefreshScript);
        const auto reply = co_await redis(context).eval_script(script, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::infra::redis::throwReplyError("refresh data sync source devices", reply);
        }
        if (reply.integer()) {
            co_return;
        }
    }
    throw std::runtime_error("data sync metadata changed repeatedly during publication");
}

// 返回批次中拥有启用规则的源设备；投影尚未就绪时先刷新。
template <typename Context>
ruvia::task<std::set<std::string, std::less<>>> activeSources(Context& context, const std::set<std::string_view, std::less<>>& deviceIds) {
    std::vector<std::string_view> membership;
    membership.reserve(2 + deviceIds.size());
    membership.insert(membership.end(), { "SMISMEMBER", kSourceDevicesKey });
    membership.insert(membership.end(), deviceIds.begin(), deviceIds.end());
    for (int attempt = 0; attempt < 2; ++attempt) {
        auto pipeline = redis(context).pipeline();
        pipeline.exists(kReadyKey);
        pipeline.command(membership);
        const auto replies = co_await std::move(pipeline).exec();
        service::infra::redis::requirePipelineSuccess("read data sync metadata", replies);
        if (!replies.front().integer()) {
            co_await refresh(context);
            continue;
        }
        if (!replies[1].is_array() || replies[1].array().size() != deviceIds.size()) {
            service::infra::redis::throwReplyError("read data sync membership", replies[1]);
        }
        std::set<std::string, std::less<>> active;
        std::size_t index = 0;
        for (const auto deviceId : deviceIds) {
            if (replies[1].array()[index++].integer()) {
                active.emplace(deviceId);
            }
        }
        co_return active;
    }
    throw std::runtime_error("data sync projection did not become ready");
}

} // namespace service::sync::projection

namespace service::sync {

[[nodiscard]] common::SyncControlPort controlPort();

// 消费遥测同步复制流：按源设备匹配启用规则，在规则与状态行锁内判定迟到、死区并经指令提交唯一实现写入目标点位。
class SynchronizationProcessor final {
  public:
    // 失败时整批不确认；重放由状态表 (observed_at_ms, message_id) 与确定性幂等键保证不重复写入。
    static ruvia::task<void> synchronize(ruvia::web_worker_context& context, const std::vector<service::message::StreamMessage>& entries, ruvia::stop_token stop);
};

} // namespace service::sync
