#pragma once

#include <algorithm>
#include <array>
#include <asio/ip/address.hpp>
#include <asio/ip/address_v4.hpp>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <exception>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/http_client.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/advisory_lock.h"
#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/common/secret_key.h"
#include "service/common/timestamp.h"
#include "service/common/uuid.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/edge_node.service.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/link/link.error.h"
#include "service/modules/link/link.types.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/network.h"
#include "service/utils/number.h"
#include "service/utils/payload.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"

namespace service::link {

namespace sql = service::common::database;

inline constexpr auto kDebugIdle = std::chrono::minutes(5);

struct DebugIdleKeys {
    std::string lease;
    std::string watch;
};

// 调试空闲关闭（链路与设备共用）：调试活动以 lease 键续租；首个认领 watch 键的 Worker
// 按租约截止时间唤醒，租约消失后才关闭调试。关闭失败保留认领并有界退避重试，Worker 停止即退出。
class DebugIdle final {
  public:
    template <typename Redis>
    static ruvia::task<void> touch(const Redis& redis, DebugIdleKeys keys) {
        ruvia::redis_set_options options;
        options.expiration_ = ruvia::redis_set_expiration::expires_after(kDebugIdle);
        (void)co_await redis.set(keys.lease, "1", options);
    }

    // 只延长仍存在的租约，已关闭的调试不会因迟到的活动重新建立租约。
    template <typename Redis>
    static ruvia::task<void> extend(const Redis& redis, const DebugIdleKeys& keys) {
        (void)co_await redis.expire(keys.lease, std::chrono::duration_cast<std::chrono::seconds>(kDebugIdle));
    }

    template <typename Redis>
    static ruvia::task<void> clear(const Redis& redis, const DebugIdleKeys& keys) {
        (void)co_await redis.del(keys.lease);
        (void)co_await redis.del(keys.watch);
    }

    template <typename Redis>
    static ruvia::task<bool> leased(const Redis& redis, const DebugIdleKeys& keys) {
        co_return co_await redis.exists(keys.lease);
    }

    // disable: (ruvia::web_worker_context&, std::string_view id) -> ruvia::task<void>
    template <typename Disable>
    static void watch(const ruvia::web_worker_ref& worker, DebugIdleKeys keys, std::string id, Disable disable) {
        (void)worker.post([keys = std::move(keys), id = std::move(id), disable = std::move(disable)](ruvia::web_worker_context& context) mutable -> ruvia::task<void> {
            return run(context, std::move(keys), std::move(id), std::move(disable));
        });
    }

  private:
    static constexpr std::chrono::milliseconds kClaimMargin = std::chrono::seconds(30);
    static constexpr std::chrono::milliseconds kWakeMargin = std::chrono::seconds(1);
    static constexpr std::chrono::milliseconds kRetryInitial = std::chrono::seconds(1);
    static constexpr std::chrono::milliseconds kRetryMax = std::chrono::minutes(1);

    // 租约剩余时长，无租约时为空；无过期时间的租约不是 touch 写入的，恢复为空闲时长后按其截止。
    template <typename Redis>
    static ruvia::task<std::optional<std::chrono::milliseconds>> leaseRemaining(const Redis& redis, const DebugIdleKeys& keys) {
        const auto ttl = co_await redis.pttl(keys.lease);
        if (ttl.state() == ruvia::redis_ttl_state::missing) {
            co_return std::nullopt;
        }
        if (ttl.state() == ruvia::redis_ttl_state::expiring && ttl.remaining()) {
            co_return std::max(*ttl.remaining(), std::chrono::milliseconds::zero());
        }
        (void)co_await redis.expire(keys.lease, std::chrono::duration_cast<std::chrono::seconds>(kDebugIdle));
        co_return std::chrono::milliseconds(kDebugIdle);
    }

    template <typename Redis>
    static ruvia::task<void> holdClaim(const Redis& redis, const DebugIdleKeys& keys, std::chrono::milliseconds wait) {
        ruvia::redis_set_options keep;
        keep.expiration_ = ruvia::redis_set_expiration::expires_after(wait + kClaimMargin);
        (void)co_await redis.set(keys.watch, "1", keep);
    }

    template <typename Disable>
    static ruvia::task<void> run(ruvia::web_worker_context& context, DebugIdleKeys keys, std::string id, Disable disable) {
        ruvia::redis_set_options claim;
        claim.condition_ = ruvia::redis_set_condition::if_absent;
        claim.expiration_ = ruvia::redis_set_expiration::expires_after(std::chrono::milliseconds(kDebugIdle) + kClaimMargin);
        if (!(co_await ruvia::redis(context).set(keys.watch, "1", claim)).applied()) {
            co_return;
        }
        auto retryDelay = kRetryInitial;
        while (!context.stop_token().stop_requested()) {
            std::chrono::milliseconds wait{};
            std::string failure;
            try {
                if (const auto remaining = co_await leaseRemaining(ruvia::redis(context), keys)) {
                    wait = *remaining + kWakeMargin;
                    retryDelay = kRetryInitial;
                } else {
                    co_await disable(context, std::string_view(id));
                    (void)co_await ruvia::redis(context).del(keys.watch);
                    co_return;
                }
            } catch (const std::exception& error) {
                failure = error.what();
            } catch (...) {
                failure = "未知错误";
            }
            if (!failure.empty()) {
                LOG_ERROR << "调试空闲关闭失败，" << retryDelay.count() << " ms 后重试 key=" << keys.lease << ": " << failure;
                wait = retryDelay;
                retryDelay = std::min(retryDelay * 2, kRetryMax);
            }
            try {
                co_await holdClaim(ruvia::redis(context), keys, wait);
            } catch (const std::exception& error) {
                LOG_WARN << "调试空闲看守续期失败 key=" << keys.watch << ": " << error.what();
            }
            (void)co_await ruvia::sleep_for(context.worker(), wait, context.stop_token());
        }
    }
};

class LinkService {

  public:
    static LinkService& instance() {
        static thread_local LinkService service;
        return service;
    }

    template <typename Context>
    ruvia::task<LinkPageDataDto> list(Context& c, std::int64_t page, std::int64_t pageSize, std::optional<std::string> keyword, std::optional<std::string> mode, std::optional<std::string> protocol, std::optional<std::string> status) {
        page = std::max<std::int64_t>(1, page);
        pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
        auto countBuilder = db(c).template repository<entities::LinkEntity>().query_builder();
        countBuilder.select({ { "value0", ruvia::db_expr::count() } });
        applyFilters(countBuilder, keyword, mode, protocol, status);
        co_await applyLinkScope(c, countBuilder);
        const auto countRows = co_await countBuilder.get_raw_many();
        const std::int64_t total = countRows.empty()
            ? 0
            : countRows.front()[0].template as<std::int64_t>().value_or(0);

        auto query = linkSelect(db(c));
        applyFilters(query, keyword, mode, protocol, status);
        co_await applyLinkScope(c, query);
        query.order_by((entities::LinkEntity::column<"execution">() == "edge"), ruvia::order_direction::desc)
            .add_order_by(entities::LinkEntity::column<"id">().to_expr(), ruvia::order_direction::desc)
            .limit(static_cast<std::uint64_t>(pageSize))
            .offset(static_cast<std::uint64_t>((page - 1) * pageSize));
        const auto rows = co_await query.get_raw_many();

        ruvia::boxed_array<LinkItemDto> links{};
        co_await fillMany(c, links, rows);
        LinkPageDataDto result{};
        result.set<"list">(std::move(links))
            .template set<"total">(total)
            .template set<"page">(page)
            .template set<"pageSize">(pageSize)
            .template set<"totalPages">(total == 0 ? 0 : (total + pageSize - 1) / pageSize);
        co_return result;
    }

    // Links among `ids` that pass the list filters, in the list row shape (live updates).
    template <typename Context>
    ruvia::task<ruvia::boxed_array<LinkItemDto>> listByIds(Context& c, const std::vector<std::string>& ids, std::optional<std::string> keyword, std::optional<std::string> mode, std::optional<std::string> protocol, std::optional<std::string> status) {
        ruvia::boxed_array<LinkItemDto> links{};
        auto query = linkSelect(db(c));
        const auto values = uuidList(ids);
        if (!values) {
            co_return links;
        }
        applyFilters(query, keyword, mode, protocol, status);
        co_await applyLinkScope(c, query);
        query.and_where(ruvia::db_expr::binary(ruvia::db_expr::column(entities::LinkEntity::column_name<"id">()), ruvia::db_binary_operator::in, *values).is_true());
        const auto rows = co_await query.get_raw_many();
        co_await fillMany(c, links, rows);
        co_return links;
    }

    // Links used by the given devices (deleted ones included): edge links are
    // listed only while a device uses them, so device changes alter their visibility.
    template <typename Context>
    ruvia::task<std::vector<std::string>> linksOfDevices(Context& c, const std::vector<std::string>& deviceIds) {
        std::vector<std::string> result;
        const auto values = uuidList(deviceIds);
        if (!values) {
            co_return result;
        }
        auto queryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder();
        queryBuilder.select({ { "link_id", ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">()).cast(ruvia::db_data_type::text) } }).distinct().where(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::in, *values).is_true());
        const auto rows = co_await queryBuilder.get_raw_many();
        for (const auto& row : rows) {
            if (const auto id = row[0].template as<std::string_view>()) {
                result.emplace_back(*id);
            }
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<LinkItemDto> detail(Context& c, std::string_view id) {
        auto query = linkSelect(db(c));
        query.where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null())
            .limit(1);
        const auto rows = co_await query.get_raw_many();
        if (rows.empty()) {
            service::common::fail(15001, "链路不存在", 404);
        }
        ruvia::boxed_array<LinkItemDto> items{};
        co_await fillMany(c, items, rows);
        if (!c.userId.empty()) {
            const auto ownerId = items.front().template get<"createdBy">() ? items.front().template get<"createdBy">()->view() : std::string_view{};
            const auto edgeNodeId = items.front().template get<"edgeNodeId">() ? items.front().template get<"edgeNodeId">()->view() : std::string_view{};
            co_await requireLinkAccess(c, c.userId, id, ownerId, "read", edgeNodeId);
        }
        co_return std::move(items.front());
    }

    static LinkEnumsDto enums();

    // 客户端、请求和缓存均由接入请求的 Service Worker 持有。
    template <typename Context>
    ruvia::task<std::string> publicIp(Context& c) {
        const auto now = std::chrono::steady_clock::now();
        if (!cachedPublicIp_.empty() && now - publicIpCachedAt_ < std::chrono::minutes(5)) {
            co_return cachedPublicIp_;
        }
        try {
            auto responseResult = co_await c.http_client("link-public-ip").get("/").set_header("Accept", "text/plain").redirects(0).send();
            if (responseResult && responseResult->status().value() == 200) {
                auto response = std::move(*responseResult);
                auto bodyResult = co_await response.bytes(64U * 1024U);
                if (bodyResult) {
                    const auto resolved = parsePublicIp(bodyResult->text());
                    if (!resolved.empty()) {
                        cachedPublicIp_ = resolved;
                        publicIpCachedAt_ = std::chrono::steady_clock::now();
                    }
                }
            }
            // 查询失败保留旧值；首次查询失败仍返回空字符串。
        } catch (const std::logic_error&) {
            // 未配置 PUBLIC_IP_ENDPOINT 时禁用外部公网 IP 探测。
        }
        co_return cachedPublicIp_;
    }

    template <typename Context>
    ruvia::task<void> create(Context& c, const SaveLinkBody& body) {
        if (body.get<"execution">() && body.get<"execution">()->view() == "edge") {
            service::common::fail(15002, "边缘连接参数请在设备表单中配置", 400);
        }
        const auto name = std::string(body.get<"name">().view());
        const auto protocol = std::string(body.get<"protocol">().view());
        const auto& endpoint = body.get<"endpoint">();
        const auto mode = required(endpoint.get<"mode">(), "链路模式不能为空");
        const auto ip = endpoint.get<"ip">() ? std::string(endpoint.get<"ip">()->view()) : "";
        const auto port = endpoint.get<"port">() ? static_cast<std::int64_t>(*endpoint.get<"port">()) : 0;
        const auto status = body.get<"status">() ? std::string(body.get<"status">()->view()) : "enabled";
        validateStatus(status);
        const auto& targets = requiredTargets(endpoint);
        validateConfiguration(mode, protocol, ip, port, targets);
        co_await ensureAvailable(c, name, mode, ip, port, std::nullopt);
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const auto endpointJson = serializeEndpoint(mode, ip, port, targets, service::common::masterSecretKey(c), id);
        co_await db(c).in_transaction([&c, &id, &name, &protocol, &endpointJson, &status](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            entities::LinkEntity link;
            link.set<"id">(id);
            link.set<"name">(name);
            link.set<"protocol">(protocol);
            link.set<"endpoint">(endpointJson);
            link.set<"status">(status);
            link.set<"created_by">(c.userId);
            link.set<"execution">("collector");
            (void)co_await transaction.template repository<entities::LinkEntity>().insert(link);
            co_await service::auth::ResourceAcl::grantCreatorManage(
                transaction,
                c.template worker_state<service::common::UuidV7State>(),
                c.userId,
                "link",
                id
            );
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "created", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<LinkDebugAcquisitionDto>> debugPackets(Context& c, std::string_view id) {
        const auto link = co_await detail(c, id);
        const auto ownerId = link.template get<"createdBy">() ? link.template get<"createdBy">()->view() : std::string_view{};
        const auto edgeNodeId = link.template get<"edgeNodeId">() ? link.template get<"edgeNodeId">()->view() : std::string_view{};
        co_await requireLinkAccess(c, c.userId, id, ownerId, "control", edgeNodeId);
        auto leaseBuilder = db(c).template repository<entities::LinkEntity>().query_builder();
        leaseBuilder.select({ { "debug_enabled", entities::LinkEntity::column<"debug_enabled">().to_expr() } }).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null());
        const auto leaseRows = co_await leaseBuilder.get_raw_many();
        if (!leaseRows.empty() && leaseRows.front()[0].template as<bool>().value_or(false)) {
            co_await DebugIdle::touch(redis(c), debugKeys(id));
        }
        co_return co_await readDebugPackets(c, service::message::packet_log::linkIndexKey(id));
    }

    template <typename AcquisitionDto = LinkDebugAcquisitionDto, typename PacketDto = LinkDebugPacketDto, typename Context>
    static ruvia::task<ruvia::boxed_array<AcquisitionDto>> readDebugPackets(Context& c, std::string_view indexKey) {
        // 有界 ZSET 索引与报文 Hash 的一致性读取需要 Lua，ORM 无原子跨键读取接口。
        static constexpr std::string_view readPackets = R"lua(
local result={}
local count=0
for _,acquisition in ipairs(redis.call('ZREVRANGE',KEYS[1],0,99)) do
    local round=ARGV[1]..acquisition
    local metadata=redis.call('HGETALL',round)
    if #metadata==0 then
        redis.call('ZREM',KEYS[1],acquisition)
    else
        local ids=redis.call('ZRANGE',round..':packets',0,-1)
        if count+#ids>4096 then break end
        local packets={}
        for _,id in ipairs(ids) do
            local fields=redis.call('HGETALL',ARGV[2]..id)
            if #fields>0 then packets[#packets+1]={id,fields} end
        end
        result[#result+1]={acquisition,metadata,packets}
        count=count+#packets
    end
end
return result
)lua";
        const std::vector<std::string_view> keys{ indexKey };
        const std::vector<std::string_view> args{
            service::message::collector::kDebugAcquisitionPrefix,
            service::message::collector::kDebugPacketPrefix
        };
        const auto reply = co_await redis(c).eval(readPackets, keys, args);
        if (reply.kind() != ruvia::redis_value::kind_type::array) {
            service::utils::redis::throwValue("read debug packets", reply);
        }
        ruvia::boxed_array<AcquisitionDto> result{};
        for (const auto& row : reply.array()) {
            if (row.kind() != ruvia::redis_value::kind_type::array || row.array().size() != 3) {
                continue;
            }
            auto& acquisition = result.emplace_back();
            acquisition.template set<"id">(row.array()[0].string());
            const auto metadata = row.array()[1].array();
            for (std::size_t index = 0; index + 1 < metadata.size(); index += 2) {
                const auto field = metadata[index].string();
                const auto value = metadata[index + 1].string();
                if (field == "started_at_ms") {
                    acquisition.template set<"startedAtMs">(value);
                }
                if (field == "finished_at_ms") {
                    acquisition.template set<"finishedAtMs">(value);
                }
                if (field == "last_packet_at_ms") {
                    acquisition.template set<"lastPacketAtMs">(value);
                }
                if (field == "state") {
                    acquisition.template set<"state">(value);
                }
                if (field == "device_id") {
                    acquisition.template set<"deviceId">(value);
                }
            }
            ruvia::boxed_array<PacketDto> packets{};
            for (const auto& packetRow : row.array()[2].array()) {
                const auto fields = packetRow.array()[1].array();
                std::string eventId(packetRow.array()[0].string());
                auto& packet = packets.emplace_back();
                packet.template set<"id">(eventId);
                for (std::size_t index = 0; index + 1 < fields.size(); index += 2) {
                    const auto name = fields[index].string();
                    const auto value = fields[index + 1].string();
                    if (name == "acquisition_id") {
                        packet.template set<"acquisitionId">(value);
                    } else if (name == "device_id") {
                        packet.template set<"deviceId">(value);
                    } else if (name == "direction") {
                        packet.template set<"direction">(value);
                    } else if (name == "source") {
                        packet.template set<"source">(value);
                    } else if (name == "address") {
                        packet.template set<"address">(value);
                    } else if (name == "edge_node_id") {
                        packet.template set<"edgeNodeId">(value);
                    } else if (name == "edge_node_name") {
                        packet.template set<"edgeNodeName">(value);
                    } else if (name == "payload_hex") {
                        packet.template set<"payloadHex">(value);
                    } else if (name == "time_ms") {
                        packet.template set<"timeMs">(value);
                    } else if (name == "transport_status") {
                        packet.template set<"transportStatus">(value);
                    } else if (name == "response_status") {
                        packet.template set<"responseStatus">(value);
                    } else if (name == "parse_status") {
                        packet.template set<"parseStatus">(value);
                    } else if (name == "revision") {
                        packet.template set<"revision">(value);
                    } else if (name == "reply_to_packet_id") {
                        packet.template set<"replyToPacketId">(value);
                    } else if (name == "reason") {
                        packet.template set<"reason">(value);
                    } else if (name == "parsed_json") {
                        packet.template set<"parsedJson">(value);
                    }
                }
            }
            acquisition.template set<"packets">(std::move(packets));
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> setDebug(Context& c, std::string_view id, bool enabled) {
        const auto link = co_await detail(c, id);
        const auto ownerId = link.template get<"createdBy">() ? link.template get<"createdBy">()->view() : std::string_view{};
        const auto edgeNodeId = link.template get<"edgeNodeId">()
            ? std::string(link.template get<"edgeNodeId">()->view())
            : std::string{};
        co_await requireLinkAccess(c, c.userId, id, ownerId, "control", edgeNodeId);
        if (link.template get<"execution">() && link.template get<"execution">()->view() == "edge" && enabled) {
            co_await requireEdgeDebugNode(c, edgeNodeId);
        }
        const auto changed = co_await db(c).in_transaction([&c, id, enabled](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            auto currentBuilder = transaction.template repository<entities::LinkEntity>().query_builder();
            currentBuilder.select({ { "debug_enabled", entities::LinkEntity::column<"debug_enabled">().to_expr() } }).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null()).lock({ .mode_ = ruvia::db_row_lock::update });
            const auto currentRows = co_await currentBuilder.get_raw_many();
            if (currentRows.empty()) {
                service::common::fail(15001, "链路不存在", 404);
            }
            const bool changed = currentRows.front()[0].template as<bool>().value_or(false) != enabled;
            auto queryBuilder = transaction.template repository<entities::LinkEntity>().update_builder();
            queryBuilder.set(entities::LinkEntity::column<"debug_enabled">().set(enabled)).set(entities::LinkEntity::column<"updated_at">().set_now()).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null()).and_where(entities::LinkEntity::column<"debug_enabled">().to_expr().is_distinct_from(ruvia::db_expr::value(enabled))).returning({ { "id", entities::LinkEntity::column<"id">().to_expr() } });
            if (changed) {
                (void)co_await queryBuilder.get_raw_many();
                co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
            }
            co_return changed;
        });
        if (changed) {
            co_await service::system::OutboxService::notifyCommitted(c);
        }
        if (enabled) {
            co_await DebugIdle::touch(redis(c), debugKeys(id));
            DebugIdle::watch(
                c.template worker_state<ruvia::web_worker_ref>(),
                debugKeys(id),
                std::string(id),
                [](ruvia::web_worker_context& ctx, std::string_view linkId) -> ruvia::task<void> {
                    co_await LinkService::instance().disableExpiredDebug(ctx, linkId);
                }
            );
        } else {
            co_await DebugIdle::clear(redis(c), debugKeys(id));
        }
        if (changed && !edgeNodeId.empty() && (enabled || co_await edgeDebugNodeAvailable(c, edgeNodeId))) {
            try {
                (void)co_await service::edge_node::EdgeService::queueSnapshot(c, edgeNodeId, c.userId);
            } catch (...) {
                service::common::fail(15010, "调试设置已保存，下发未成功，请从边缘节点同步配置重试", 502);
            }
        }
    }

    template <typename Database>
    static auto expiredDebugQuery(Database&& database, std::string_view id) {
        auto query = database.template repository<entities::LinkEntity>().query_builder();
        query.select({ { "debug_enabled", entities::LinkEntity::column<"debug_enabled">().to_expr() }, { "created_by", entities::LinkEntity::column<"created_by">().to_expr().cast(ruvia::db_data_type::text) }, { "edge_node_id", sql::emptyText(entities::LinkEntity::column_name<"edge_node_id">()) } })
            .where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null());
        return query;
    }

    // 已授权的调试订阅保活时续租；租约已清除（调试已关闭）时不重新建立。
    template <typename Context>
    ruvia::task<void> extendDebugLease(Context& c, std::string_view id) {
        co_await DebugIdle::extend(redis(c), debugKeys(id));
    }

    template <typename Context>
    ruvia::task<void> disableExpiredDebug(Context& c, std::string_view id) {
        if (co_await DebugIdle::leased(redis(c), debugKeys(id))) {
            co_return;
        }
        auto lookup = expiredDebugQuery(db(c), id);
        const auto rows = co_await lookup.get_raw_many();
        if (rows.empty() || !rows.front()[0].template as<bool>().value_or(false)) {
            co_return;
        }
        const auto actor = rows.front()[1].template as<std::string>().value_or(std::string{});
        const auto edgeNodeId = rows.front()[2].template as<std::string>().value_or(std::string{});
        const auto changed = co_await db(c).in_transaction([&c, id](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            auto lockedLookup = expiredDebugQuery(transaction, id);
            lockedLookup.lock({ .mode_ = ruvia::db_row_lock::update });
            const auto current = co_await lockedLookup.get_raw_many();
            if (current.empty() || !current.front()[0].template as<bool>().value_or(false)) {
                co_return false;
            }
            auto queryBuilder = transaction.template repository<entities::LinkEntity>().update_builder();
            queryBuilder.set(entities::LinkEntity::column<"debug_enabled">().set(false)).set(entities::LinkEntity::column<"updated_at">().set_now()).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null()).and_where(entities::LinkEntity::column<"debug_enabled">().to_expr() == true).returning({ { "id", entities::LinkEntity::column<"id">().to_expr() } });
            const auto queryRows = co_await queryBuilder.get_raw_many();
            if (queryRows.empty()) {
                co_return false;
            }
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
            co_return true;
        });
        if (!changed) {
            co_return;
        }
        co_await service::system::OutboxService::notifyCommitted(c);
        if (!edgeNodeId.empty() && ruvia::uuid::try_parse(actor) && co_await edgeDebugNodeAvailable(c, edgeNodeId)) {
            (void)co_await service::edge_node::EdgeService::queueSnapshot(c, edgeNodeId, actor);
        }
    }

    template <typename Context>
    ruvia::task<void> update(Context& c, std::string_view id, const SaveLinkBody& body) {
        if (body.get<"execution">() && body.get<"execution">()->view() == "edge") {
            service::common::fail(15002, "边缘连接参数请在设备表单中配置", 400);
        }
        auto lookupBuilder = db(c).template repository<entities::LinkEntity>().query_builder();
        lookupBuilder.select({ { "endpoint", ruvia::pg_expr::json_get_text(entities::LinkEntity::column<"endpoint">().to_expr(), "mode") }, { "protocol", entities::LinkEntity::column<"protocol">().to_expr() }, { "created_by", entities::LinkEntity::column<"created_by">().to_expr().cast(ruvia::db_data_type::text) }, { "endpoint_json", entities::LinkEntity::column<"endpoint">().to_expr().cast(ruvia::db_data_type::text) } }).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null() && entities::LinkEntity::column<"execution">() == "collector").limit(1);
        const auto rows = co_await lookupBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(15001, "链路不存在", 404);
        }
        co_await requireLinkAccess(c, c.userId, id, rows.front()[2].template as<std::string_view>().value_or(std::string_view{}), "write");
        const auto existingPasswords = extractStoredMqttPasswords(rows.front()[3].template as<std::string_view>().value_or(std::string_view{}));

        const auto name = std::string(body.get<"name">().view());
        const auto protocol = std::string(body.get<"protocol">().view());
        const auto& endpoint = body.get<"endpoint">();
        const auto mode = required(endpoint.get<"mode">(), "链路模式不能为空");
        if (mode != rows.front()[0].template as<std::string_view>().value_or(std::string_view{}) || protocol != rows.front()[1].template as<std::string_view>().value_or(std::string_view{})) {
            service::common::fail(15006, "链路模式和协议创建后不能修改", 400);
        }
        const auto ip = endpoint.get<"ip">() ? std::string(endpoint.get<"ip">()->view()) : "";
        const auto port = endpoint.get<"port">() ? static_cast<std::int64_t>(*endpoint.get<"port">()) : 0;
        const auto status = body.get<"status">() ? std::string(body.get<"status">()->view()) : "enabled";
        validateStatus(status);
        const auto& targets = requiredTargets(endpoint);
        validateConfiguration(mode, protocol, ip, port, targets, &existingPasswords);
        co_await ensureAvailable(c, name, mode, ip, port, std::string(id));
        const auto endpointJson = serializeEndpoint(mode, ip, port, targets, service::common::masterSecretKey(c), id, &existingPasswords);
        const auto changed = co_await db(c).in_transaction([&c, id, &name, &endpointJson, &status](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            auto queryBuilder = transaction.template repository<entities::LinkEntity>().update_builder();
            queryBuilder.set(entities::LinkEntity::column<"name">().set(name)).set(entities::LinkEntity::column<"endpoint">().set(ruvia::db_expr::value(endpointJson).cast(ruvia::db_data_type::jsonb))).set(entities::LinkEntity::column<"status">().set(status)).set(entities::LinkEntity::column<"updated_at">().set_now()).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null() && entities::LinkEntity::column<"execution">() == "collector");
            const auto nameChanged = entities::LinkEntity::column<"name">().to_expr().is_distinct_from(ruvia::db_expr::value(name));
            const auto endpointChanged = entities::LinkEntity::column<"endpoint">().to_expr().is_distinct_from(ruvia::db_expr::value(endpointJson).cast(ruvia::db_data_type::jsonb));
            const auto statusChanged = entities::LinkEntity::column<"status">().to_expr().is_distinct_from(ruvia::db_expr::value(status));
            queryBuilder.and_where((nameChanged || endpointChanged) || statusChanged);
            const auto updated = co_await queryBuilder.execute();
            if (updated.affected_rows() == 0) {
                co_return false;
            }
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
            co_return true;
        });
        if (changed) {
            co_await service::system::OutboxService::notifyCommitted(c);
        }
    }

    template <typename Context>
    ruvia::task<void> remove(Context& c, std::string_view id) {
        co_await db(c).in_transaction([&c, id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            ruvia::db_find_options options;
            options.where_ = entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null();
            const auto link = co_await transaction.template repository<entities::LinkEntity>().find_first(options);
            if (!link) {
                service::common::fail(15001, "链路不存在", 404);
            }
            if (link->template get<"execution">() == "edge") {
                service::common::fail(15002, "边缘连接由设备配置管理，不能单独删除", 400);
            }
            co_await requireLinkAccess(transaction, c.userId, id, link->template get<"created_by">(), "manage");
            ruvia::db_find_options used;
            used.where_ = service::device::entities::DeviceEntity::column<"link_id">() == id &&
                service::device::entities::DeviceEntity::column<"deleted_at">().is_null();
            if (co_await transaction.template repository<service::device::entities::DeviceEntity>().exists(used)) {
                service::common::fail(15008, "链路已被设备使用，请先删除关联设备", 409);
            }
            const ruvia::db_assignment deletionChanges[]{
                { entities::LinkEntity::column_name<"deleted_at">(), ruvia::db_expr::now() },
                { entities::LinkEntity::column_name<"updated_at">(), ruvia::db_expr::now() }
            };
            (void)co_await transaction.template repository<entities::LinkEntity>().update(
                entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null(),
                deletionChanges
            );
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "link", "deleted", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<std::string> configureDeviceEndpoint(Context& c, ruvia::db_transaction& tx, const SaveLinkBody& body, std::string_view deviceId = {}) {
        const auto name = std::string(body.get<"name">().view());
        const auto protocol = std::string(body.get<"protocol">().view());
        const auto nodeId = required(body.get<"edgeNodeId">(), "请选择边缘节点");
        validateNodeId(nodeId);
        const auto& endpoint = body.get<"endpoint">();
        const auto transport = required(endpoint.get<"transport">(), "请选择传输类型");
        const auto interfaceName = transport == "io" ? std::string{} : required(endpoint.get<"interfaceName">(), "请选择接口");
        validateEdgeEndpoint(endpoint, protocol, transport, interfaceName);
        auto nodeQueryBuilder = tx.template repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
        nodeQueryBuilder.select({ { "value0", sql::integer(1) } }).where(service::edge_node::entities::EdgeNodeEntity::column<"id">().to_expr() == sql::uuid(nodeId)).and_where(service::edge_node::entities::EdgeNodeEntity::column<"enrollment_status">().to_expr() == "approved").and_where(ruvia::pg_expr::json_get_text(service::edge_node::entities::EdgeNodeEntity::column<"capability">().to_expr(), "deviceConfig") == "true");
        if (protocol == "MC" || protocol == "FINS" || protocol == "DLT645" || protocol == "ExternalIO") {
            nodeQueryBuilder.and_where(ruvia::db_expr::call("jsonb_exists", { ruvia::pg_expr::json_get(service::edge_node::entities::EdgeNodeEntity::column<"capability">().to_expr(), "protocols"), ruvia::db_expr::value(protocol) }).is_true());
        }
        const auto node = co_await nodeQueryBuilder.get_raw_many();
        if (node.empty()) {
            service::common::fail(15002, "节点未批准或不支持采集配置", 400);
        }
        if (transport == "serial") {
            auto serialQueryBuilder = tx.template repository<service::edge_node::entities::EdgeNodeSerialEntity>().query_builder();
            serialQueryBuilder.select({ { "value0", sql::integer(1) } }).where(service::edge_node::entities::EdgeNodeSerialEntity::column<"node_id">().to_expr() == sql::uuid(nodeId)).and_where(service::edge_node::entities::EdgeNodeSerialEntity::column<"path">().to_expr() == interfaceName).and_where(service::edge_node::entities::EdgeNodeSerialEntity::column<"available">().to_expr().is_true());
            const auto serial = co_await serialQueryBuilder.get_raw_many();
            if (serial.empty()) {
                service::common::fail(15009, "所选串口不存在或当前不可用", 409);
            }
        } else if (transport == "tcp") {
            auto networkQueryBuilder = tx.template repository<service::edge_node::entities::EdgeNodeInterfaceEntity>().query_builder();
            networkQueryBuilder.select({ { "ipv4", service::edge_node::entities::EdgeNodeInterfaceEntity::column<"ipv4">().to_expr() } }).where(service::edge_node::entities::EdgeNodeInterfaceEntity::column<"node_id">().to_expr() == sql::uuid(nodeId)).and_where(service::edge_node::entities::EdgeNodeInterfaceEntity::column<"name">().to_expr() == interfaceName).and_where(ruvia::db_expr::coalesce({ service::edge_node::entities::EdgeNodeInterfaceEntity::column<"ipv4">().to_expr(), ruvia::db_expr::value("") }) != "").limit(1);
            const auto network = co_await networkQueryBuilder.get_raw_many();
            if (network.empty()) {
                service::common::fail(15009, "所选网口不存在或未上报 IPv4", 409);
            }
            const auto mode = endpoint.get<"mode">()->view();
            const auto ip = endpoint.get<"ip">()->view();
            if ((protocol == "S7" && mode != "TCP Client") || (protocol == "SL651" && mode != "TCP Server")) {
                service::common::fail(15002, "协议不支持所选 TCP 模式", 400);
            }
            if (mode == "TCP Server" && ip != "0.0.0.0" && ip != network.front()[0].template as<std::string_view>().value_or("")) {
                service::common::fail(15002, "监听地址必须是所选网口地址", 400);
            }
        }
        std::string endpointJson = "{\"transport\":\"";
        service::utils::appendJsonEscaped(endpointJson, transport);
        endpointJson += '"';
        if (transport != "io") {
            endpointJson += ",\"interface\":\"";
            service::utils::appendJsonEscaped(endpointJson, interfaceName);
            endpointJson += '"';
        }
        if (transport == "serial") {
            endpointJson += ",\"baud_rate\":" + std::to_string(endpoint.get<"baudRate">().value_or(9600));
            endpointJson += ",\"data_bits\":" + std::to_string(endpoint.get<"dataBits">().value_or(8));
            endpointJson += ",\"stop_bits\":" + std::to_string(endpoint.get<"stopBits">().value_or(1));
            endpointJson += ",\"parity\":\"";
            service::utils::appendJsonEscaped(endpointJson, endpoint.get<"parity">() ? endpoint.get<"parity">()->view() : std::string_view("none"));
            endpointJson += endpoint.get<"rs485">().value_or(false) ? "\",\"rs485\":true" : "\",\"rs485\":false";
        } else if (transport == "tcp") {
            endpointJson += ",\"mode\":\"";
            service::utils::appendJsonEscaped(endpointJson, endpoint.get<"mode">()->view());
            endpointJson += "\",\"ip\":\"";
            service::utils::appendJsonEscaped(endpointJson, endpoint.get<"ip">()->view());
            endpointJson += "\",\"port\":" + std::to_string(*endpoint.get<"port">());
        }
        endpointJson += '}';
        // Serialize endpoint resolution within a node. IO devices own logical endpoints.
        auto nodeLockBuilder = tx.template repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
        nodeLockBuilder.select({ { "id", service::edge_node::entities::EdgeNodeEntity::column<"id">().to_expr() } }).where(service::edge_node::entities::EdgeNodeEntity::column<"id">().to_expr() == sql::uuid(nodeId));
        nodeLockBuilder.lock({ .mode_ = ruvia::db_row_lock::update });
        (void)co_await nodeLockBuilder.get_raw_many();
        const auto existingEndpoint = entities::LinkEntity::column<"endpoint">().to_expr();
        ruvia::db_expr sameSettings = (entities::LinkEntity::column<"protocol">() == protocol);
        auto compareSetting = [&](std::string_view key, std::string_view value, std::string_view fallback = "") {
            sameSettings = ruvia::db_expr::binary(sameSettings, ruvia::db_binary_operator::and_, ruvia::db_expr::binary(ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(existingEndpoint, key), ruvia::db_expr::value(fallback) }), ruvia::db_binary_operator::equal, ruvia::db_expr::value(value)));
        };
        if (transport == "serial") {
            compareSetting("baud_rate", std::to_string(endpoint.get<"baudRate">().value_or(9600)), "9600");
            compareSetting("data_bits", std::to_string(endpoint.get<"dataBits">().value_or(8)), "8");
            compareSetting("stop_bits", std::to_string(endpoint.get<"stopBits">().value_or(1)), "1");
            compareSetting("parity", endpoint.get<"parity">() ? endpoint.get<"parity">()->view() : std::string_view("none"), "none");
            compareSetting("rs485", endpoint.get<"rs485">().value_or(false) ? "true" : "false", "false");
        }
        auto existingBuilder = tx.template repository<entities::LinkEntity>().query_builder();
        existingBuilder.select({ { "id", sql::text(entities::LinkEntity::column<"id">().to_expr()) }, { "value1", sameSettings }, { "protocol", entities::LinkEntity::column<"protocol">().to_expr() } }).where(entities::LinkEntity::column<"execution">() == "edge" && entities::LinkEntity::column<"edge_node_id">() == nodeId && entities::LinkEntity::column<"deleted_at">().is_null());
        existingBuilder.and_where(ruvia::pg_expr::json_get_text(existingEndpoint, "transport") == transport);
        if (transport != "io") {
            existingBuilder.and_where(ruvia::pg_expr::json_get_text(existingEndpoint, "interface") == interfaceName);
        }
        if (transport == "tcp") {
            existingBuilder.and_where(ruvia::pg_expr::json_get_text(existingEndpoint, "mode") == ruvia::db_expr::value(endpoint.get<"mode">()->view())).and_where(ruvia::pg_expr::json_get_text(existingEndpoint, "ip") == ruvia::db_expr::value(endpoint.get<"ip">()->view())).and_where(ruvia::pg_expr::json_get_text(existingEndpoint, "port") == ruvia::db_expr::value(std::to_string(*endpoint.get<"port">())));
        } else if (transport == "io") {
            if (deviceId.empty()) {
                existingBuilder.and_where(ruvia::db_expr::value(false).is_true());
            } else {
                ruvia::db_query device;
                device.select(ruvia::db_expr::value(1)).from(service::device::entities::DeviceEntity::table_name(), "io_device").where(service::device::entities::DeviceEntity::column<"id">().with_alias("io_device").to_expr() == sql::uuid(deviceId)).and_where(service::device::entities::DeviceEntity::column<"link_id">().with_alias("io_device").to_expr() == entities::LinkEntity::column<"id">().with_alias("link").to_expr());
                existingBuilder.and_where(ruvia::db_predicate::exists(device));
            }
        }
        existingBuilder.limit(1);
        const auto matches = co_await existingBuilder.get_raw_many();
        if (!matches.empty()) {
            const auto id = matches.front()[0].template as<std::string>().value_or(std::string{});
            const bool same = matches.front()[1].template as<bool>().value_or(false);
            if (!same) {
                auto attachedBuilder = tx.template repository<service::device::entities::DeviceEntity>().query_builder();
                attachedBuilder.select({ { "value0", ruvia::db_expr::value(1) } }).where(service::device::entities::DeviceEntity::column<"link_id">() == id && service::device::entities::DeviceEntity::column<"deleted_at">().is_null());
                if (!deviceId.empty() && matches.front()[2].template as<std::string_view>().value_or("") == protocol) {
                    attachedBuilder.and_where(service::device::entities::DeviceEntity::column<"id">() != deviceId);
                }
                const auto attachedRows = co_await attachedBuilder.get_raw_many();
                if (!attachedRows.empty()) {
                    service::common::fail(15009, "该接口已被设备使用，连接协议及共享串口参数必须一致", 409);
                }
            }
            auto updateBuilder = tx.template repository<entities::LinkEntity>().update_builder();
            updateBuilder.set(entities::LinkEntity::column<"status">().set("enabled")).where(entities::LinkEntity::column<"id">() == id);
            if (!same) {
                updateBuilder.set(entities::LinkEntity::column<"protocol">().set(protocol)).set(entities::LinkEntity::column<"endpoint">().set(ruvia::db_expr::value(endpointJson).cast(ruvia::db_data_type::jsonb))).set(entities::LinkEntity::column<"updated_at">().set_now());
            } else {
                updateBuilder.and_where(entities::LinkEntity::column<"status">() != "enabled");
            }
            (void)co_await updateBuilder.execute();
            co_return id;
        }
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        auto nameEnd = std::min<std::size_t>(name.size(), 60);
        while (nameEnd < name.size() && nameEnd > 0 && (static_cast<unsigned char>(name[nameEnd]) & 0xc0) == 0x80) {
            --nameEnd;
        }
        const auto endpointName = name.substr(0, nameEnd) + " [" + id + "]";
        const std::array<std::string_view, 8> queryColumns{ entities::LinkEntity::column_name<"id">(), entities::LinkEntity::column_name<"name">(), entities::LinkEntity::column_name<"protocol">(), entities::LinkEntity::column_name<"endpoint">(), entities::LinkEntity::column_name<"status">(), entities::LinkEntity::column_name<"created_by">(), entities::LinkEntity::column_name<"execution">(), entities::LinkEntity::column_name<"edge_node_id">() };
        auto queryBuilder = tx.template repository<entities::LinkEntity>().insert_builder();
        ruvia::db_values_builder queryValues(queryColumns);
        queryValues.row({ sql::uuid(id), ruvia::db_expr::value(endpointName), ruvia::db_expr::value(protocol), ruvia::db_expr::value(endpointJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::value("enabled"), sql::uuid(c.userId), ruvia::db_expr::value("edge"), sql::uuid(nodeId) });
        queryBuilder.insert_from(queryColumns, queryValues.query());
        (void)co_await queryBuilder.execute();
        co_return id;
    }

    template <typename Context>
    ruvia::task<void> retireUnusedDeviceEndpoint(Context& c, ruvia::db_transaction& tx, std::string_view id) {
        ruvia::db_query attached;
        attached.select(ruvia::db_expr::value(1)).from(service::device::entities::DeviceEntity::table_name()).where(service::device::entities::DeviceEntity::column<"link_id">() == id && service::device::entities::DeviceEntity::column<"deleted_at">().is_null());
        auto disableBuilder = tx.template repository<entities::LinkEntity>().update_builder();
        disableBuilder.set(entities::LinkEntity::column<"status">().set("disabled")).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"execution">() == "edge" && entities::LinkEntity::column<"status">() != "disabled").and_where(ruvia::db_predicate::not_exists(attached));
        (void)co_await disableBuilder.execute();
    }

  private:
    static std::string required(const std::optional<ruvia::string>& value, std::string_view message);

    static const ruvia::array<LinkTargetBody>& requiredTargets(const LinkEndpointBody& endpoint);

    static void validateStatus(std::string_view status);

    static void validateNodeId(std::string_view nodeId);

    static void validateEdgeEndpoint(const LinkEndpointBody& endpoint, std::string_view protocol, std::string_view transport, std::string_view interfaceName);

    template <typename Targets>
    static void validateConfiguration(
        std::string_view mode,
        std::string_view protocol,
        std::string_view ip,
        std::int64_t port,
        const Targets& targets,
        const std::map<std::string, std::string, std::less<>>* existingPasswords = nullptr
    ) {
        if (mode != "TCP Server" && mode != "TCP Client") {
            service::common::fail(15003, "链路模式无效", 400);
        }
        if (protocol != "SL651" && protocol != "Modbus" && protocol != "S7" && protocol != "MC" && protocol != "FINS" && protocol != "DLT645" && protocol != "MQTT") {
            service::common::fail(15003, "协议无效", 400);
        }
        if (protocol == "SL651" && mode != "TCP Server") {
            service::common::fail(15003, "SL651 只支持 TCP Server 模式", 400);
        }
        if (protocol == "MQTT" && mode != "TCP Client") {
            service::common::fail(15003, "MQTT Client 只支持 TCP Client 模式", 400);
        }
        if (mode == "TCP Server") {
            if (ip != "0.0.0.0") {
                service::common::fail(15003, "TCP Server 监听 IP 必须是 0.0.0.0", 400);
            }
            if (port < 1 || port > 65535) {
                service::common::fail(15003, "TCP Server 必须配置有效的监听端口", 400);
            }
            if (!targets.empty()) {
                service::common::fail(15003, "TCP Server 不能配置目标地址", 400);
            }
            return;
        }
        if (!ip.empty() || port != 0) {
            service::common::fail(15003, "TCP Client 不能配置监听地址", 400);
        }
        if (targets.empty()) {
            service::common::fail(15003, "TCP Client 至少需要一个目标地址", 400);
        }
        std::set<std::string> ids;
        std::set<std::string> endpoints;
        for (const auto& target : targets) {
            const auto& mqtt = target.template get<"mqtt">();
            if (protocol == "MQTT" && (!mqtt || mqtt->template get<"clientId">().view().empty())) {
                service::common::fail(15003, "MQTT 目标必须配置 Client ID", 400);
            }
            const auto idView = target.template get<"id">().view();
            const bool hasSubmittedPassword = mqtt && mqtt->template get<"password">() && !mqtt->template get<"password">()->view().empty();
            const bool preservesStoredPassword = mqtt && !mqtt->template is_present<"password">() && existingPasswords != nullptr && [&] {
                const auto found = existingPasswords->find(idView);
                return found != existingPasswords->end() && !found->second.empty();
            }();
            if ((hasSubmittedPassword || preservesStoredPassword) &&
                (!mqtt->template get<"username">() || mqtt->template get<"username">()->view().empty())) {
                service::common::fail(15003, "MQTT 密码需要同时配置用户名", 400);
            }
            const auto id = std::string(target.template get<"id">().view());
            const auto name = std::string(target.template get<"name">().view());
            const auto targetIp = std::string(target.template get<"ip">().view());
            const auto targetPort = static_cast<std::int64_t>(target.template get<"port">());
            const auto targetStatus = target.template get<"status">()
                ? std::string(target.template get<"status">()->view())
                : "enabled";
            if (targetStatus != "enabled" && targetStatus != "disabled") {
                service::common::fail(15003, "目标状态无效", 400);
            }
            const auto brokerHost = [&] {
                std::error_code error;
                (void)asio::ip::make_address(targetIp, error);
                if (!error) {
                    return true;
                }
                std::string_view host = targetIp;
                if (host.ends_with('.')) {
                    host.remove_suffix(1);
                }
                if (host.empty() || host.size() > 253) {
                    return false;
                }
                for (const auto label : service::utils::splitPayload(host, ".")) {
                    if (label.empty() || label.size() > 63 || label.front() == '-' || label.back() == '-') {
                        return false;
                    }
                    for (const unsigned char ch : label) {
                        if (!((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-')) {
                            return false;
                        }
                    }
                }
                return true;
            };
            if (name.empty() || !(protocol == "MQTT" ? brokerHost() : isIpv4(targetIp)) || targetPort < 1 || targetPort > 65535) {
                service::common::fail(15003, "目标地址配置无效", 400);
            }
            if (!ids.emplace(id).second) {
                service::common::fail(15004, "同一链路内目标 ID 不能重复", 409);
            }
            if (!endpoints.emplace(targetIp + ":" + std::to_string(targetPort)).second) {
                service::common::fail(15004, "同一链路内目标地址不能重复", 409);
            }
        }
    }

    static bool isIpv4(std::string_view value);

    static DebugIdleKeys debugKeys(std::string_view id);

    static ruvia::db_expr displayName();

    template <typename Context>
    static ruvia::task<bool> edgeDebugNodeAvailable(Context& c, std::string_view nodeId) {
        if (!ruvia::uuid::try_parse(nodeId)) {
            co_return false;
        }
        auto queryBuilder = db(c).template repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
        queryBuilder.select({ { "enrollment_status", service::edge_node::entities::EdgeNodeEntity::column<"enrollment_status">().to_expr() }, { "capability", ruvia::pg_expr::json_get_text(service::edge_node::entities::EdgeNodeEntity::column<"capability">().to_expr(), "deviceConfig") } }).where(service::edge_node::entities::EdgeNodeEntity::column<"id">() == nodeId);
        const auto rows = co_await queryBuilder.get_raw_many();
        co_return !rows.empty() && rows.front()[0].template as<std::string_view>().value_or("") == "approved" &&
            rows.front()[1].template as<std::string_view>().value_or("") == "true";
    }

    template <typename Context>
    static ruvia::task<void> requireEdgeDebugNode(Context& c, std::string_view nodeId) {
        if (!co_await edgeDebugNodeAvailable(c, nodeId)) {
            service::common::fail(15009, "节点未批准或不支持链路调试配置", 409);
        }
    }

    // Change-feed ids come from producers outside this request; only UUIDs reach
    // SQL casts. nullopt when no valid id remains.
    static std::optional<ruvia::db_expr> uuidList(const std::vector<std::string>& ids);

    template <typename Database>
    static auto linkSelect(Database&& database) {
        const auto endpoint = entities::LinkEntity::column<"endpoint">().to_expr();
        const auto endpointPort = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "port"), ruvia::db_expr::value("")), ruvia::db_expr::value("0") });
        auto queryBuilder = database.template repository<entities::LinkEntity>().query_builder();
        queryBuilder.select({ { "id", sql::text(entities::LinkEntity::column<"id">().to_expr()) }, { "value1", displayName() }, { "protocol", entities::LinkEntity::column<"protocol">().to_expr() }, { "value3", ruvia::pg_expr::json_get_text(endpoint, "mode") }, { "value4", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(endpoint, "ip"), ruvia::db_expr::value("") }) }, { "value5", endpointPort }, { "status", entities::LinkEntity::column<"status">().to_expr() }, { "created_by", sql::text(entities::LinkEntity::column<"created_by">().to_expr()) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::LinkEntity::column<"created_at">().to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::LinkEntity::column<"updated_at">().to_expr() }) }, { "execution", entities::LinkEntity::column<"execution">().to_expr() }, { "edge_node_id", sql::emptyText(entities::LinkEntity::column_name<"edge_node_id">()) }, { "debug_enabled", entities::LinkEntity::column<"debug_enabled">().to_expr() }, { "endpoint", endpoint.cast(ruvia::db_data_type::text) } });
        return queryBuilder;
    }

    static void applyFilters(auto& target, const std::optional<std::string>& keyword, const std::optional<std::string>& mode, const std::optional<std::string>& protocol, const std::optional<std::string>& status) {
        target.where(entities::LinkEntity::column<"deleted_at">().is_null());
        static constexpr std::string_view kDeviceAlias = "linked_device";
        ruvia::db_query devices;
        devices.select(ruvia::db_expr::value(1)).from(service::device::entities::DeviceEntity::table_name(), kDeviceAlias).where(service::device::entities::DeviceEntity::column<"link_id">().with_alias(kDeviceAlias).to_expr() == entities::LinkEntity::column<"id">().to_expr()).and_where(service::device::entities::DeviceEntity::column<"deleted_at">().with_alias(kDeviceAlias).to_expr().is_null());
        target.and_where((entities::LinkEntity::column<"execution">() == "collector") || ruvia::db_predicate::exists(devices));

        if (keyword && !keyword->empty()) {
            target.and_where(ruvia::pg_expr::ilike(displayName(), "%" + *keyword + "%"));
        }
        if (mode && !mode->empty()) {
            target.and_where(ruvia::pg_expr::json_get_text(entities::LinkEntity::column<"endpoint">().to_expr(), "mode") == ruvia::db_expr::value(*mode));
        }
        if (protocol && !protocol->empty()) {
            target.and_where(entities::LinkEntity::column<"protocol">() == *protocol);
        }
        if (status && !status->empty()) {
            target.and_where(entities::LinkEntity::column<"status">() == *status);
        }
    }

    static std::string jsonFieldText(const ruvia::json_value& object, std::string_view key, std::string_view fallback = {});

    static void fillEndpointFromJson(LinkEndpointDto& endpoint, const ruvia::json_value& parsed);

    template <typename Context, typename Rows>
    ruvia::task<void> fillMany(Context& c, ruvia::boxed_array<LinkItemDto>& out, const Rows& rows) {
        if (rows.empty()) {
            co_return;
        }
        std::vector<std::string> ids;
        ids.reserve(rows.size());
        for (const auto& row : rows) {
            ids.emplace_back(row[0].template as<std::string_view>().value_or(std::string_view{}));
        }
        const auto runtimes = co_await loadRuntimeStatusBatch(c, ids);
        for (std::size_t rowIndex = 0; rowIndex < rows.size(); ++rowIndex) {
            const auto& row = rows[rowIndex];
            const auto& id = ids[rowIndex];
            const auto& runtime = runtimes[rowIndex];
            auto& item = out.emplace_back();

            ruvia::boxed_array<ruvia::string> clients{};
            const auto clientText = runtime.text("clients");
            std::size_t start = 0;
            while (start < clientText.size()) {
                const auto end = clientText.find('\n', start);
                clients.emplace_back(clientText.substr(start, end == std::string::npos ? std::string::npos : end - start));
                if (end == std::string::npos) {
                    break;
                }
                start = end + 1;
            }
            RuntimeDto runtimeDto{};
            runtimeDto.set<"state">(runtime.text("state", "stopped"));
            runtimeDto.set<"reason">(runtime.text("state_reason"));
            runtimeDto.set<"error">(runtime.text("error"));
            runtimeDto.set<"clientCount">(runtime.integer("connection_count"));
            runtimeDto.set<"clients">(std::move(clients));
            const auto lastActivityAt = runtime.integer("last_activity_at_ms");
            if (lastActivityAt > 0) {
                runtimeDto.set<"lastActivityAt">(
                    service::common::utcTimestampFromMilliseconds(lastActivityAt)
                );
            }
            const auto execution = row[10].template as<std::string_view>().value_or("collector");
            item.set<"id">(id);
            item.set<"name">(row[1].template as<std::string_view>().value_or(std::string_view{}));
            item.set<"protocol">(row[2].template as<std::string_view>().value_or(std::string_view{}));
            item.set<"status">(row[6].template as<std::string_view>().value_or(std::string_view{}));
            item.set<"runtime">(std::move(runtimeDto));
            item.set<"createdBy">(row[7].template as<std::string_view>().value_or(std::string_view{}));
            item.set<"createdAt">(row[8].template as<std::string_view>().value_or(std::string_view{}));
            item.set<"updatedAt">(row[9].template as<std::string_view>().value_or(std::string_view{}));
            item.set<"debugEnabled">(row[12].template as<bool>().value_or(false));
            item.set<"execution">(execution);
            item.set<"edgeNodeId">(row[11].template as<std::string_view>().value_or(""));

            LinkEndpointDto endpoint{};
            endpoint.set<"mode">(row[3].template as<std::string_view>().value_or(std::string_view{}));
            endpoint.set<"ip">(row[4].template as<std::string_view>().value_or(std::string_view{}));
            endpoint.set<"port">(row[5].template as<std::int64_t>().value_or(0));
            if (const auto endpointText = row[13].template as<std::string_view>(); endpointText && !endpointText->empty()) {
                if (const auto parsed = ruvia::json_value::parse(*endpointText); parsed.has_value() && parsed.value().is_object()) {
                    endpoint.set<"targets">(loadTargetsFromJson(parsed.value(), runtime));
                    if (execution == "edge") {
                        fillEndpointFromJson(endpoint, parsed.value());
                    }
                } else {
                    endpoint.set<"targets">(ruvia::boxed_array<LinkTargetDto>{});
                }
            } else {
                endpoint.set<"targets">(ruvia::boxed_array<LinkTargetDto>{});
            }
            item.set<"endpoint">(std::move(endpoint));
        }
    }

    static int runtimeStateRank(std::string_view state, std::string_view reason);

    static void mergeRuntimeState(entities::LinkRuntimeRecord& aggregate, const entities::LinkRuntimeRecord& worker, const std::string& prefix = {});

    static void normalizeStandbyState(entities::LinkRuntimeRecord& status, const std::string& prefix = {});

    static std::int64_t toInt(std::string_view value);

    static std::string parsePublicIp(std::string_view body);

    template <typename Context>
    static ruvia::task<std::vector<entities::LinkRuntimeRecord>> loadRuntimeStatusBatch(Context& c, const std::vector<std::string>& ids) {
        std::vector<entities::LinkRuntimeRecord> statuses(ids.size());
        if (ids.empty()) {
            co_return statuses;
        }
        static constexpr std::string_view kBatchRuntimeScript = R"lua(
local slots = tonumber(ARGV[1])
local res = {}
for i = 1, #KEYS do
    local owner = redis.call('GET', KEYS[i])
    if owner then
        local entries = {}
        local prefix = ARGV[i + 1]
        for w = 0, slots - 1 do
            local key = prefix .. owner .. ':' .. w
            local h = redis.call('HGETALL', key)
            if #h > 0 then
                entries[#entries + 1] = { key, h }
            end
        end
        res[i] = entries
    else
        res[i] = {}
    end
end
return res
)lua";
        try {
            const auto configuredCollectors = c.env().template get<std::size_t>("COLLECTOR_WORKERS").value_or(0);
            const auto fallbackSlots = std::max<unsigned>(std::thread::hardware_concurrency(), 8U);
            const auto workerSlots = std::clamp<std::size_t>(std::max<std::size_t>(configuredCollectors, fallbackSlots), 8, 64);

            std::vector<std::string> ownerKeys;
            std::vector<std::string> prefixes;
            ownerKeys.reserve(ids.size());
            prefixes.reserve(ids.size());
            std::vector<std::string_view> keys;
            keys.reserve(ids.size());
            std::vector<std::string_view> args;
            const auto slotsText = std::to_string(workerSlots);
            args.reserve(ids.size() + 1);
            args.push_back(slotsText);

            for (const auto& id : ids) {
                ownerKeys.push_back(service::message::collector::linkOwnerKey(id));
                prefixes.push_back(service::message::collector::linkRuntimePrefix(id));
            }
            for (const auto& key : ownerKeys) {
                keys.push_back(key);
            }
            for (const auto& prefix : prefixes) {
                args.push_back(prefix);
            }

            const auto reply = co_await redis(c).eval(kBatchRuntimeScript, keys, args);
            if (reply.kind() != ruvia::redis_value::kind_type::array) {
                co_return statuses;
            }
            const auto& perLink = reply.array();
            for (std::size_t index = 0; index < perLink.size() && index < statuses.size(); ++index) {
                if (perLink[index].kind() != ruvia::redis_value::kind_type::array) {
                    continue;
                }
                std::map<std::string, entities::LinkRuntimeRecord> orderedWorkers;
                for (const auto& entry : perLink[index].array()) {
                    if (entry.kind() != ruvia::redis_value::kind_type::array || entry.array().size() != 2) {
                        continue;
                    }
                    const auto& keyVal = entry.array()[0];
                    const auto& hashVal = entry.array()[1];
                    if (!keyVal.is_string() || hashVal.kind() != ruvia::redis_value::kind_type::array) {
                        continue;
                    }
                    entities::LinkRuntimeRecord worker;
                    const auto& values = hashVal.array();
                    for (std::size_t k = 0; k + 1 < values.size(); k += 2) {
                        if (!values[k].is_string() ||
                            !values[k + 1].is_string()) {
                            continue;
                        }
                        worker.fields.insert_or_assign(std::string(values[k].string()), std::string(values[k + 1].string()));
                    }
                    orderedWorkers.emplace(std::string(keyVal.string()), std::move(worker));
                }
                if (orderedWorkers.empty()) {
                    continue;
                }
                auto& status = statuses[index];
                std::int64_t connectionCount = 0;
                std::int64_t lastActivityAt = 0;
                std::string clients;
                std::set<std::string> targetPrefixes;
                for (const auto& [_, worker] : orderedWorkers) {
                    connectionCount += worker.integer("connection_count");
                    lastActivityAt = std::max(lastActivityAt, worker.integer("last_activity_at_ms"));
                    const auto endpoints = worker.text("remote_endpoints");
                    std::size_t start = 0;
                    while (start < endpoints.size()) {
                        const auto end = endpoints.find(',', start);
                        if (!clients.empty()) {
                            clients.push_back('\n');
                        }
                        clients.append(endpoints, start, end == std::string::npos ? std::string::npos : end - start);
                        if (end == std::string::npos) {
                            break;
                        }
                        start = end + 1;
                    }
                    mergeRuntimeState(status, worker);
                    for (const auto& [name, value] : worker.fields) {
                        if (!name.starts_with("target:") || !name.ends_with(":state")) {
                            continue;
                        }
                        const auto prefix = name.substr(0, name.size() - 5);
                        targetPrefixes.insert(prefix);
                        mergeRuntimeState(status, worker, prefix);
                    }
                }
                normalizeStandbyState(status);
                for (const auto& prefix : targetPrefixes) {
                    normalizeStandbyState(status, prefix);
                }
                status.fields["connection_count"] = std::to_string(connectionCount);
                status.fields["clients"] = std::move(clients);
                status.fields["last_activity_at_ms"] = std::to_string(lastActivityAt);
            }
        } catch (const std::exception&) {
        }
        co_return statuses;
    }

  public:
    static std::string mqttPasswordAad(std::string_view linkId, std::string_view targetId) {
        return "link:mqtt_password:" + std::string(linkId) + ":" + std::string(targetId);
    }

    static std::map<std::string, std::string, std::less<>> extractStoredMqttPasswords(std::string_view endpointJson);

    static ruvia::boxed_array<LinkTargetDto> loadTargetsFromJson(const ruvia::json_value& parsed, const entities::LinkRuntimeRecord& runtime);

    template <typename Targets>
    static std::string serializeTargets(
        const Targets& targets,
        std::string_view masterKey,
        std::string_view linkId,
        const std::map<std::string, std::string, std::less<>>* existingPasswords = nullptr
    ) {
        std::string result = "[";
        for (const auto& target : targets) {
            if (result.size() > 1) {
                result.push_back(',');
            }
            result += "{\"id\":\"";
            service::utils::appendJsonEscaped(result, target.template get<"id">().view());
            result += "\",\"name\":\"";
            service::utils::appendJsonEscaped(result, target.template get<"name">().view());
            result += "\",\"ip\":\"";
            service::utils::appendJsonEscaped(result, target.template get<"ip">().view());
            result += "\",\"port\":" +
                std::to_string(static_cast<std::int64_t>(target.template get<"port">()));
            result += ",\"status\":\"";
            const auto& status = target.template get<"status">();
            service::utils::appendJsonEscaped(result, status ? status->view() : "enabled");
            result.push_back('"');
            if (const auto& mqtt = target.template get<"mqtt">()) {
                const auto targetId = target.template get<"id">().view();
                std::string storedPassword;
                if (mqtt->template is_present<"password">()) {
                    if (const auto& raw = mqtt->template get<"password">(); raw && !raw->view().empty()) {
                        storedPassword = service::common::encryptPersistedSecret(masterKey, mqttPasswordAad(linkId, targetId), raw->view());
                    }
                } else if (existingPasswords != nullptr) {
                    if (const auto existing = existingPasswords->find(targetId);
                        existing != existingPasswords->end() && !existing->second.empty()) {
                        (void)service::common::decryptPersistedSecret(masterKey, mqttPasswordAad(linkId, targetId), existing->second);
                        storedPassword = existing->second;
                    }
                }
                MqttConnectionBody stored{};
                stored.set<"clientId">(mqtt->template get<"clientId">().view());
                if (const auto& username = mqtt->template get<"username">()) {
                    stored.set<"username">(username->view());
                }
                if (!storedPassword.empty()) {
                    stored.set<"password">(storedPassword);
                }
                stored.set<"keepAliveSeconds">(mqtt->template get<"keepAliveSeconds">());
                result += ",\"mqtt\":";
                const auto json = ruvia::to_json(stored);
                result.append(json.data(), json.size());
            }
            result.push_back('}');
        }
        result.push_back(']');
        return result;
    }

    template <typename Targets>
    static std::string serializeEndpoint(
        std::string_view mode,
        std::string_view ip,
        std::int64_t port,
        const Targets& targets,
        std::string_view masterKey,
        std::string_view linkId,
        const std::map<std::string, std::string, std::less<>>* existingPasswords = nullptr
    ) {
        std::string result = "{\"transport\":\"tcp\",\"mode\":\"";
        service::utils::appendJsonEscaped(result, mode);
        result += "\",\"ip\":\"";
        service::utils::appendJsonEscaped(result, mode == "TCP Server" ? ip : "");
        result += "\",\"port\":" + std::to_string(mode == "TCP Server" ? port : 0);
        result += ",\"targets\":";
        result += mode == "TCP Client" ? serializeTargets(targets, masterKey, linkId, existingPasswords) : "[]";
        result.push_back('}');
        return result;
    }

  private:
    template <typename Context>
    ruvia::task<void> ensureAvailable(Context& c, const std::string& name, const std::string& mode, const std::string& ip, std::int64_t port, std::optional<std::string> excludedId) {
        const auto endpoint = entities::LinkEntity::column<"endpoint">().to_expr();
        const auto endpointPort = ruvia::pg_expr::json_get_text(endpoint, "port");
        const auto endpointPortText = ruvia::db_expr::coalesce({ endpointPort, ruvia::db_expr::value("") });
        const auto endpointPortIsInteger = ruvia::pg_expr::regex(endpointPortText, "^[0-9]{1,5}$");
        const auto safeEndpointPort = ruvia::db_expr::case_when({ { endpointPortIsInteger, ruvia::db_expr(endpointPort).cast(ruvia::db_data_type::integer) } }, ruvia::db_expr::value(0).cast(ruvia::db_data_type::integer));
        const auto nameTaken = entities::LinkEntity::column<"name">().to_expr() == ruvia::db_expr::value(name);
        auto queryBuilder = db(c).template repository<entities::LinkEntity>().query_builder();
        queryBuilder.select({ { "value0", sql::integer(1) } }).where(entities::LinkEntity::column<"deleted_at">().is_null());
        if (mode == "TCP Server") {
            const auto serverAddress = (entities::LinkEntity::column<"execution">().to_expr() == ruvia::db_expr::value("collector")) && ((ruvia::pg_expr::json_get_text(endpoint, "mode") == ruvia::db_expr::value(mode)) && ((ruvia::pg_expr::json_get_text(endpoint, "ip") == ruvia::db_expr::value(ip)) && (safeEndpointPort == ruvia::db_expr::value(port))));
            queryBuilder.and_where(nameTaken || serverAddress);
        } else {
            queryBuilder.and_where(nameTaken);
        }
        if (excludedId) {
            queryBuilder.and_where(entities::LinkEntity::column<"id">().to_expr() != sql::uuid(*excludedId));
        }
        queryBuilder.limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(15005, "链路名称或监听地址已存在", 409);
        }
    }

    template <typename Context, typename Builder>
    static ruvia::task<void> applyLinkScope(Context& c, Builder& builder) {
        if (c.userId.empty()) {
            co_return;
        }
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        if (actor.superadmin) {
            co_return;
        }
        const auto ownerMatch = entities::LinkEntity::column<"created_by">() == actor.userId;
        const auto directGrant = ruvia::db_expr::binary(
                                     entities::LinkEntity::column<"id">().to_expr().cast(ruvia::db_data_type::text),
                                     ruvia::db_binary_operator::in,
                                     ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "link", "read"))
        )
                                     .is_true();
        const auto edgeNodeGrant = ruvia::db_expr::binary(
                                       entities::LinkEntity::column<"edge_node_id">().to_expr().cast(ruvia::db_data_type::text),
                                       ruvia::db_binary_operator::in,
                                       ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read"))
        )
                                       .is_true();
        builder.and_where((ownerMatch || directGrant) || edgeNodeGrant);
    }

    template <typename Database>
    static ruvia::task<void> requireLinkAccess(Database& database, std::string_view userId, std::string_view linkId, std::string_view ownerId, std::string_view requiredAction, std::string_view edgeNodeId = {}) {
        if (userId == ownerId) {
            co_return;
        }
        const auto actor = co_await service::auth::ResourceAcl::loadActor(database, userId);
        if (actor.superadmin) {
            co_return;
        }
        if (co_await service::auth::ResourceAcl::hasAccess(database, actor, "link", linkId, requiredAction)) {
            co_return;
        }
        if (!edgeNodeId.empty() && co_await service::auth::ResourceAcl::hasAccess(database, actor, "edge_node", edgeNodeId, requiredAction)) {
            co_return;
        }
        service::common::fail(15007, "没有链路操作权限", 403);
    }

    std::string cachedPublicIp_;
    std::chrono::steady_clock::time_point publicIpCachedAt_{};
};

} // namespace service::link
