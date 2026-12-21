#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/middleware/request_context.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/link/link.types.h"
#include "service/utils/log.h"

namespace service::link {

inline constexpr auto kDebugIdle = std::chrono::minutes(5);

struct DebugIdleKeys {
    std::string lease;
    std::string watch;
};

struct PublicIpCache final {
    std::string ip;
    std::chrono::steady_clock::time_point cachedAt{};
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
        return redis.exists(keys.lease);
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

class LinkService final {
  public:
    static ruvia::task<LinkPageDataDto> list(
        service::middleware::RequestContext& c,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string> keyword,
        std::optional<std::string> mode,
        std::optional<std::string> protocol,
        std::optional<std::string> status
    );

    // Links among `ids` that pass the list filters, in the list row shape (live updates).
    static ruvia::task<ruvia::model_boxed_array<LinkItemDto>> listByIds(
        service::middleware::RequestContext& c,
        const std::vector<std::string>& ids,
        std::optional<std::string> keyword,
        std::optional<std::string> mode,
        std::optional<std::string> protocol,
        std::optional<std::string> status
    );

    // Links used by the given devices (deleted ones included): edge links are
    // listed only while a device uses them, so device changes alter their visibility.
    static ruvia::task<std::vector<std::string>> linksOfDevices(
        service::middleware::RequestContext& c,
        const std::vector<std::string>& deviceIds
    );

    static ruvia::task<LinkItemDto> detail(service::middleware::RequestContext& c, std::string_view id);

    static LinkEnumsDto enums();

    // 客户端、请求和缓存均由接入请求的 Service Worker 持有。
    static ruvia::task<std::string> publicIp(service::middleware::RequestContext& c);

    static ruvia::task<void> create(service::middleware::RequestContext& c, const SaveLinkBody& body);

    static ruvia::task<ruvia::model_boxed_array<LinkDebugAcquisitionDto>> debugPackets(
        service::middleware::RequestContext& c,
        std::string_view id
    );

    template <typename AcquisitionDto = LinkDebugAcquisitionDto, typename PacketDto = LinkDebugPacketDto, typename Context>
    static ruvia::task<ruvia::model_boxed_array<AcquisitionDto>> readDebugPackets(Context& c, std::string_view indexKey) {
        const auto reply = co_await evalDebugPackets(redis(c), indexKey);
        ruvia::model_boxed_array<AcquisitionDto> result{};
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
            ruvia::model_boxed_array<PacketDto> packets{};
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

    static ruvia::task<void> setDebug(service::middleware::RequestContext& c, std::string_view id, bool enabled);
    // 已授权的调试订阅保活时续租；租约已清除（调试已关闭）时不重新建立。
    static ruvia::task<void> extendDebugLease(ruvia::context& c, std::string_view id);
    static ruvia::task<void> disableExpiredDebug(ruvia::web_worker_context& c, std::string_view id);
    static ruvia::task<void> update(service::middleware::RequestContext& c, std::string_view id, const SaveLinkBody& body);
    static ruvia::task<void> remove(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<std::string> configureDeviceEndpoint(
        service::middleware::RequestContext& c,
        ruvia::db_transaction& tx,
        const SaveLinkBody& body,
        std::string_view deviceId = {}
    );
    static ruvia::task<void> retireUnusedDeviceEndpoint(
        service::middleware::RequestContext& c,
        ruvia::db_transaction& tx,
        std::string_view id
    );

    static std::string mqttPasswordAad(std::string_view linkId, std::string_view targetId) {
        return "link:mqtt_password:" + std::string(linkId) + ":" + std::string(targetId);
    }

    static std::map<std::string, std::string, std::less<>> extractStoredMqttPasswords(std::string_view endpointJson);
    static ruvia::model_boxed_array<LinkTargetDto> loadTargetsFromJson(const ruvia::json_value& parsed, const entities::LinkRuntimeRecord& runtime);
    static std::string serializeTargets(
        const ruvia::model_array<LinkTargetBody>& targets,
        std::string_view masterKey,
        std::string_view linkId,
        const std::map<std::string, std::string, std::less<>>* existingPasswords = nullptr
    );
    static std::string serializeEndpoint(
        std::string_view mode,
        std::string_view ip,
        std::int64_t port,
        const ruvia::model_array<LinkTargetBody>& targets,
        std::string_view masterKey,
        std::string_view linkId,
        const std::map<std::string, std::string, std::less<>>* existingPasswords = nullptr
    );

  private:
    static ruvia::task<ruvia::redis_value> evalDebugPackets(ruvia::redis_executor redisExec, std::string_view indexKey);
};

} // namespace service::link
