#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/redis_subscription.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/gb28181/gb28181.message.h"
#include "service/common/http/http.h"
#include "service/common/live/live.port.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/gb28181/gb28181.config.h"
#include "service/features/gb28181/gb28181.entity.h"
#include "service/features/gb28181/gb28181.protocol.h"
#include "service/features/gb28181/gb28181.types.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/infra/worker/wake.h"

namespace service::gb28181 {

// KEYS[1]=Collector control stream, KEYS[2]=owner key, KEYS[3]=control input channel.
// ARGV[1]=owner token, ARGV[2..]=command fields.
inline constexpr std::string_view kPublishControlCommandScript = R"lua(
if redis.call('GET',KEYS[2])~=ARGV[1] then return 0 end
local id = redis.call('XADD',KEYS[1],'*',unpack(ARGV,2))
redis.call('EXPIRE',KEYS[1],600)
redis.call('PUBLISH', KEYS[3], id)
return 1
)lua";

// Claim and owner/cancel/deadline checks are atomic in Redis.  The claim lives
// longer than the mandatory maximum command lifetime.
// KEYS[1]=owner key, KEYS[2]=claim key, KEYS[3]=cancel key.
// ARGV[1]=owner token, ARGV[2]=deadline in Unix milliseconds.
inline constexpr std::string_view kClaimControlExecutionScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
if redis.call('EXISTS', KEYS[3]) == 1 then return -2 end
local t = redis.call('TIME')
if tonumber(t[1])*1000 + math.floor(tonumber(t[2])/1000) >= tonumber(ARGV[2]) then return -3 end
if redis.call('SET', KEYS[2], ARGV[1], 'NX', 'EX', 600) then return 1 end
return 0
)lua";

// The first stream ID is the actor's ordering cursor.  A later repair may need
// a new Redis entry after the old one has been acknowledged/deleted, but it
// must carry this original order so a retry cannot move the DB cursor backwards
// or reapply an older event over a newer one.  Every new entry publishes its
// stream input notification.
// KEYS[1]=projection stream, KEYS[2]=sent marker, KEYS[3]=projection input channel.
// ARGV[1]=local order ID, ARGV[2]=local entry ID, ARGV[3..]=projection fields.
inline constexpr std::string_view kPublishProjectionScript = R"lua(
local function valid_id(id)
  return id ~= nil and string.match(id, '^%d+%-%d+$') ~= nil
end

local marker = redis.call('GET', KEYS[2])
local order = ARGV[1]
local current = ARGV[2]
if order ~= '' and not valid_id(order) then
  return redis.error_reply('invalid local GB28181 projection order')
end
if current ~= '' and not valid_id(current) then
  return redis.error_reply('invalid local GB28181 projection entry')
end

if marker then
  local separator = string.find(marker, '|', 1, true)
  if not separator or string.find(marker, '|', separator + 1, true) then
    return redis.error_reply('invalid GB28181 projection sent marker')
  end
  local marker_order = string.sub(marker, 1, separator - 1)
  local marker_current = string.sub(marker, separator + 1)
  if not valid_id(marker_order) or not valid_id(marker_current) then
    return redis.error_reply('invalid GB28181 projection sent marker IDs')
  end
  if order ~= '' and order ~= marker_order then
    return redis.error_reply('GB28181 projection order changed')
  end
  order = marker_order
  -- If the previous XADD succeeded but its reply was lost, the marker's
  -- current ID is authoritative and avoids a duplicate repair entry.
  current = marker_current
end

if current ~= '' then
  local existing = redis.call('XRANGE', KEYS[1], current, current)
  if #existing > 0 then
    -- A marker may have expired while this coroutine was waiting.  Restore
    -- it once, without refreshing an existing marker on every attempt.
    if not marker then
      redis.call('SET', KEYS[2], order .. '|' .. current, 'EX', 86400)
    end
    return { order, current }
  end
end

local values = {}
for index = 3, #ARGV do
  values[#values + 1] = ARGV[index]
end
if order ~= '' then
  values[#values + 1] = 'projection_order'
  values[#values + 1] = order
end
local id = redis.call('XADD', KEYS[1], '*', unpack(values))
if order == '' then
  order = id
end
redis.call('SET', KEYS[2], order .. '|' .. id, 'EX', 86400)
redis.call('PUBLISH', KEYS[3], id)
return { order, id }
)lua";

// Durable receipt write, PEL removal and the direct Pub/Sub notification to the
// publishing Collector Worker are one Redis transaction. The receipt key remains
// authoritative when the Collector misses the notification.
// KEYS[1]=receipt key, KEYS[2]=projection stream, KEYS[3]=Collector receipt topic,
// KEYS[4]=projection pending deadlines, KEYS[5]=projection deadline change channel.
// ARGV[1]=applied (0/1), ARGV[2]=receipt TTL seconds, ARGV[3]=group,
// ARGV[4]=entry ID, ARGV[5]=projection ID.
inline constexpr std::string_view kMarkProjectionDoneScript = R"lua(
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
local acknowledged = redis.call('XACK', KEYS[2], ARGV[3], ARGV[4])
redis.call('XDEL', KEYS[2], ARGV[4])
if redis.call('ZREM', KEYS[4], ARGV[4]) > 0 then
  redis.call('PUBLISH', KEYS[5], ARGV[4])
end
if KEYS[3] ~= '' then
  redis.call('PUBLISH', KEYS[3], ARGV[5])
end
return acknowledged
)lua";

// Owner leases also maintain the owner deadline set scored by Redis time.  A
// deadline earlier than every tracked deadline wakes Service Workers via the
// shared Pub/Sub wake channel so their expiry wait is recomputed.
// KEYS[1]=owner key, KEYS[2]=owner deadline set, KEYS[3]=owner wake channel.
// ARGV[1]=token, ARGV[2]=previous token ('' claims only a free owner),
// ARGV[3]=lease milliseconds, ARGV[4]=deadline member ('' for session owners).
inline constexpr std::string_view kClaimOwnerLeaseScript = R"lua(
local function track()
  if ARGV[4] == '' then return end
  local t = redis.call('TIME')
  local deadline = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000) + tonumber(ARGV[3])
  local first = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
  redis.call('ZADD', KEYS[2], deadline, ARGV[4])
  if #first == 0 or deadline < tonumber(first[2]) then
    redis.call('PUBLISH', KEYS[3], '1')
  end
end
local current = redis.call('GET', KEYS[1])
if current == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[3])
  track()
  return 1
end
if ARGV[2] ~= '' then
  if current ~= ARGV[2] then return 0 end
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[3])
  track()
  return 1
end
if current then return 0 end
if redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[3], 'NX') then
  track()
  return 1
end
return 0
)lua";

// Renewal only moves a deadline later, so it never wakes a Service Worker.
// KEYS[1]=owner key, KEYS[2]=owner deadline set.
// ARGV[1]=token, ARGV[2]=lease milliseconds, ARGV[3]=deadline member ('' for session owners).
inline constexpr std::string_view kRenewOwnerLeaseScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('PEXPIRE', KEYS[1], ARGV[2])
if ARGV[3] ~= '' then
  local t = redis.call('TIME')
  redis.call('ZADD', KEYS[2], tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000) + tonumber(ARGV[2]), ARGV[3])
end
return 1
)lua";

// A released owner keeps its deadline unless its offline state is durable, so
// a Service Worker reconciles the aggregate when the deadline is due.
// KEYS[1]=owner key, KEYS[2]=owner deadline set.
// ARGV[1]=token, ARGV[2]=deadline member to remove ('' keeps the deadline).
inline constexpr std::string_view kReleaseOwnerLeaseScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if ARGV[2] ~= '' then
  redis.call('ZREM', KEYS[2], ARGV[2])
end
return redis.call('DEL', KEYS[1])
)lua";

// Claims due owner deadlines for one Service Worker.  A member whose owner key
// still lives is rescheduled to the owner's expiry.  A member without an owner
// is claimed by moving its score to a processing deadline: if the claimer dies
// before completing it, the member becomes due again.
// KEYS[1]=owner deadline set.
// ARGV[1]=owner key prefix, ARGV[2]=claim limit, ARGV[3]=processing milliseconds.
// Returns { now, next deadline or '', member, claim score, ... }.
inline constexpr std::string_view kClaimDueOwnersScript = R"lua(
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, tonumber(ARGV[2]))
local claimed = {}
for _, member in ipairs(due) do
  local separator = string.find(member, ':', 1, true)
  if not separator then
    redis.call('ZREM', KEYS[1], member)
  else
    local ttl = redis.call('PTTL', ARGV[1] .. string.sub(member, separator + 1))
    if ttl > 0 then
      redis.call('ZADD', KEYS[1], now + ttl, member)
    else
      local score = now + tonumber(ARGV[3])
      redis.call('ZADD', KEYS[1], score, member)
      if ttl == -2 then
        claimed[#claimed + 1] = member
        claimed[#claimed + 1] = tostring(score)
      end
    end
  end
end
local first = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
local result = { tostring(now), first[2] or '' }
for index = 1, #claimed do
  result[#result + 1] = claimed[index]
end
return result
)lua";

// KEYS[1]=owner deadline set.  ARGV[1]=member, ARGV[2]=claim score.
inline constexpr std::string_view kCompleteOwnerExpiryScript = R"lua(
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if score and tonumber(score) == tonumber(ARGV[2]) then
  return redis.call('ZREM', KEYS[1], ARGV[1])
end
return 0
)lua";

// Persist the result before removing the pending command. Pub/Sub is only a
// wake-up hint: the caller rereads the result after subscribing again.
// KEYS[1]=reply topic, KEYS[2]=control stream, KEYS[3]=result key,
// KEYS[4]=claim key, KEYS[5]=pending deadline key, KEYS[6]=deadline channel.
// ARGV[1]=group, ARGV[2]=entry ID, ARGV[3]=encoded result,
// ARGV[4]=result TTL, ARGV[5]=control TTL, ARGV[6]=claim owner.
inline constexpr std::string_view kPublishReplyAndAcknowledgeScript = R"lua(
if ARGV[3] ~= '' and redis.call('EXISTS', KEYS[3]) == 0 then
  redis.call('SET', KEYS[3], ARGV[3], 'EX', ARGV[4])
end
redis.call('EXPIRE', KEYS[2], ARGV[5])
local acknowledged = redis.call('XACK', KEYS[2], ARGV[1], ARGV[2])
redis.call('XDEL', KEYS[2], ARGV[2])
if redis.call('ZREM', KEYS[5], ARGV[2]) > 0 then
  redis.call('PUBLISH', KEYS[6], '')
end
if ARGV[6] ~= '' and redis.call('GET', KEYS[4]) == ARGV[6] then
  redis.call('DEL', KEYS[4])
end
redis.call('PUBLISH', KEYS[1], '')
return acknowledged
)lua";

class GbProjector {
  public:
    // Configuration and media health are immutable for the process lifetime.
    // The Collector holding the SDK handle passes its ports and capabilities;
    // Service Workers and the media proxy read this projection instead of a
    // process-global runtime.
    template <typename Redis>
    static ruvia::task<void> publishConfig(const Redis& redis, const Config& config, const media::MediaStatus& media) {
        ConfigProjectionRecord record{ .enabled = config.enabled, .mediaStarted = media.started };
        record.mediaPorts = ruvia::to_json(control_protocol::mediaPortsJson(media.ports));
        record.mediaCapabilities = ruvia::to_json(control_protocol::mediaCapabilitiesJson(media.capabilities));
        co_await service::infra::redis::writeHashFields(redis, service::message::gb28181::kStateKey, record.encode());
        co_return;
    }

    static ruvia::task<bool> configuredEnabled(const ruvia::redis_executor& redis);

    static ruvia::task<ConfigProjectionRecord> loadState(const ruvia::redis_executor& redis);

    // Northbound queries read the durable Service projection directly.  The
    // Collector never exposes its in-memory registry to HTTP workers.
    template <typename Context>
    static ruvia::task<ProjectionSnapshot> loadSnapshot(Context& context) {
        co_return co_await hydrate(context);
    }

    // Owner leases are tracked in a deadline set scored by Redis time.  Every
    // Service Worker wakes at the earliest deadline and claims due members
    // atomically; only the claimer reconciles an aggregate whose owner expired.
    // Returns the delay until the next deadline.
    static ruvia::task<std::optional<std::chrono::milliseconds>>
    expireDueOwners(ruvia::web_worker_context& context);

    // Owner deadlines exist only for aggregates claimed through the deadline
    // set.  Once per process incarnation, one Service Worker enrolls every
    // durable online aggregate as immediately due so state left by a stopped
    // process or a lost Redis dataset is reconciled through the same claim.
    static ruvia::task<void> seedOwnerDeadlines(ruvia::web_worker_context& context);

  private:
    static constexpr std::size_t kOwnerExpiryBatch = 64;
    static constexpr std::string_view kOwnerExpiryProcessingMs{ "30000" };

    static ruvia::task<DueOwnerClaim> claimDueOwners(const ruvia::redis_executor& redis);

    static ruvia::task<void> completeOwnerExpiry(const ruvia::redis_executor& redis, const DueOwner& owner);

    // Serialize admission and finalization, not the Redis wait between them.
    // A newer observation supersedes a pending ticket; the Stream PEL or the
    // owner deadline then retries the losing operation against fresh state.
    struct OwnerObservation {
        std::string ticket;
        bool matches{};
    };

    static ruvia::task<OwnerObservation> observeOwner(ruvia::web_worker_context& context, std::string_view identity, bool online = false, std::string_view token = {});

    static ruvia::task<bool> consumeObservation(ruvia::db_transaction& transaction, std::string_view identity, const OwnerObservation& observation);
    static ruvia::task<void> releaseUnownedDevice(ruvia::web_worker_context& context, std::string id);

    static ruvia::task<void> releaseUnownedStream(ruvia::web_worker_context& context, const media::StreamStatus& target);

  protected:
    static ruvia::db_expr projectionCursor(
        std::string_view streamMessageId
    );

    template <typename Context>
    static ruvia::task<ProjectionSnapshot> hydrate(Context& context) {
        ProjectionSnapshot snapshot;
        std::unordered_map<std::string, std::size_t> deviceIndexes;

        auto deviceQueryBuilder = ruvia::db(context).template repository<service::gb28181::persistence::Gb28181DeviceEntity>().query_builder();
        deviceQueryBuilder.select({ service::gb28181::persistence::Gb28181DeviceEntity::column<"id">().select(), service::gb28181::persistence::Gb28181DeviceEntity::column<"name">().select(), { "custom_name", ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::gb28181::persistence::Gb28181DeviceEntity::column_name<"custom_name">()), ruvia::db_expr::value(std::string_view{}) }) }, service::gb28181::persistence::Gb28181DeviceEntity::column<"manufacturer">().select(), service::gb28181::persistence::Gb28181DeviceEntity::column<"remote_address">().select(), service::gb28181::persistence::Gb28181DeviceEntity::column<"registration_source">().select(), service::gb28181::persistence::Gb28181DeviceEntity::column<"online">().select(), { "last_seen_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::gb28181::persistence::Gb28181DeviceEntity::column_name<"last_seen_at">()) }) } }).order_by(ruvia::db_expr::column(service::gb28181::persistence::Gb28181DeviceEntity::column_name<"id">()));
        auto devices = co_await deviceQueryBuilder.get_many();
        snapshot.devices.reserve(devices.size());
        deviceIndexes.reserve(devices.size());
        for (auto& row : devices) {
            device::Device device;
            device.id = std::move(row).template take<"id">();
            device.name = std::move(row).template take<"name">();
            device.customName = std::move(row).template take<"custom_name">();
            device.manufacturer = std::move(row).template take<"manufacturer">();
            device.remoteAddress = std::move(row).template take<"remote_address">();
            device.registrationSource = std::move(row).template take<"registration_source">();
            device.online = row.template get<"online">();
            if (const auto parsed = service::common::parseUtcTimestamp(row.template get<"last_seen_at">())) {
                device.lastSeen = *parsed;
            }
            deviceIndexes.emplace(device.id, snapshot.devices.size());
            snapshot.devices.push_back(std::move(device));
        }

        auto channelQueryBuilder = ruvia::db(context).template repository<service::gb28181::persistence::Gb28181ChannelEntity>().query_builder();
        channelQueryBuilder.select({ service::gb28181::persistence::Gb28181ChannelEntity::column<"device_id">().select(), service::gb28181::persistence::Gb28181ChannelEntity::column<"id">().select(), service::gb28181::persistence::Gb28181ChannelEntity::column<"name">().select(), { "custom_name", ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::gb28181::persistence::Gb28181ChannelEntity::column_name<"custom_name">()), ruvia::db_expr::value(std::string_view{}) }) }, service::gb28181::persistence::Gb28181ChannelEntity::column<"manufacturer">().select(), service::gb28181::persistence::Gb28181ChannelEntity::column<"online">().select(), service::gb28181::persistence::Gb28181ChannelEntity::column<"ptz_type">().select() }).order_by(ruvia::db_expr::column(service::gb28181::persistence::Gb28181ChannelEntity::column_name<"device_id">())).add_order_by(ruvia::db_expr::column(service::gb28181::persistence::Gb28181ChannelEntity::column_name<"id">()));
        for (auto& row : co_await channelQueryBuilder.get_many()) {
            const auto device = deviceIndexes.find(row.template get<"device_id">());
            if (device == deviceIndexes.end()) {
                continue;
            }
            snapshot.devices[device->second].channels.push_back(device::Channel{
                .id = std::move(row).template take<"id">(),
                .name = std::move(row).template take<"name">(),
                .customName = std::move(row).template take<"custom_name">(),
                .manufacturer = std::move(row).template take<"manufacturer">(),
                .online = row.template get<"online">(),
                .ptzType = row.template get<"ptz_type">(),
            });
        }

        co_return snapshot;
    }

    template <typename Transaction>
    static ruvia::task<void> syncChannels(Transaction& transaction, const device::Device& device, bool updateCustomNames = true) {
        if (device.channels.empty()) {

            auto removalBuilder = transaction.template repository<service::gb28181::persistence::Gb28181ChannelEntity>().delete_builder();
            removalBuilder.where((ruvia::db_expr::column(service::gb28181::persistence::Gb28181ChannelEntity::column_name<"device_id">()) == ruvia::db_expr::value(device.id)));
            (void)co_await removalBuilder.execute();
            co_return;
        }

        // CTE 参数使用 TEXT，目标列仍按实体和数据库约束验证长度，避免 VARCHAR(n) 转换静默截断。
        ruvia::db_query rawIncoming;
        std::size_t ordinal = 0;
        for (const auto& channel : device.channels) {
            rawIncoming.values({
                (ruvia::db_expr::value(static_cast<std::int64_t>(ordinal))).cast(ruvia::db_data_type::big_int),
                (ruvia::db_expr::value(channel.id)).cast(ruvia::db_data_type::text),
                (ruvia::db_expr::value(channel.name)).cast(ruvia::db_data_type::text),
                (ruvia::db_expr::value(channel.customName)).cast(ruvia::db_data_type::text),
                (ruvia::db_expr::value(channel.manufacturer)).cast(ruvia::db_data_type::text),
                (ruvia::db_expr::value(channel.online)).cast(ruvia::db_data_type::boolean),
                (ruvia::db_expr::value(channel.ptzType)).cast(ruvia::db_data_type::integer),
            });
            ++ordinal;
        }

        ruvia::pg_query incoming;
        incoming
            .select({ ruvia::db_expr::column("id"), ruvia::db_expr::column("name"), ruvia::db_expr::column("custom_name"), ruvia::db_expr::column("manufacturer"), ruvia::db_expr::column("online"), ruvia::db_expr::column("ptz_type") })
            .distinct_on({ ruvia::db_expr::column("id") })
            .from("raw_incoming")
            .order_by(ruvia::db_expr::column("id"))
            .add_order_by(ruvia::db_expr::column("ordinal"), ruvia::order_direction::desc);

        ruvia::db_query insertSource;
        insertSource
            .select({
                ruvia::db_expr::value(device.id),
                ruvia::db_expr::table_column("incoming", "id"),
                ruvia::db_expr::table_column("incoming", "name"),
                ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "custom_name"), ruvia::db_expr::value(std::string_view{})),
                ruvia::db_expr::table_column("incoming", "manufacturer"),
                ruvia::db_expr::table_column("incoming", "online"),
                ruvia::db_expr::table_column("incoming", "ptz_type"),
                ruvia::db_expr::now(),
            })
            .from("incoming", "incoming");

        ruvia::pg_query upsert;
        upsert
            .insert_into(service::gb28181::persistence::Gb28181ChannelEntity::table_name(), { "device_id", "id", "name", "custom_name", "manufacturer", "online", "ptz_type", "updated_at" })
            .insert_from(insertSource);
        ruvia::pg_conflict_options conflict;

        const std::array<ruvia::borrowed_text, 2> sourceColumns1{ { "device_id", "id" } };
        conflict.conflict_target_ = sourceColumns1;

        using Channel = persistence::Gb28181ChannelEntity;
        const std::array<ruvia::db_assignment, 6> conflictUpdates2{ { Channel::column<"name">().set_excluded(), Channel::column<"custom_name">().set(updateCustomNames ? Channel::column<"custom_name">().excluded() : ruvia::db_expr::coalesce({ Channel::column<"custom_name">().excluded(), Channel::column<"custom_name">("gb28181_channel").to_expr() })), Channel::column<"manufacturer">().set_excluded(), Channel::column<"online">().set_excluded(), Channel::column<"ptz_type">().set_excluded(), Channel::column<"updated_at">().set_now() } };
        conflict.update_set_ = conflictUpdates2;
        conflict.update_where_ = (ruvia::db_tuple({
                                      Channel::column<"name">("gb28181_channel").to_expr(),
                                      Channel::column<"custom_name">("gb28181_channel").to_expr(),
                                      Channel::column<"manufacturer">("gb28181_channel").to_expr(),
                                      Channel::column<"online">("gb28181_channel").to_expr(),
                                      Channel::column<"ptz_type">("gb28181_channel").to_expr(),
                                  }))
                                     .is_distinct_from(ruvia::db_tuple({ Channel::column<"name">().excluded(), Channel::column<"custom_name">().excluded(), Channel::column<"manufacturer">().excluded(), Channel::column<"online">().excluded(), Channel::column<"ptz_type">().excluded() }));
        upsert.on_conflict(conflict)
            .returning({ ruvia::db_expr::column(service::gb28181::persistence::Gb28181ChannelEntity::column_name<"id">()) });

        ruvia::db_query incomingIds;
        incomingIds
            .select(ruvia::db_expr::value(1))
            .from("incoming", "incoming")
            .where((ruvia::db_expr::table_column("incoming", "id") == service::gb28181::persistence::Gb28181ChannelEntity::column<"id">("stored").to_expr()));

        auto removalBuilder = transaction.template repository<service::gb28181::persistence::Gb28181ChannelEntity>().delete_builder("stored");

        const std::array<ruvia::borrowed_text, 7> sourceColumns3{ { "ordinal", "id", "name", "custom_name", "manufacturer", "online", "ptz_type" } };
        removalBuilder.with("raw_incoming", rawIncoming, { .columns_ = sourceColumns3 }).with("incoming", incoming.query()).with("upserted", upsert.query()).where((service::gb28181::persistence::Gb28181ChannelEntity::column<"device_id">("stored").to_expr() == ruvia::db_expr::value(device.id))).and_where((!ruvia::db_predicate::exists(incomingIds)));
        (void)co_await removalBuilder.execute();
    }

    enum class ProjectionResult { Applied,
                                  AlreadyApplied,
                                  OwnerChanged };

    // Projection events carry a complete Collector-side snapshot, but a new
    // Collector registry does not hydrate Service metadata before REGISTER.
    // Apply only the fields owned by the event's change kinds so an empty
    // in-memory custom name or channel list cannot erase durable state from an
    // earlier session.  A coalesced event applies the union of its kinds.
    static ruvia::task<bool> applyDeviceProjection(
        ruvia::web_worker_context& context,
        const device::Device& device,
        device::DeviceChangeSet changes,
        std::string_view ownerToken,
        std::string_view streamMessageId
    );

    static ruvia::task<bool> applyStreamProjection(
        ruvia::web_worker_context& context,
        const media::StreamStatus& stream,
        std::string_view ownerToken,
        std::string_view streamMessageId
    );
};

class GbControlProcessor final {
  public:
    static void requireEnabled(bool enabled);

    static ruvia::task<void> publishControlCommand(
        const ruvia::redis_executor& redis,
        const service::message::RedisChannelScope& scope,
        const std::string& controlKey,
        const std::string& ownerKey,
        std::string_view ownerToken,
        std::span<const service::message::StreamField> fields
    );

    static ruvia::task<ControlClaimResult> claimControlExecution(
        const ruvia::redis_executor& redis,
        const std::string& ownerKey,
        const std::string& claimKey,
        const std::string& cancelKey,
        const std::string& ownerToken,
        std::string_view deadline
    );

    static ruvia::task<bool> controlCancelled(
        const ruvia::redis_executor& redis,
        const std::string& cancelKey
    );

    // Creates the consumer group of a Collector incarnation stream and
    // refreshes its lifetime.
    static ruvia::task<void> ensureCollectorStream(const ruvia::redis_executor& redis, std::string_view stream, std::string_view group);

    static ruvia::task<void> refreshCollectorStream(const ruvia::redis_executor& redis, std::string_view stream);

    static ruvia::task<ProjectionPublishResult> publishProjection(
        const ruvia::redis_executor& redis,
        const service::message::RedisChannelScope& scope,
        const std::string& projectionId,
        std::string_view projectionOrder,
        std::string_view currentEntryId,
        std::span<const service::message::StreamField> fields
    );

    static ruvia::task<std::optional<bool>> projectionReceipt(
        const ruvia::redis_executor& redis,
        std::string_view projectionId
    );

    static ProjectionPublishResult parseProjectionPublishResult(const ruvia::redis_value& reply);

    static ruvia::task<std::optional<ControlResultRecord>> loadControlResult(
        const ruvia::redis_executor& redis,
        std::string_view key
    );

    // `deadlineMember` is empty for preview session owners, which have no
    // durable aggregate to reconcile.
    static ruvia::task<bool> claimOwnerLease(const ruvia::redis_executor& connection, const service::message::RedisChannelScope& scope, std::string_view key, std::string_view token, std::string_view previousToken, std::string_view deadlineMember);

    static ruvia::task<bool> renewOwnerLease(const ruvia::redis_executor& connection, std::string_view key, std::string_view token, std::string_view deadlineMember);

    // `settledMember` removes the aggregate deadline; pass it only after the
    // owner's offline state is durable.
    static ruvia::task<void> releaseOwnerLease(const ruvia::redis_executor& connection, std::string_view key, std::string_view token, std::string_view settledMember);

    static ruvia::task<void> publishReplyAndAcknowledge(
        const ruvia::redis_executor& redis,
        const service::message::RedisChannelScope& scope,
        std::string_view replyTopic,
        std::string_view controlStream,
        std::string_view group,
        std::string_view messageId,
        std::string_view status,
        std::string_view payload,
        std::string_view resultKey,
        std::string_view claimKey,
        std::string_view claimOwner
    );

    static ruvia::task<void> markControlCancelled(const ruvia::redis_executor& redis, std::string_view cancelKey);

    static ruvia::task<std::optional<std::string>> ownerTokenFor(const ruvia::redis_executor& redis, std::string_view key);

    // `receiptTopic` is the publishing Collector Worker's projection receipt topic.
    static ruvia::task<void> markProjectionDoneAndAcknowledge(
        const ruvia::redis_executor& redis,
        const service::message::RedisChannelScope& scope,
        std::string_view stream,
        std::string_view group,
        std::string_view messageId,
        std::string_view projectionId,
        std::string_view receiptTopic,
        bool applied
    );

    template <typename Context>
    static ruvia::task<service::message::gb28181::Health> health(Context& context, ruvia::stop_token stop = {}) {
        if (stop.stop_requested()) {
            service::common::fail(23005, "GB28181 operation cancelled", 503);
        }
        const auto state = co_await GbProjector::loadState(ruvia::redis(context));
        co_return healthJson(context, state);
    }

    template <typename Context>
    static ruvia::task<service::message::gb28181::DeviceList> devices(Context& context, ruvia::stop_token stop = {}) {
        if (stop.stop_requested()) {
            service::common::fail(23005, "GB28181 operation cancelled", 503);
        }
        const auto enabled = co_await GbProjector::configuredEnabled(ruvia::redis(context));
        GbControlProcessor::requireEnabled(enabled);
        const auto snapshot = co_await GbProjector::loadSnapshot(context);
        ruvia::model_boxed_array<service::message::gb28181::Device> items;
        for (const auto& device : snapshot.devices) {
            items.emplace_back(control_protocol::deviceJson(device));
        }
        service::message::gb28181::DeviceList result;
        result.set<"items">(std::move(items));
        co_return result;
    }

    template <typename Context>
    static ruvia::task<service::message::gb28181::Action> streamResolve(Context& context, std::string_view streamId, ruvia::stop_token stop = {}) {
        if (stop.stop_requested()) {
            service::common::fail(23005, "GB28181 operation cancelled", 503);
        }
        const auto enabled = co_await GbProjector::configuredEnabled(ruvia::redis(context));
        GbControlProcessor::requireEnabled(enabled);
        if (streamId.empty()) {
            service::common::fail(23001, "流编号不能为空", 400);
        }
        using Stream = service::gb28181::persistence::Gb28181StreamEntity;
        auto streamQuery = ruvia::db(context).template repository<Stream>().query_builder();
        streamQuery.where((Stream::column<"stream">() == streamId) && Stream::column<"online">().is_true());
        bool activeExists = co_await streamQuery.get_exists();
        if (!activeExists) {
            const std::string streamKey(streamId);
            for (const std::string_view candidate : { std::string_view{ "rtsp" }, std::string_view{ "rtmp" }, std::string_view{ "hls" }, std::string_view{ "ts" }, std::string_view{ "fmp4" } }) {
                if (co_await ruvia::redis(context).get(control_protocol::stream::owner(media::StreamStatus::identity("rtp", streamKey, std::string(candidate))))) {
                    activeExists = true;
                    break;
                }
            }
            if (!activeExists && co_await ruvia::redis(context).get(control_protocol::stream::owner(streamId))) {
                activeExists = true;
            }
        }
        service::message::gb28181::Action action;
        action.template set<"sent">(activeExists);
        if (activeExists) {
            if (const auto cachedDevice = co_await ruvia::redis(context).get(control_protocol::stream::streamDevice(streamId));
                cachedDevice && !cachedDevice->empty()) {
                action.template set<"deviceId">(*cachedDevice);
            } else if (streamId.starts_with("gb_")) {
                using Device = service::gb28181::persistence::Gb28181DeviceEntity;
                const auto streamSuffix = std::string_view(streamId).substr(3);
                const auto idExpr = Device::column<"id">().to_expr();
                auto deviceQuery = ruvia::db(context).template repository<Device>().query_builder();
                deviceQuery.select({ Device::column<"id">().select() })
                    .where(idExpr != ruvia::db_expr::value(""))
                    .and_where(ruvia::db_expr::call("starts_with", { ruvia::db_expr::value(streamSuffix), idExpr.concat(ruvia::db_expr::value("_")) }).is_true())
                    .and_where(ruvia::db_expr::call("char_length", { idExpr }) + ruvia::db_expr::value(1) < ruvia::db_expr::value(static_cast<std::int64_t>(streamSuffix.size())))
                    .order_by(ruvia::db_expr::call("char_length", { idExpr }), ruvia::order_direction::desc)
                    .limit(1);
                if (const auto matched = co_await deviceQuery.template get_scalar<std::string>();
                    matched && !matched->empty()) {
                    action.template set<"deviceId">(*matched);
                }
            }
        }
        co_return action;
    }

    template <typename Context>
    static ruvia::task<std::string> executeControl(
        Context& context,
        std::string_view operation,
        const service::message::gb28181::ControlRequest& input,
        ruvia::stop_token stop = {}
    ) {
        if (stop.stop_requested()) {
            service::common::fail(23005, "GB28181 operation cancelled", 503);
        }

        const auto enabled = co_await GbProjector::configuredEnabled(ruvia::redis(context));

        if (operation == control_protocol::kCatalogOperation ||
            operation == control_protocol::kRenameDeviceOperation ||
            operation == control_protocol::kRenameChannelOperation ||
            operation == control_protocol::kPreviewStartOperation ||
            operation == control_protocol::kPtzOperation ||
            operation == control_protocol::kPtzPositionOperation) {
            GbControlProcessor::requireEnabled(enabled);
            const auto deviceId = control_protocol::requiredText(input.get<"deviceId">(), "设备编号不能为空");
            if (operation == control_protocol::kRenameDeviceOperation) {
                (void)control_protocol::requiredText(input.get<"name">(), "名称不能为空");
            }
            if (operation == control_protocol::kRenameChannelOperation) {
                (void)control_protocol::requiredText(input.get<"channelId">(), "通道编号不能为空");
                (void)control_protocol::requiredText(input.get<"name">(), "名称不能为空");
            }
            if (operation == control_protocol::kPreviewStartOperation ||
                operation == control_protocol::kPtzOperation ||
                operation == control_protocol::kPtzPositionOperation) {
                (void)control_protocol::requiredText(input.get<"channelId">(), "通道编号不能为空");
            }
            if (operation == control_protocol::kPtzOperation) {
                const auto action = control_protocol::requiredText(input.get<"action">(), "云台动作不能为空");
                control_protocol::requireAction(action);
                const auto speed = input.get<"speed">().value_or(80);
                if (speed < 0 || speed > 255) {
                    service::common::fail(23001, "speed 必须是 0 - 255 的整数", 400);
                }
            }
            if (operation == control_protocol::kPtzPositionOperation) {
                (void)control_protocol::requiredFinite(input.get<"pan">(), "pan", 0.0, 360.0);
                (void)control_protocol::requiredFinite(input.get<"tilt">(), "tilt", -30.0, 90.0);
                (void)control_protocol::requiredFinite(input.get<"zoom">(), "zoom", 1.0, 1000.0);
            }
            const auto payload = ruvia::to_json(input);
            co_return co_await dispatchByOwnerKey(
                context,
                operation,
                payload,
                control_protocol::stream::owner(deviceId),
                stop
            );
        }

        if (operation == control_protocol::kPreviewStopOperation ||
            operation == control_protocol::kPreviewHeartbeatOperation) {
            GbControlProcessor::requireEnabled(enabled);
            const auto sessionId = control_protocol::requiredText(input.get<"sessionId">(), "会话编号不能为空");
            const auto payload = ruvia::to_json(input);
            co_return co_await dispatchByOwnerKey(
                context,
                operation,
                payload,
                control_protocol::stream::sessionOwner(sessionId),
                stop
            );
        }

        if (operation == control_protocol::kRecordingOperation ||
            operation == control_protocol::kRecordingStartOperation ||
            operation == control_protocol::kRecordingStopOperation) {
            GbControlProcessor::requireEnabled(enabled);
            const auto streamId = control_protocol::requiredText(input.get<"streamId">(), "流编号不能为空");
            using Stream = service::gb28181::persistence::Gb28181StreamEntity;
            auto streamQuery = ruvia::db(context).template repository<Stream>().query_builder();
            streamQuery.select({ Stream::column<"app">().select(), Stream::column<"schema">().select() })
                .where((Stream::column<"stream">() == streamId) && Stream::column<"online">().is_true())
                .order_by(Stream::column<"updated_at">().desc());
            const auto active = co_await streamQuery.get_first();
            const auto ownerKey = active
                ? control_protocol::stream::owner(media::StreamStatus::identity(active->template get<"app">(), streamId, active->template get<"schema">()))
                : control_protocol::stream::owner(streamId);
            const auto payload = ruvia::to_json(input);
            co_return co_await dispatchByOwnerKey(
                context,
                operation,
                payload,
                ownerKey,
                stop
            );
        }

        service::common::fail(23001, "不支持的 GB28181 操作", 400);
    }

  private:
    static constexpr std::string_view kOwnerLeaseMs{ "15000" };
    static constexpr std::chrono::seconds kCollectorStreamTtl{ 600 };

    template <typename Context>
    static service::message::gb28181::Health healthJson(Context& context, const ConfigProjectionRecord& state) {
        (void)context;
        auto ports = ruvia::parse_json<service::message::gb28181::MediaPorts>(state.mediaPorts);
        auto capabilities = ruvia::parse_json<service::message::gb28181::MediaCapabilities>(state.mediaCapabilities);
        if (!ports.has_value() || !capabilities.has_value()) {
            throw std::runtime_error("GB28181 media state is invalid");
        }
        service::message::gb28181::Health result;
        result.set<"status">(state.mediaStarted ? "ok" : (state.enabled ? "error" : "disabled"))
            .set<"service">("iot-engine-gb28181")
            .set<"enabled">(state.enabled)
            .set<"started">(state.mediaStarted)
            .set<"error">(std::string_view{})
            .set<"mediaPorts">(std::move(ports).value())
            .set<"mediaCapabilities">(
                std::move(capabilities).value()
            );
        return result;
    }

    // The timer owns the absolute operation deadline, including subscribe,
    // command publication, Redis reads and reconnects.
    static ruvia::task<void> cancelControlAtDeadline(
        const ruvia::worker_ref& worker,
        std::chrono::steady_clock::time_point deadline,
        ruvia::stop_source& expired,
        ruvia::stop_token stop
    );

    template <typename Context>
    static ruvia::task<std::optional<ControlResultRecord>> readControlReply(
        Context& context,
        std::string_view topic,
        std::string_view resultKey,
        const std::string& controlKey,
        const std::string& ownerKey,
        std::string_view ownerToken,
        std::span<const service::message::StreamField> fields,
        ruvia::stop_token stop
    ) {
        const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
        std::shared_ptr<service::common::LivePort> hub;
        if constexpr (requires { context.template worker_state<std::shared_ptr<service::common::LivePort>>(); }) {
            hub = context.template worker_state<std::shared_ptr<service::common::LivePort>>();
        }
        if (hub) {
            service::infra::WakeLatch wake(context.worker());
            const auto watcher = hub->watch(
                std::vector<std::string>{ std::string(topic) },
                [&wake](std::string_view, std::string_view) {
                    wake.notify();
                },
                [&wake](bool) {
                    wake.notify();
                }
            );
            while (!watcher->confirmed() && !stop.stop_requested()) {
                const auto status = co_await wake.wait({ .stop_token_ = stop });
                if (status != ruvia::wait_status::value) {
                    co_return std::nullopt;
                }
            }
            if (stop.stop_requested()) {
                co_return std::nullopt;
            }
            co_await GbControlProcessor::publishControlCommand(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, controlKey, ownerKey, ownerToken, fields);
            while (!stop.stop_requested()) {
                bool transientError = false;
                try {
                    if (auto result = co_await GbControlProcessor::loadControlResult(redis, resultKey)) {
                        co_return result;
                    }
                } catch (const ruvia::redis_error& error) {
                    if (stop.stop_requested() || error.code() != ruvia::backend_error_code::io_error) {
                        throw;
                    }
                    transientError = true;
                }
                if (transientError) {
                    (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(50), stop);
                    continue;
                }
                const auto status = co_await wake.wait({ .stop_token_ = stop });
                if (status != ruvia::wait_status::value) {
                    break;
                }
            }
            co_return std::nullopt;
        }
        const std::string_view channels[]{ topic };
        bool publishAttempted = false;
        bool published = false;
        while (!stop.stop_requested()) {
            try {
                auto notification = redis.subscription();
                co_await notification.subscribe(channels);
                bool confirmed = false;
                while (const auto event = co_await notification.read()) {
                    if (const auto* confirmation = event->confirmation(); confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed && confirmation->name() == topic) {
                        confirmed = true;
                        break;
                    }
                }
                if (!confirmed) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    throw ruvia::redis_error(ruvia::backend_error_code::io_error, "GB28181 reply subscription closed before confirmation");
                }
                if (!published) {
                    // An uncertain XADD must never be retried: the caller
                    // records cancellation and leaves execution owner fencing.
                    publishAttempted = true;
                    co_await GbControlProcessor::publishControlCommand(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, controlKey, ownerKey, ownerToken, fields);
                    published = true;
                }
                while (!stop.stop_requested()) {
                    if (auto result = co_await GbControlProcessor::loadControlResult(redis, resultKey)) {
                        co_return result;
                    }
                    const auto event = co_await notification.read();
                    if (!event) {
                        break;
                    }
                    if (const auto* confirmation = event->confirmation(); confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::unsubscribed) {
                        break;
                    }
                }
            } catch (const ruvia::redis_error& error) {
                if (stop.stop_requested()) {
                    break;
                }
                if ((publishAttempted && !published) ||
                    (error.code() != ruvia::backend_error_code::io_error &&
                     error.code() != ruvia::backend_error_code::connect_failed &&
                     error.code() != ruvia::backend_error_code::timeout)) {
                    throw;
                }
                LOG_WARN << "GB28181 reply subscription " << topic << " reconnecting: " << error.what();
            }
            // No business polling: retry only a lost subscription, then
            // confirm it before reading the persisted result again.
            (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(50), stop);
        }
        co_return std::nullopt;
    }

    template <typename Context>
    static ruvia::task<std::string> dispatchToCollector(
        Context& context,
        std::string_view operation,
        std::string_view payload,
        std::string ownerKey,
        std::string_view ownerToken,
        ruvia::stop_token stop,
        bool verifyOwner = true
    ) {
        const auto owner = control_protocol::stream::ownerIndex(ownerToken);
        const auto instance = control_protocol::stream::ownerInstance(ownerToken);
        if (!owner || !instance || !control_protocol::stream::completeOwnerToken(ownerToken)) {
            throw std::runtime_error("GB28181 owner token is invalid");
        }
        if (stop.stop_requested()) {
            throw std::runtime_error("GB28181 operation was cancelled");
        }
        if (verifyOwner) {
            const auto currentOwner = co_await GbControlProcessor::ownerTokenFor(ruvia::redis(context), ownerKey);
            if (!currentOwner || std::string_view(*currentOwner) != ownerToken) {
                service::common::fail(23002, "GB28181 连接归属已变更或已过期", 404);
            }
        }

        const auto requestId = service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>());
        const auto replyTopic = control_protocol::stream::reply(context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, requestId);
        const auto resultKey = control_protocol::stream::result(requestId);
        const auto cancelKey = control_protocol::stream::cancel(requestId);
        const auto now = std::chrono::system_clock::now();
        const auto deadline = now + std::chrono::seconds(15);
        const auto monotonicDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
        const auto deadlineMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    deadline.time_since_epoch()
        )
                                    .count();
        const auto controlKey = control_protocol::stream::control(*owner, *instance);
        const std::vector<service::message::StreamField> fields{
            { "request_id", requestId },
            { "owner_key", std::string(ownerKey) },
            { "owner_token", std::string(ownerToken) },
            { "operation", std::string(operation) },
            { "payload", std::string(payload) },
            { "reply_stream", replyTopic },
            { "result_key", resultKey },
            { "cancel_key", cancelKey },
            { "deadline_ms", std::to_string(deadlineMs) }
        };
        ruvia::stop_source expired;
        ruvia::task_group timer(context.worker());
        const ruvia::stop_group timerStop{ stop, context.stop_token() };
        const ruvia::stop_group operationStop{ timerStop.token(), expired.token() };
        const ruvia::stop_group deadlineStop{ timerStop.token(), timer.token() };
        timer.spawn(cancelControlAtDeadline(context.worker(), monotonicDeadline, expired, deadlineStop.token()));
        std::optional<ControlResultRecord> response;
        std::exception_ptr failure;
        try {
            response = co_await readControlReply(context, replyTopic, resultKey, controlKey, ownerKey, ownerToken, fields, operationStop.token());
        } catch (...) {
            failure = std::current_exception();
        }
        timer.request_stop();
        co_await timer.join();
        if (failure || !response) {
            // Publication may have reached Redis even if its reply was lost.
            // Fence uncertain delivery and already-claimed execution alike.
            try {
                co_await GbControlProcessor::markControlCancelled(ruvia::redis(context), cancelKey);
            } catch (const std::exception& error) {
                LOG_WARN << "GB28181 control " << requestId << " cancellation was not recorded: " << error.what();
            }
            if (failure) {
                std::rethrow_exception(failure);
            }
            throw std::runtime_error(timerStop.token().stop_requested() ? "GB28181 operation was cancelled" : "GB28181 Collector did not reply before deadline");
        }
        const auto& status = response->status;
        const auto& result = response->payload;
        if (status != "ok") {
            throw std::runtime_error(result.empty() ? "GB28181 Collector operation failed" : std::string(result));
        }
        co_return std::move(response->payload);
    }

    template <typename Context>
    static ruvia::task<std::string> dispatchByOwnerKey(
        Context& context,
        std::string_view operation,
        std::string_view payload,
        std::string ownerKey,
        ruvia::stop_token stop
    ) {
        const auto token = co_await GbControlProcessor::ownerTokenFor(ruvia::redis(context), ownerKey);
        if (!token) {
            service::common::fail(23002, "GB28181 连接归属不存在或已过期", 404);
        }
        try {
            co_return co_await dispatchToCollector(context, operation, payload, ownerKey, *token, stop, false);
        } catch (const service::common::HttpError&) {
            throw;
        } catch (const std::exception& error) {
            service::common::fail(23004, error.what(), 502);
        }
    }
};

} // namespace service::gb28181
