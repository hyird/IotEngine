#include "service/features/gb28181/control/control_stream.h"

#include <chrono>
#include <utility>
#include <vector>

#include "service/common/http/http.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/streams.h"

namespace service::gb28181 {

namespace {

constexpr std::chrono::seconds kCollectorStreamTtl{ 600 };

// KEYS[1]=Collector control stream, KEYS[2]=owner key, KEYS[3]=control input channel.
// ARGV[1]=owner token, ARGV[2..]=command fields.
constexpr std::string_view kPublishControlCommandScript = R"lua(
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
constexpr std::string_view kClaimControlExecutionScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
if redis.call('EXISTS', KEYS[3]) == 1 then return -2 end
local t = redis.call('TIME')
if tonumber(t[1])*1000 + math.floor(tonumber(t[2])/1000) >= tonumber(ARGV[2]) then return -3 end
if redis.call('SET', KEYS[2], ARGV[1], 'NX', 'EX', 600) then return 1 end
return 0
)lua";

// Persist the result before removing the pending command. Pub/Sub is only a
// wake-up hint: the caller rereads the result after subscribing again.
// KEYS[1]=reply topic, KEYS[2]=control stream, KEYS[3]=result key,
// KEYS[4]=claim key, KEYS[5]=pending deadline key, KEYS[6]=deadline channel.
// ARGV[1]=group, ARGV[2]=entry ID, ARGV[3]=encoded result,
// ARGV[4]=result TTL, ARGV[5]=control TTL, ARGV[6]=claim owner.
constexpr std::string_view kPublishReplyAndAcknowledgeScript = R"lua(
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

} // namespace

ruvia::task<void> ControlStream::publish(
    const ruvia::redis_executor& redis,
    const service::message::RedisChannelScope& scope,
    const std::string& controlKey,
    const std::string& ownerKey,
    std::string_view ownerToken,
    std::span<const service::message::StreamField> fields
) {
    std::vector<std::string_view> args;
    args.reserve(1 + fields.size() * 2);
    args.push_back(ownerToken);
    for (const auto& field : fields) {
        args.push_back(field.name);
        args.push_back(field.value);
    }
    const auto inputChannel = service::message::consumer::inputChannel(scope, controlKey);
    const std::string_view keys[]{ controlKey, ownerKey, inputChannel };
    static const ruvia::redis_script script{ kPublishControlCommandScript };
    const auto published = co_await redis.eval_script(script, keys, args);
    if (published.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("GB28181 command publish", published);
    }
    if (published.integer() != 1) {
        service::common::fail(23003, "GB28181 connection owner expired", 409);
    }
}

ruvia::task<ControlClaimResult> ControlStream::claim(
    const ruvia::redis_executor& redis,
    const std::string& ownerKey,
    const std::string& claimKey,
    const std::string& cancelKey,
    const std::string& ownerToken,
    std::string_view deadline
) {
    const std::string_view keys[]{ ownerKey, claimKey, cancelKey };
    const std::string_view args[]{ ownerToken, deadline };
    static const ruvia::redis_script script{ kClaimControlExecutionScript };
    const auto claimed = co_await redis.eval_script(script, keys, args);
    if (claimed.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("GB28181 command claim", claimed);
    }
    co_return static_cast<ControlClaimResult>(claimed.integer());
}

ruvia::task<bool> ControlStream::cancelled(
    const ruvia::redis_executor& redis,
    const std::string& cancelKey
) {
    const auto cancelled = co_await redis.get(cancelKey);
    co_return static_cast<bool>(cancelled);
}

ruvia::task<void> ControlStream::ensureGroup(const ruvia::redis_executor& redis, std::string_view stream, std::string_view group) {
    co_await service::infra::redis::ensureGroup(redis, stream, group, kCollectorStreamTtl);
}

ruvia::task<void> ControlStream::refresh(const ruvia::redis_executor& redis, std::string_view stream) {
    (void)co_await redis.expire(stream, kCollectorStreamTtl);
}

ruvia::task<std::optional<ControlResultRecord>> ControlStream::result(
    const ruvia::redis_executor& redis,
    std::string_view key
) {
    const auto value = co_await redis.get(key);
    if (!value) {
        co_return std::nullopt;
    }
    co_return ControlResultRecord::decode(*value);
}

ruvia::task<void> ControlStream::complete(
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
) {
    const std::string result = ControlResultRecord{ std::string(status), std::string(payload) }.encode();
    const std::string_view ttl{ "600" };
    const auto deadlineKey = service::message::consumer::deadlineKey(controlStream, group);
    const auto deadlineChannel = service::message::consumer::deadlineChannel(scope, controlStream, group);
    const std::string_view keys[]{ replyTopic, controlStream, resultKey, claimKey, deadlineKey, deadlineChannel };
    const std::string_view arguments[]{ group, messageId, result, ttl, ttl, claimOwner };
    static const ruvia::redis_script script{ kPublishReplyAndAcknowledgeScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("GB28181 reply/ack", reply);
    }
    co_return;
}

ruvia::task<void> ControlStream::cancel(const ruvia::redis_executor& redis, std::string_view cancelKey) {
    ruvia::redis_set_options options;
    options.expiration_ =
        ruvia::redis_set_expiration::expires_after(std::chrono::minutes(10));
    (void)co_await redis.set(cancelKey, "1", std::move(options));
    co_return;
}

} // namespace service::gb28181
