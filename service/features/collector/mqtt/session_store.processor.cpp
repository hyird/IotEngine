#include "service/features/collector/mqtt/session_store.processor.h"

#include <string_view>
#include <utility>
#include <vector>

#include "service/common/collector/collector.message.h"
#include "service/features/collector/mqtt/mqtt.entity.h"
#include "service/infra/redis/commands.h"

namespace service::collector::mqtt {

ruvia::task<SessionFields> loadSession(const ruvia::redis_executor& redis, SessionOwner owner) {
    const auto lease = message::collector::targetOwnerKey(owner.linkId, owner.targetId);
    const auto key = sessionKey(owner.brokerIdentity);
    const std::string_view keys[]{ lease, key };
    const std::string_view args[]{ owner.token, message::collector::kTargetOwnerPrefix };
    static const ruvia::redis_script script{ kLoadSession };
    auto reply = co_await redis.eval_script(script, keys, args);
    if (!reply.is_array() || reply.array().size() % 2) {
        infra::redis::throwReplyError("load MQTT session", reply);
    }
    auto fields = std::move(reply).take_array();
    SessionFields result;
    for (std::size_t i = 0; i < fields.size(); i += 2) {
        result.emplace(std::move(fields[i]).take_string(), std::move(fields[i + 1]).take_string());
    }
    co_return result;
}

ruvia::task<void> commitSession(const ruvia::redis_executor& redis, SessionOwner owner, SessionChanges changes) {
    const auto lease = message::collector::targetOwnerKey(owner.linkId, owner.targetId);
    const auto key = sessionKey(owner.brokerIdentity);
    const std::string_view keys[]{ lease, key };
    std::vector<std::string_view> args;
    args.reserve(3 + changes.fields.size() * 2);
    args.emplace_back(owner.token);
    args.emplace_back(changes.reset ? "1" : "0");
    args.emplace_back(message::collector::kTargetOwnerPrefix);
    for (const auto& [field, value] : changes.fields) {
        args.emplace_back(field);
        args.emplace_back(value);
    }
    static const ruvia::redis_script script{ kCommitSession };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (!reply.is_integer() || reply.integer() != 1) {
        infra::redis::throwReplyError("commit MQTT session", reply);
    }
}

} // namespace service::collector::mqtt
